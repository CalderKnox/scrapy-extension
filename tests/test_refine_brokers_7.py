"""Round-7 regression tests for broker deferred-handle and generation fences."""

from __future__ import annotations

import threading
import time
from typing import Any
from unittest.mock import MagicMock

from scrapy_extension.backends.pulsar import PulsarBackend
from scrapy_extension.backends.rocketmq import RocketMQBackend, _RocketMQAckToken
from scrapy_extension.exceptions import QueueError
from scrapy_extension.settings import PulsarSettings, RocketMQSettings


def _wait_until(predicate: Any, timeout: float = 2.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        threading.Event().wait(0.005)
    return bool(predicate())


def _capture_error(errors: list[BaseException], operation: Any) -> None:
    try:
        operation()
    except BaseException as error:  # pragma: no cover - assertion aid
        errors.append(error)


def test_pulsar_overlapping_reentrant_disconnects_close_each_deferred_client_once() -> (
    None
):
    """A later generation's deferred client must not overwrite an older one."""
    backend = PulsarBackend(PulsarSettings())
    client1 = MagicMock(name="pulsar-client-1")
    consumer1 = MagicMock(name="pulsar-consumer-1")
    client1.subscribe.return_value = consumer1
    backend._client = client1
    backend._lifecycle_generation = 1

    gen1_started = threading.Event()
    gen1_disconnected = threading.Event()
    release_gen1 = threading.Event()

    def receive1(*, timeout_millis: int) -> list[object]:
        del timeout_millis
        gen1_started.set()
        backend.disconnect()
        gen1_disconnected.set()
        assert release_gen1.wait(timeout=5.0)
        return []

    consumer1.receive.side_effect = receive1
    errors: list[BaseException] = []
    gen1_poll = threading.Thread(
        target=lambda: _capture_error(
            errors, lambda: backend.pop("jobs1", timeout=2.0)
        ),
        daemon=True,
    )
    gen2_poll: threading.Thread | None = None
    release_gen2 = threading.Event()
    try:
        gen1_poll.start()
        assert gen1_started.wait(timeout=2.0)
        assert gen1_disconnected.wait(timeout=2.0)

        client2 = MagicMock(name="pulsar-client-2")
        consumer2 = MagicMock(name="pulsar-consumer-2")
        client2.subscribe.return_value = consumer2
        gen2_started = threading.Event()
        gen2_disconnected = threading.Event()

        def receive2(*, timeout_millis: int) -> list[object]:
            del timeout_millis
            gen2_started.set()
            backend.disconnect()
            gen2_disconnected.set()
            assert release_gen2.wait(timeout=5.0)
            return []

        consumer2.receive.side_effect = receive2
        with backend._lifecycle_lock:
            backend._client = client2
            backend._lifecycle_generation += 1
            backend._publish_generation_locked()

        gen2_poll = threading.Thread(
            target=lambda: _capture_error(
                errors, lambda: backend.pop("jobs2", timeout=2.0)
            ),
            daemon=True,
        )
        gen2_poll.start()
        assert gen2_started.wait(timeout=2.0)
        assert gen2_disconnected.wait(timeout=2.0)

        # Both reentrant receive callbacks are still active and hold distinct
        # deferred clients. Releasing the older callback must still close it.
        release_gen1.set()
        assert _wait_until(lambda: client1.close.called)
        release_gen2.set()
        assert _wait_until(lambda: client2.close.called)
        assert _wait_until(
            lambda: (
                not backend._deferred_receive_clients
                and backend._consumer_retirements == {}
            )
        )
        assert errors == []
        consumer1.close.assert_called_once_with()
        client1.close.assert_called_once_with()
        consumer2.close.assert_called_once_with()
        client2.close.assert_called_once_with()
    finally:
        release_gen1.set()
        release_gen2.set()
        gen1_poll.join(timeout=2.0)
        if gen2_poll is not None:
            gen2_poll.join(timeout=2.0)


def test_rocketmq_overlapping_reentrant_disconnects_shutdown_each_deferred_consumer_once() -> (
    None
):
    """A later generation's deferred consumer must not overwrite an older one."""
    backend = RocketMQBackend(RocketMQSettings())
    producer1 = MagicMock(name="rocketmq-producer-1", is_running=True)
    consumer1 = MagicMock(name="rocketmq-consumer-1", is_running=True)
    backend._producer = producer1
    backend._consumer = consumer1
    backend._consumer_generation = 1

    gen1_started = threading.Event()
    gen1_disconnected = threading.Event()
    release_gen1 = threading.Event()

    def receive1(_maximum: int, _invisible: int) -> list[object]:
        gen1_started.set()
        backend.disconnect()
        gen1_disconnected.set()
        assert release_gen1.wait(timeout=5.0)
        return []

    consumer1.receive.side_effect = receive1
    errors: list[BaseException] = []
    gen1_poll = threading.Thread(
        target=lambda: _capture_error(
            errors, lambda: backend.pop("jobs1", timeout=2.0)
        ),
        daemon=True,
    )
    gen2_poll: threading.Thread | None = None
    release_gen2 = threading.Event()
    try:
        gen1_poll.start()
        assert gen1_started.wait(timeout=2.0)
        assert gen1_disconnected.wait(timeout=2.0)

        producer2 = MagicMock(name="rocketmq-producer-2", is_running=True)
        consumer2 = MagicMock(name="rocketmq-consumer-2", is_running=True)
        gen2_started = threading.Event()
        gen2_disconnected = threading.Event()

        def receive2(_maximum: int, _invisible: int) -> list[object]:
            gen2_started.set()
            backend.disconnect()
            gen2_disconnected.set()
            assert release_gen2.wait(timeout=5.0)
            return []

        consumer2.receive.side_effect = receive2
        backend._producer = producer2
        backend._consumer = consumer2
        backend._consumer_generation += 1
        gen2_poll = threading.Thread(
            target=lambda: _capture_error(
                errors, lambda: backend.pop("jobs2", timeout=2.0)
            ),
            daemon=True,
        )
        gen2_poll.start()
        assert gen2_started.wait(timeout=2.0)
        assert gen2_disconnected.wait(timeout=2.0)

        release_gen1.set()
        assert _wait_until(lambda: consumer1.shutdown.called)
        release_gen2.set()
        assert _wait_until(lambda: consumer2.shutdown.called)
        assert _wait_until(lambda: not backend._deferred_receive_consumers)
        assert len(errors) == 2
        assert all(isinstance(error, QueueError) for error in errors)
        consumer1.shutdown.assert_called_once_with()
        consumer2.shutdown.assert_called_once_with()
        producer1.shutdown.assert_called_once_with()
        producer2.shutdown.assert_called_once_with()
    finally:
        release_gen1.set()
        release_gen2.set()
        gen1_poll.join(timeout=2.0)
        if gen2_poll is not None:
            gen2_poll.join(timeout=2.0)


def test_rocketmq_producer_only_generation_attaches_injected_consumer_for_pop_and_ack() -> (
    None
):
    """A producer-only generation must accept a later injected consumer."""
    backend = RocketMQBackend(RocketMQSettings())
    producer = MagicMock(name="rocketmq-producer", is_running=True)
    backend._producer = producer
    backend._consumer_generation = 1
    with backend._connection_lock:
        backend._publish_generation_locked()
    generation = backend._generation_gate.current
    assert generation is not None
    assert generation.value.consumer is None

    consumer = MagicMock(name="rocketmq-consumer", is_running=True)
    message = MagicMock(name="rocketmq-message")
    message.body = b"payload"
    release_receive = threading.Event()
    receive_calls = 0

    def receive(_maximum: int, _invisible: int) -> list[object]:
        nonlocal receive_calls
        receive_calls += 1
        if receive_calls == 1:
            return [message]
        release_receive.wait(timeout=5.0)
        return []

    consumer.receive.side_effect = receive
    backend._consumer = consumer
    backend._consumer_generation += 1
    token: _RocketMQAckToken | None = None
    try:
        body, token = backend.pop_with_ack("jobs", timeout=2.0)
        assert body == b"payload"
        assert isinstance(token, _RocketMQAckToken)
        assert token.consumer is consumer
        assert token.generation == backend._consumer_generation
        assert generation.value.consumer is consumer
        assert generation.value.consumer_generation == backend._consumer_generation

        backend.ack("jobs", token=token)
        consumer.ack.assert_called_once_with(message)
    finally:
        release_receive.set()
        backend.disconnect()

    consumer.shutdown.assert_called_once_with()
    producer.shutdown.assert_called_once_with()


def test_rocketmq_direct_ack_token_uses_injected_consumer_generation() -> None:
    """Direct token settlement must use the mirror generation with the mirror consumer."""
    backend = RocketMQBackend(RocketMQSettings())
    producer = MagicMock(name="rocketmq-producer", is_running=True)
    backend._producer = producer
    backend._consumer_generation = 1
    with backend._connection_lock:
        backend._publish_generation_locked()
    generation = backend._generation_gate.current
    assert generation is not None
    assert generation.value.consumer is None

    consumer = MagicMock(name="rocketmq-consumer", is_running=True)
    backend._consumer = consumer
    backend._consumer_generation = 7
    message = object()
    token = _RocketMQAckToken(message, consumer, 7)
    try:
        backend.ack("jobs", token=token)
        consumer.ack.assert_called_once_with(message)
        assert token._settlement_state == "acked"
    finally:
        backend.disconnect()

    producer.shutdown.assert_called_once_with()
