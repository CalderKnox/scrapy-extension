"""Regression tests for broker lifecycle, settlement, and pump ownership fixes."""

from __future__ import annotations

import threading
from time import monotonic
from unittest.mock import MagicMock

import pytest

from scrapy_extension.backends.kafka import KafkaBackend
from scrapy_extension.backends.pulsar import (
    PulsarBackend,
    _PulsarAckToken,
    _PulsarReceivePump,
)
from scrapy_extension.backends.rocketmq import RocketMQBackend
from scrapy_extension.exceptions import QueueError
from scrapy_extension.settings import (
    KafkaSettings,
    PulsarSettings,
    RocketMQSettings,
)


def _wait_until(predicate, timeout: float = 2.0) -> bool:
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        if predicate():
            return True
        threading.Event().wait(0.005)
    return bool(predicate())


def _pulsar_with_failed_pump():
    backend = PulsarBackend(PulsarSettings())
    client = MagicMock(name="pulsar-client")
    consumer = MagicMock(name="pulsar-consumer")
    backend._client = client
    backend._lifecycle_generation = 1
    backend._consumers["scrapy-jobs"] = consumer
    backend._consumer = consumer
    with backend._lifecycle_lock:
        backend._publish_generation_locked()
    pump = _PulsarReceivePump(
        topic="scrapy-jobs",
        client=client,
        snapshot=None,
        generation=1,
        capacity=10,
        consumer=consumer,
    )
    pump.failed = True
    backend._receive_pumps[pump.topic] = pump
    return backend, pump, consumer


def test_pulsar_terminal_pump_retirement_drains_admitted_ack_lease() -> None:
    backend, pump, consumer = _pulsar_with_failed_pump()
    ack_entered = threading.Event()
    release_ack = threading.Event()
    close_started = threading.Event()
    ack_errors: list[BaseException] = []

    def blocked_ack(_message_id: object) -> None:
        ack_entered.set()
        assert release_ack.wait(timeout=2.0)

    def observed_close() -> None:
        close_started.set()

    consumer.acknowledge.side_effect = blocked_ack
    consumer.close.side_effect = observed_close
    token = _PulsarAckToken("message-id", "scrapy-jobs", consumer, generation=1)

    def settle() -> None:
        try:
            backend.ack("jobs", token=token)
        except BaseException as error:  # pragma: no cover - assertion aid
            ack_errors.append(error)

    ack_thread = threading.Thread(target=settle)
    ack_thread.start()
    try:
        assert ack_entered.wait(timeout=2.0)
        with pytest.raises(QueueError, match="receive pump failed"):
            backend._receive("jobs", 0.0, lambda record: record)

        retirement = pump.retirement
        assert retirement is not None
        assert retirement.started.wait(timeout=2.0)
        # The retirement close must wait for the admitted acknowledge call.
        assert not close_started.wait(timeout=0.2)

        release_ack.set()
        ack_thread.join(timeout=2.0)
        assert not ack_thread.is_alive()
        assert ack_errors == []
        assert close_started.wait(timeout=2.0)
        assert retirement.completed.wait(timeout=2.0)
    finally:
        release_ack.set()
        ack_thread.join(timeout=2.0)
        backend.disconnect()


def test_pulsar_terminal_pump_retirement_clears_retired_legacy_slot() -> None:
    backend, pump, consumer = _pulsar_with_failed_pump()
    message = object()
    backend._last_msg = message
    backend._last_delivery = (consumer, message)
    try:
        with pytest.raises(QueueError, match="receive pump failed"):
            backend._receive("jobs", 0.0, lambda record: record)

        assert backend._last_msg is None
        assert backend._last_delivery is None
        backend.ack("jobs")
        consumer.acknowledge.assert_not_called()
    finally:
        retirement = pump.retirement
        if retirement is not None:
            retirement.completed.wait(timeout=2.0)
        backend.disconnect()


@pytest.mark.parametrize(
    ("operation", "sdk_method"),
    [("ack", "acknowledge"), ("nack", "negative_acknowledge")],
)
def test_pulsar_legacy_settlement_preserves_replacement_generation_slot(
    operation: str, sdk_method: str
) -> None:
    backend = PulsarBackend(PulsarSettings())
    old_client = MagicMock(name="old-client")
    old_consumer = MagicMock(name="old-consumer")
    old_message = object()
    backend._client = old_client
    backend._lifecycle_generation = 1
    backend._consumers["scrapy-jobs"] = old_consumer
    backend._consumer = old_consumer
    with backend._lifecycle_lock:
        backend._publish_generation_locked()
    backend._last_msg = old_message
    backend._last_delivery = (old_consumer, old_message)

    entered = threading.Event()
    release = threading.Event()

    def blocked(_message: object) -> None:
        entered.set()
        assert release.wait(timeout=2.0)

    getattr(old_consumer, sdk_method).side_effect = blocked
    errors: list[BaseException] = []

    def settle() -> None:
        try:
            getattr(backend, operation)("jobs")
        except BaseException as error:  # pragma: no cover - assertion aid
            errors.append(error)

    settlement = threading.Thread(target=settle)
    settlement.start()
    teardown = threading.Thread(target=backend.disconnect)
    try:
        assert entered.wait(timeout=2.0)
        teardown.start()
        assert _wait_until(
            lambda: (
                backend._generation_gate.current is None
                and backend._client is None
                and backend._consumers == {}
            )
        )

        new_client = MagicMock(name="new-client")
        new_consumer = MagicMock(name="new-consumer")
        new_message = object()
        with backend._lifecycle_lock:
            backend._client = new_client
            backend._lifecycle_generation += 1
            backend._consumers = {"scrapy-jobs": new_consumer}
            backend._consumer = new_consumer
            backend._subscribed_topic = "scrapy-jobs"
            backend._publish_generation_locked()
            backend._last_msg = new_message
            backend._last_delivery = (new_consumer, new_message)

        release.set()
        settlement.join(timeout=2.0)
        teardown.join(timeout=2.0)
        assert not settlement.is_alive()
        assert not teardown.is_alive()
        assert errors == []
        assert backend._last_msg is new_message
        assert backend._last_delivery == (new_consumer, new_message)
    finally:
        release.set()
        settlement.join(timeout=2.0)
        teardown.join(timeout=2.0)
        backend.disconnect()


def test_rocketmq_ambiguous_receive_worker_start_retains_live_pump(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    backend = RocketMQBackend(RocketMQSettings())
    producer = MagicMock(is_running=True)
    consumer = MagicMock(is_running=True)
    backend._producer = producer
    backend._consumer = consumer
    backend._consumer_generation = 1

    subscribe_entered = threading.Event()
    release_receive = threading.Event()

    def subscribe(_topic: str) -> None:
        subscribe_entered.set()

    def receive(_maximum: int, _lease: int) -> list[object]:
        release_receive.wait(timeout=2.0)
        return []

    consumer.subscribe.side_effect = subscribe
    consumer.receive.side_effect = receive
    real_start = threading.Thread.start
    receive_workers: list[threading.Thread] = []
    state = {"raised": False}

    def launch_then_raise(worker: threading.Thread) -> None:
        if not worker.name.startswith("rocketmq-receive-"):
            real_start(worker)
            return
        real_start(worker)
        receive_workers.append(worker)
        if not state["raised"]:
            state["raised"] = True
            raise RuntimeError("private thread startup detail")

    monkeypatch.setattr(threading.Thread, "start", launch_then_raise)
    try:
        with pytest.raises(QueueError) as raised:
            backend.pop("jobs", timeout=0.0)
        assert raised.value.__cause__ is None
        assert "private thread startup detail" not in str(raised.value)

        assert len(receive_workers) == 1
        assert backend._receive_worker is receive_workers[0]
        assert subscribe_entered.wait(timeout=2.0)

        assert backend.pop("jobs", timeout=0.0) is None
        assert len(receive_workers) == 1
        assert backend._receive_worker is receive_workers[0]
        consumer.subscribe.assert_called_once_with("scrapy-queue_jobs")
    finally:
        release_receive.set()
        backend.disconnect()


def test_kafka_connect_retires_consumer_only_residual_generation(
    mocker,
) -> None:
    backend = KafkaBackend(KafkaSettings())
    first_consumer = MagicMock(name="lazy-consumer")
    first_consumer.poll.return_value = {}
    second_consumer = MagicMock(name="replacement-consumer")
    second_consumer.poll.return_value = {}
    mocker.patch(
        "scrapy_extension.backends.kafka.KafkaConsumer",
        side_effect=[first_consumer, second_consumer],
    )

    assert backend.pop("jobs", timeout=0.0) is None
    first_generation = backend._generation_gate.current
    assert first_generation is not None
    assert first_generation.value.producer is None
    assert first_generation.value.admin_client is None
    assert first_generation.value.consumer is first_consumer

    producer = MagicMock(name="producer")
    admin = MagicMock(name="admin")
    admin.create_topics.return_value.topic_errors = [("scrapy-jobs", 0, None)]
    future = MagicMock(name="send-future")
    future.get.return_value = MagicMock(name="metadata")
    producer.send.return_value = future
    mocker.patch("scrapy_extension.backends.kafka.KafkaProducer", return_value=producer)
    mocker.patch("scrapy_extension.backends.kafka.KafkaAdminClient", return_value=admin)

    backend.connect()

    assert backend.is_connected() is True
    generation = backend._generation_gate.current
    assert generation is not None
    assert generation.value.producer is producer
    assert generation.value.admin_client is admin
    assert generation.value.consumer is None
    first_consumer.close.assert_called_once_with()

    backend.push("jobs", b"payload")
    producer.send.assert_called_once()
    future.get.assert_called_once()

    assert backend.pop("jobs", timeout=0.0) is None
    second_consumer.subscribe.assert_called_once_with(
        ["scrapy-jobs"], listener=second_consumer.subscribe.call_args.kwargs["listener"]
    )
    backend.disconnect()
    producer.close.assert_called_once_with()
    admin.close.assert_called_once_with()
    second_consumer.close.assert_called_once_with()
