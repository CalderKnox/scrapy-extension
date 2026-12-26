"""Round-2 regression tests for broker lifecycle, boundary, and commit fixes."""

from __future__ import annotations

import threading
import traceback
from time import monotonic
from unittest.mock import MagicMock

import pytest
from kafka import TopicPartition
from kafka.structs import OffsetAndMetadata

from scrapy_extension.backends.base import _DurablePushRequired
from scrapy_extension.backends.kafka import KafkaBackend, _KafkaAckToken
from scrapy_extension.backends.pulsar import PulsarBackend, _PulsarReceivePump
from scrapy_extension.backends.rabbitmq import RabbitMQBackend
from scrapy_extension.exceptions import QueueError
from scrapy_extension.settings import (
    KafkaSettings,
    PulsarSettings,
    RabbitMQSettings,
)
from tests._package_frames import is_package_frame


def _wait_until(predicate, timeout: float = 2.0) -> bool:
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        if predicate():
            return True
        threading.Event().wait(0.005)
    return bool(predicate())


def _assert_redacted(error: BaseException, marker: str) -> None:
    assert marker not in str(error)
    assert marker not in repr(error.args)
    assert marker not in repr(error.__dict__)
    assert error.__cause__ is None
    assert error.__context__ is None
    assert marker not in "".join(traceback.format_exception(error))
    trace = error.__traceback__
    while trace is not None:
        frame = trace.tb_frame
        if is_package_frame(frame.f_code.co_filename):
            assert marker not in repr(frame.f_locals)
        trace = trace.tb_next


def _rabbit_backend(marker: str) -> tuple[RabbitMQBackend, MagicMock]:
    backend = RabbitMQBackend(
        RabbitMQSettings(
            host=f"{marker}.example",
            username="user",
            password="safe",
            ssl_enabled=True,
        )
    )
    channel = MagicMock(is_open=True)
    backend._activate_channel(MagicMock(is_open=True), channel)
    return backend, channel


def test_rabbitmq_durable_push_driver_failure_is_redacted(mocker) -> None:
    marker = "round2-rabbitmq-durable-marker"
    backend, channel = _rabbit_backend(marker)
    channel.basic_publish.side_effect = RuntimeError(marker)

    with pytest.raises(QueueError) as exc_info:
        backend._push_with_durability(marker, marker.encode())

    error = exc_info.value
    assert str(error) == "Failed to push RabbitMQ message."
    assert error.operation == "push"
    assert error.queue_name is None
    _assert_redacted(error, marker)


def test_rabbitmq_durable_push_priority_error_is_redacted(mocker) -> None:
    marker = "round2-rabbitmq-priority-marker"
    backend, channel = _rabbit_backend(marker)

    with pytest.raises(QueueError) as exc_info:
        backend._push_with_durability(marker, marker.encode(), priority=object())

    error = exc_info.value
    assert str(error) == "Failed to push RabbitMQ message."
    assert error.operation == "push"
    assert error.queue_name is None
    _assert_redacted(error, marker)
    channel.basic_publish.assert_not_called()


def test_rabbitmq_durable_push_rejects_text_before_declaration() -> None:
    marker = "rabbitmq-invalid-item-marker"
    backend, channel = _rabbit_backend(marker)

    with pytest.raises(QueueError) as exc_info:
        backend._push_with_durability("jobs", marker)  # type: ignore[arg-type]

    _assert_redacted(exc_info.value, marker)
    channel.queue_declare.assert_not_called()
    channel.basic_publish.assert_not_called()


def test_rabbitmq_durable_push_preserves_policy_rejection(mocker) -> None:
    backend = RabbitMQBackend(RabbitMQSettings())
    channel = MagicMock(is_open=True)
    backend._activate_channel(MagicMock(is_open=True), channel)

    with pytest.raises(_DurablePushRequired):
        backend._push_with_durability("jobs", b"payload", require_durable=True)

    channel.basic_publish.assert_not_called()


def _pulsar_with_terminal_transient_pump():
    close_started = threading.Event()
    release_close = threading.Event()
    close_finished = threading.Event()
    client = MagicMock(name="pulsar-client")
    client_closed = threading.Event()
    client_close_order: list[bool] = []

    def blocked_close() -> None:
        close_started.set()
        assert release_close.wait(timeout=2.0)
        close_finished.set()

    def observed_client_close() -> None:
        client_close_order.append(close_finished.is_set())
        client_closed.set()

    consumer = MagicMock(name="pulsar-consumer")
    consumer.close.side_effect = blocked_close
    client.close.side_effect = observed_client_close
    backend = PulsarBackend(PulsarSettings(consumer_type="Exclusive"))
    backend._receive_shutdown_timeout = 1.0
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
    return (
        backend,
        consumer,
        close_started,
        release_close,
        close_finished,
        client_closed,
        client_close_order,
    )


def test_pulsar_disconnect_waits_for_detached_retirement_before_client_close() -> None:
    (
        backend,
        consumer,
        close_started,
        release_close,
        close_finished,
        client_closed,
        client_close_order,
    ) = _pulsar_with_terminal_transient_pump()
    teardown: threading.Thread | None = None
    try:
        with pytest.raises(QueueError):
            backend._receive("jobs", 0.0, lambda record: record)
        assert close_started.wait(timeout=1.0)
        assert "scrapy-jobs" not in backend._receive_pumps
        assert "scrapy-jobs" in backend._consumer_retirements

        teardown = threading.Thread(target=backend.disconnect)
        teardown.start()
        assert _wait_until(lambda: backend._client is None)
        # The detached consumer close is owned by a pre-existing tombstone; the
        # client must not close underneath that still-running consumer close.
        assert not client_closed.wait(timeout=0.1)
        assert teardown.is_alive()

        release_close.set()
        teardown.join(timeout=2.0)
        assert not teardown.is_alive()
        assert client_closed.wait(timeout=0.5)
        assert close_finished.is_set()
        assert client_close_order == [True]
        consumer.close.assert_called_once_with()
    finally:
        release_close.set()
        if teardown is not None:
            teardown.join(timeout=2.0)
        backend.disconnect()


def test_pulsar_concurrent_terminal_pump_waiter_observes_failure(mocker) -> None:
    client = MagicMock(name="pulsar-client")
    backend = PulsarBackend(PulsarSettings())
    backend._client = client
    backend._lifecycle_generation = 1
    with backend._lifecycle_lock:
        backend._publish_generation_locked()
    pump = _PulsarReceivePump(
        topic="scrapy-jobs",
        client=client,
        snapshot=None,
        generation=1,
        capacity=10,
    )
    pump.failed = True
    backend._receive_pumps[pump.topic] = pump
    mocker.patch.object(backend, "_ensure_receive_pump", return_value=pump)
    try:
        with pytest.raises(QueueError, match="Failed to pop Pulsar message"):
            backend.pop("jobs", timeout=0.0)
        # This waiter already held the retired pump handle; it must observe the
        # terminal failure rather than misreport the queue as empty.
        with pytest.raises(QueueError, match="Failed to pop Pulsar message"):
            backend.pop("jobs", timeout=0.0)
    finally:
        backend.disconnect()


@pytest.mark.parametrize("failure_kind", ["runtime", "interrupt"])
def test_kafka_ack_restores_offset_after_unexpected_commit_failure(
    mocker, failure_kind: str
) -> None:
    marker = "round2-kafka-commit-marker"
    backend = KafkaBackend(
        KafkaSettings(
            bootstrap_servers=f"{marker}.example:9092",
            allow_remote_plaintext=True,
        )
    )
    consumer = MagicMock(name="kafka-consumer")
    attempts = {"count": 0}

    def commit(*_args: object, **_kwargs: object) -> None:
        attempts["count"] += 1
        if attempts["count"] == 1:
            if failure_kind == "runtime":
                raise RuntimeError(marker)
            raise KeyboardInterrupt(marker)

    consumer.commit.side_effect = commit
    backend._consumer = consumer
    topic_partition = ("scrapy-q", 0)
    attempt_key = ("scrapy-q", 0, 5)
    backend._in_flight[topic_partition] = {5}
    backend._watermarks[topic_partition] = 5
    backend._high_water[topic_partition] = 6
    backend._active_attempts[attempt_key] = 1
    backend._active_attempts_by_partition[topic_partition] = {1}
    token = _KafkaAckToken(0, 5, "scrapy-q", delivery_attempt=1)

    if failure_kind == "runtime":
        with pytest.raises(QueueError) as exc_info:
            backend.ack("q", token=token)
        error = exc_info.value
        assert str(error) == "Failed to ack Kafka message."
        assert error.operation == "ack"
        _assert_redacted(error, marker)
    else:
        with pytest.raises(KeyboardInterrupt):
            backend.ack("q", token=token)
    assert attempts["count"] == 1
    assert 5 in backend._in_flight[topic_partition]
    assert backend._active_attempts[attempt_key] == 1

    backend.ack("q", token=token)

    assert attempts["count"] == 2
    assert topic_partition not in backend._in_flight
    assert topic_partition not in backend._watermarks
    assert backend._active_attempts == {}
    consumer.commit.assert_called_with(
        {TopicPartition("scrapy-q", 0): OffsetAndMetadata(6, "")}
    )
