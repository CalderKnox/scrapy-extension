"""Round-3 regression tests for broker concurrency, barriers, and teardown."""

from __future__ import annotations

import threading
from time import monotonic
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from scrapy_extension.backends.kafka import KafkaBackend
from scrapy_extension.backends.pulsar import PulsarBackend, _PulsarReceivePump
from scrapy_extension.backends.sqs import _SqsQueueLifecycle
from scrapy_extension.exceptions import QueueError
from scrapy_extension.settings import KafkaSettings, PulsarSettings


@pytest.fixture(autouse=True)
def _authorize_legacy_remote_kafka_fixtures(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SCRAPY_KAFKA_ALLOW_REMOTE_PLAINTEXT", "true")


def _wait_until(predicate, timeout: float = 2.0) -> bool:
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        if predicate():
            return True
        threading.Event().wait(0.005)
    return bool(predicate())


def test_kafka_concurrent_admin_calls_are_serialized(mocker) -> None:
    """KafkaAdminClient wraps a non-thread-safe KafkaClient; admin I/O must not overlap."""
    backend = KafkaBackend(KafkaSettings())
    producer = mocker.MagicMock(name="kafka-producer")
    admin = mocker.MagicMock(name="kafka-admin")
    future = mocker.MagicMock(name="send-future")
    future.get.return_value = mocker.MagicMock(name="metadata")
    producer.send.return_value = future
    backend._producer = producer
    backend._admin_client = admin
    backend._publish_generation_locked()

    topic_name = backend._topic_name("jobs")
    create_entered = threading.Event()
    release_create = threading.Event()
    admin_in_use = threading.Event()
    overlaps: list[str] = []
    create_calls = 0

    def create_topics(_new_topics):
        nonlocal create_calls
        create_calls += 1
        if admin_in_use.is_set():
            overlaps.append("create_topics")
        admin_in_use.set()
        try:
            create_entered.set()
            assert release_create.wait(timeout=2.0)
            return SimpleNamespace(topic_errors=[(topic_name, 0)])
        finally:
            admin_in_use.clear()

    def list_topics():
        if admin_in_use.is_set():
            overlaps.append("list_topics")
        admin_in_use.set()
        try:
            return [topic_name]
        finally:
            admin_in_use.clear()

    admin.create_topics.side_effect = create_topics
    admin.list_topics.side_effect = list_topics

    push_errors: list[BaseException] = []

    def push() -> None:
        try:
            backend.push("jobs", b"payload")
        except BaseException as error:  # pragma: no cover - assertion aid
            push_errors.append(error)

    ping_started = threading.Event()
    ping_results: list[bool] = []

    def ping() -> None:
        ping_started.set()
        ping_results.append(backend.ping())

    first_push = threading.Thread(target=push, name="kafka-push-1")
    second_push = threading.Thread(target=push, name="kafka-push-2")
    ping_thread = threading.Thread(target=ping, name="kafka-ping")
    try:
        first_push.start()
        assert create_entered.wait(timeout=1.0)
        second_push.start()
        ping_thread.start()
        assert ping_started.wait(timeout=1.0)

        # The second push and health probe must wait behind the blocked admin call.
        assert not second_push.join(timeout=0.1)
        assert ping_thread.is_alive()
        assert create_calls == 1
        admin.list_topics.assert_not_called()

        release_create.set()
        for thread in (first_push, second_push, ping_thread):
            thread.join(timeout=2.0)
            assert not thread.is_alive()

        assert push_errors == []
        assert ping_results == [True]
        assert create_calls == 1
        assert overlaps == []
        assert admin.describe_topics.call_count == 0
        assert admin.describe_configs.call_count == 0
        assert producer.send.call_count == 2
    finally:
        release_create.set()
        for thread in (first_push, second_push, ping_thread):
            thread.join(timeout=2.0)
        backend.disconnect()


def test_sqs_interrupted_clear_wait_releases_lifecycle_barrier() -> None:
    """A control-flow interrupt while waiting for active work must not pin the barrier."""
    lifecycle = _SqsQueueLifecycle()
    wait_entered = threading.Event()
    original_wait = lifecycle._condition.wait

    def interrupted_wait(*_args: object, **_kwargs: object) -> bool:
        wait_entered.set()
        raise KeyboardInterrupt("clear wait interrupted")

    lifecycle._condition.wait = interrupted_wait
    errors: list[BaseException] = []
    clear_thread: threading.Thread | None = None
    try:
        with lifecycle.operation() as operation_epoch:
            assert operation_epoch == 0

            def clear() -> None:
                try:
                    with lifecycle.destructive_operation():
                        pass
                except BaseException as error:  # pragma: no cover - assertion aid
                    errors.append(error)

            clear_thread = threading.Thread(target=clear)
            clear_thread.start()
            assert wait_entered.wait(timeout=1.0)
            clear_thread.join(timeout=1.0)
            assert not clear_thread.is_alive()
            assert len(errors) == 1
            assert isinstance(errors[0], KeyboardInterrupt)
            # The failed destructor never acquired exclusivity; the next caller
            # must not wait forever behind a stuck _clearing flag.
            assert lifecycle._clearing is False
            assert lifecycle.epoch == 0
    finally:
        lifecycle._condition.wait = original_wait
        if clear_thread is not None:
            clear_thread.join(timeout=1.0)

    with lifecycle.operation() as epoch:
        assert epoch == 0
    with lifecycle.destructive_operation() as clear_epoch:
        assert clear_epoch == 1
    with lifecycle.operation() as epoch:
        assert epoch == 1


@pytest.mark.parametrize("detached", [False, True], ids=["attached", "detached"])
def test_pulsar_failed_connect_abort_waits_for_consumer_retirement_before_client_close(
    mocker, detached: bool
) -> None:
    """Connect rollback must not close the client underneath a running consumer close."""
    close_started = threading.Event()
    release_close = threading.Event()
    close_finished = threading.Event()
    client = MagicMock(name="pulsar-client")
    consumer = MagicMock(name="pulsar-consumer")
    client_closed = threading.Event()
    client_close_order: list[bool] = []

    def blocked_close() -> None:
        close_started.set()
        assert release_close.wait(timeout=2.0)
        close_finished.set()

    def observed_client_close() -> None:
        client_close_order.append(close_finished.is_set())
        client_closed.set()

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
    published_generation = backend._lifecycle_generation

    pump = _PulsarReceivePump(
        topic="scrapy-jobs",
        client=client,
        snapshot=None,
        generation=published_generation,
        capacity=10,
        consumer=consumer,
    )
    if detached:
        pump.failed = True
        backend._receive_pumps[pump.topic] = pump
        with pytest.raises(QueueError):
            backend._receive("jobs", 0.0, lambda record: record)
        assert close_started.wait(timeout=1.0)
        assert "scrapy-jobs" not in backend._receive_pumps
        assert "scrapy-jobs" in backend._consumer_retirements
    else:
        backend._receive_pumps[pump.topic] = pump

    abort_results: list[int] = []
    aborted = threading.Thread(
        target=lambda: abort_results.append(
            backend._abort_failed_connect(client, published_generation)
        )
    )
    aborted.start()
    try:
        assert _wait_until(lambda: backend._client is None)
        if not detached:
            assert close_started.wait(timeout=1.0)
        # The client must stay open until the blocked consumer close finishes.
        assert not client_closed.wait(timeout=0.1)
        assert not close_finished.is_set()

        release_close.set()
        aborted.join(timeout=2.0)
        assert not aborted.is_alive()
        assert client_closed.wait(timeout=0.5)
        assert close_finished.is_set()
        assert client_close_order == [True]
        assert abort_results == [0]
        consumer.close.assert_called_once_with()
    finally:
        release_close.set()
        aborted.join(timeout=2.0)
        backend.disconnect()
