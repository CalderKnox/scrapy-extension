"""Round-5 regression tests for Pulsar/RocketMQ teardown and pump ownership."""

from __future__ import annotations

from collections import deque
from threading import Condition, Event, Thread, current_thread
from time import monotonic
from typing import Any
from unittest.mock import MagicMock

import pulsar
import pytest

from scrapy_extension.backends.pulsar import PulsarBackend
from scrapy_extension.backends.rocketmq import RocketMQBackend
from scrapy_extension.exceptions import QueueError
from scrapy_extension.settings import PulsarSettings, RocketMQSettings

_CONNECTED_BACKENDS: list[PulsarBackend] = []


@pytest.fixture(autouse=True)
def _disconnect_pulsar_backends_after_test() -> Any:
    yield
    while _CONNECTED_BACKENDS:
        backend = _CONNECTED_BACKENDS.pop()
        try:
            backend.disconnect()
        except BaseException:
            pass


def _wait_until(predicate: Any, timeout: float = 1.0) -> bool:
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        if predicate():
            return True
        Event().wait(0.005)
    return bool(predicate())


class _DeliverableConsumer:
    """Sync consumer double whose receive waits until delivery or close."""

    def __init__(self) -> None:
        self.receive_started = Event()
        self._condition = Condition()
        self._closed = False
        self._deliveries: deque[Any] = deque()

    def receive(self, *, timeout_millis: int) -> Any:
        del timeout_millis
        with self._condition:
            self.receive_started.set()
            while not self._deliveries and not self._closed:
                self._condition.wait()
            if self._closed:
                raise RuntimeError("consumer closed")
            return self._deliveries.popleft()

    def deliver(self, message: Any) -> None:
        with self._condition:
            self._deliveries.append(message)
            self._condition.notify_all()

    def close(self) -> None:
        with self._condition:
            self._closed = True
            self._condition.notify_all()


def _message(payload: bytes, message_id: Any) -> MagicMock:
    message = MagicMock(name=f"message-{payload!r}")
    message.data.return_value = payload
    message.message_id.return_value = message_id
    return message


class _EntryGate:
    """Lifecycle lock wrapper that blocks a named thread on one entry."""

    def __init__(self, lock: Any, target_name: str, trigger_entry: int) -> None:
        self._lock = lock
        self._target_name = target_name
        self._trigger_entry = trigger_entry
        self.entries = 0
        self.entered = Event()
        self.triggered = Event()
        self.allow = Event()

    def acquire(self, *args: Any, **kwargs: Any) -> bool:
        if current_thread().name == self._target_name:
            self.entries += 1
            entry = self.entries
            if entry == self._trigger_entry:
                self.triggered.set()
                self.allow.wait(timeout=3.0)
            acquired = self._lock.acquire(*args, **kwargs)
            if entry == 2 and acquired:
                self.entered.set()
            return acquired
        return self._lock.acquire(*args, **kwargs)

    def release(self) -> None:
        self._lock.release()

    def __enter__(self) -> _EntryGate:
        self.acquire()
        return self

    def __exit__(self, *_args: Any) -> None:
        self.release()


@pytest.mark.parametrize("teardown", ["disconnect", "failed-connect-abort"])
def test_pulsar_client_close_defers_until_stuck_consumer_retirement_exits(
    mocker: Any, teardown: str
) -> None:
    """A timed-out consumer close must not overlap client.close()."""
    release_close = Event()
    receive_started = Event()
    close_started = Event()
    consumer_close_finished = Event()
    client_closed = Event()
    overlap: list[bool] = []

    consumer = MagicMock(name="stuck-consumer")

    def receive(*, timeout_millis: int) -> Any:
        del timeout_millis
        receive_started.set()
        release_close.wait(timeout=2.0)
        raise RuntimeError("consumer closed")

    def close() -> None:
        close_started.set()
        release_close.wait(timeout=2.0)
        consumer_close_finished.set()

    def client_close() -> None:
        if not consumer_close_finished.is_set():
            overlap.append(True)
        client_closed.set()

    consumer.receive.side_effect = receive
    consumer.close.side_effect = close
    client = MagicMock(name="pulsar-client")
    client.subscribe.return_value = consumer
    client.close.side_effect = client_close
    mocker.patch.object(pulsar, "Client", return_value=client)
    backend = PulsarBackend(PulsarSettings())
    backend._receive_shutdown_timeout = 0.05
    backend.connect()
    _CONNECTED_BACKENDS.append(backend)

    assert backend.pop("deferred-close", timeout=0) is None
    assert receive_started.wait(timeout=0.5)

    started = monotonic()
    if teardown == "disconnect":
        backend.disconnect()
    else:
        generation = backend._lifecycle_generation
        backend._abort_failed_connect(client, generation)
    elapsed = monotonic() - started

    assert elapsed < 0.5
    assert close_started.is_set()
    assert not client_closed.is_set()

    release_close.set()
    assert consumer_close_finished.wait(timeout=0.5)
    assert client_closed.wait(timeout=0.5)
    assert overlap == []
    client.close.assert_called_once_with()
    consumer.close.assert_called_once_with()


def test_pulsar_stale_terminal_waiter_does_not_remove_replacement_pump(
    mocker: Any,
) -> None:
    """A waiter woken from a retired pump must not touch the replacement."""
    receive_started = Event()
    release_failure = Event()
    failed_consumer = MagicMock(name="failed-consumer")

    def failing_receive(*, timeout_millis: int) -> Any:
        del timeout_millis
        receive_started.set()
        release_failure.wait(timeout=2.0)
        raise RuntimeError("failed receive")

    failed_consumer.receive.side_effect = failing_receive
    replacement_consumer = _DeliverableConsumer()
    client = MagicMock(name="pulsar-client")
    client.subscribe.side_effect = [failed_consumer, replacement_consumer]
    mocker.patch.object(pulsar, "Client", return_value=client)
    backend = PulsarBackend(PulsarSettings())
    backend.connect()
    _CONNECTED_BACKENDS.append(backend)
    topic = "scrapy-stale-waiter"

    assert backend.pop("stale-waiter", timeout=0) is None
    failed_pump = backend._receive_pumps[topic]
    assert receive_started.wait(timeout=0.5)

    gate = _EntryGate(backend._lifecycle_lock, "stale-pump-waiter", 3)
    backend._lifecycle_lock = gate  # type: ignore[assignment]
    waiter_results: list[Any] = []

    def wait_for_old_pump() -> None:
        try:
            waiter_results.append(backend.pop("stale-waiter", timeout=5.0))
        except BaseException as error:
            waiter_results.append(error)

    waiter = Thread(target=wait_for_old_pump, name="stale-pump-waiter")
    waiter.start()
    try:
        assert gate.entered.wait(timeout=0.5)
        # Entering the lifecycle lock and then waiting on the condition guarantees
        # the waiter observed the healthy pump before the failure is published.
        gate.acquire()
        gate.release()
        assert failed_pump.condition.acquire(timeout=1.0)
        failed_pump.condition.release()
        # Let the worker publish the terminal failure; the waiter wakes and blocks
        # on its third lifecycle acquire before mutating any pump state.
        release_failure.set()
        assert gate.triggered.wait(timeout=1.0)

        with pytest.raises(QueueError):
            backend.pop("stale-waiter", timeout=0)
        assert failed_pump not in backend._receive_pumps.values()
        assert _wait_until(lambda: backend._consumer_retirements == {})

        assert backend.pop("stale-waiter", timeout=0) is None
        replacement_pump = backend._receive_pumps[topic]
        assert replacement_pump is not failed_pump
        assert replacement_consumer.receive_started.wait(timeout=0.5)

        gate.allow.set()
        waiter.join(timeout=1.0)
        assert not waiter.is_alive()
        assert len(waiter_results) == 1
        assert isinstance(waiter_results[0], QueueError)
        assert backend._receive_pumps.get(topic) is replacement_pump
        assert backend._consumers.get(topic) is replacement_consumer

        replacement_consumer.deliver(_message(b"replacement", object()))
        assert backend.pop("stale-waiter", timeout=1.0) == b"replacement"
    finally:
        release_failure.set()
        gate.allow.set()
        waiter.join(timeout=1.0)


@pytest.mark.parametrize(
    ("worker_present", "captured_stop"),
    [(True, True), (False, True), (False, False)],
    ids=["live-old-worker", "worker-exited-old-stop", "worker-exited-no-stop"],
)
def test_rocketmq_stale_pump_shutdown_preserves_replacement_stop_event(
    worker_present: bool, captured_stop: bool
) -> None:
    """Finishing an old pump fence must not clear a replacement stop event."""
    backend = RocketMQBackend(RocketMQSettings())
    old_stop = Event()
    new_stop = Event()
    old_worker = MagicMock(name="old-receive-worker")
    old_worker.ident = 1
    old_worker.is_alive.return_value = False
    worker = old_worker if worker_present else None
    backend._receive_worker = worker
    backend._receive_stop = new_stop

    worker_stopped, error = backend._finish_receive_pump_shutdown(
        worker, old_stop if captured_stop else None
    )

    assert worker_stopped is True
    assert error is None
    assert backend._receive_worker is None
    assert backend._receive_stop is new_stop


def test_rocketmq_pump_shutdown_clears_its_own_stop_event() -> None:
    backend = RocketMQBackend(RocketMQSettings())
    stop = Event()
    backend._receive_stop = stop

    worker_stopped, error = backend._finish_receive_pump_shutdown(None, stop)

    assert worker_stopped is True
    assert error is None
    assert backend._receive_stop is None
