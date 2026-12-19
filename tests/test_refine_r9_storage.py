"""Round-9 hardening tests for storage strategies."""

from __future__ import annotations

import logging
import sys
import threading
import time
from typing import Any

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from scrapy_extension.exceptions import StorageError
from scrapy_extension.monitor.base import Monitor
from scrapy_extension.storage.strategies import BatchedStorageStrategy
from scrapy_extension.storage.strategies import batched as batched_module


class _ExceptionContextHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.records: list[logging.LogRecord] = []
        self.contexts: list[tuple[object, object, object]] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)
        self.contexts.append(sys.exc_info())


class _ContextMonitor(Monitor):
    def __init__(self) -> None:
        self.store_contexts: list[BaseException | None] = []
        self.depth_contexts: list[BaseException | None] = []
        self.error_contexts: list[BaseException | None] = []
        self.stores: list[str] = []
        self.depths: list[int] = []

    def on_store(self, key: str) -> None:
        self.stores.append(key)
        self.store_contexts.append(sys.exc_info()[1])

    def on_buffer_depth(self, depth: int) -> None:
        self.depths.append(depth)
        self.depth_contexts.append(sys.exc_info()[1])

    def on_error(self, operation: str, error: BaseException) -> None:
        del operation, error
        self.error_contexts.append(sys.exc_info()[1])


class _RecordingBackend:
    def __init__(self) -> None:
        self.records: list[tuple[str, bytes, int | None]] = []

    def store(self, key: str, value: bytes, ttl: int | None = None) -> None:
        self.records.append((key, value, ttl))

    @property
    def keys(self) -> list[str]:
        return [key for key, _value, _ttl in self.records]


@pytest.fixture
def batched_log_capture() -> Any:
    handler = _ExceptionContextHandler()
    previous_level = batched_module.logger.level
    batched_module.logger.setLevel(logging.DEBUG)
    batched_module.logger.addHandler(handler)
    try:
        yield handler
    finally:
        batched_module.logger.removeHandler(handler)
        batched_module.logger.setLevel(previous_level)


def test_flush_backend_failure_diagnostics_leave_exception_suite(
    batched_log_capture: _ExceptionContextHandler,
    mocker,
) -> None:
    """Recovery warning and depth publication must not expose sys.exc_info."""
    failure = RuntimeError("backend-down-marker")
    backend = mocker.Mock()
    backend.store.side_effect = failure
    monitor = _ContextMonitor()
    strategy = BatchedStorageStrategy(threshold=100, monitor=monitor)
    strategy.store(backend, "k1", b"v1")
    strategy.store(backend, "k2", b"v2")

    with pytest.raises(RuntimeError) as raised:
        strategy.flush()

    assert raised.value is failure
    assert strategy.pending == 2
    assert monitor.depth_contexts
    assert all(context is None for context in monitor.depth_contexts)
    assert batched_log_capture.records
    assert batched_log_capture.contexts == [(None, None, None)] * len(
        batched_log_capture.records
    )
    assert all(
        "backend-down-marker" not in record.getMessage()
        for record in batched_log_capture.records
    )

    backend.store.side_effect = None
    strategy.flush()
    assert strategy.pending == 0
    assert [call.args[0] for call in backend.store.call_args_list] == [
        "k1",
        "k1",
        "k2",
    ]


def test_on_store_control_failure_recovers_tail_without_active_exception(
    mocker,
) -> None:
    control = SystemExit("monitor-control-marker")
    backend = mocker.Mock()
    monitor = _ContextMonitor()

    def interrupt_second(key: str) -> None:
        if key == "k2":
            raise control

    monitor.on_store = interrupt_second  # type: ignore[method-assign]
    strategy = BatchedStorageStrategy(threshold=3, monitor=monitor)
    strategy.store(backend, "k1", b"v1")
    strategy.store(backend, "k2", b"v2")

    with pytest.raises(SystemExit) as raised:
        strategy.store(backend, "k3", b"v3")

    assert raised.value is control
    assert strategy.pending == 1
    assert [entry[1] for entry in strategy._buffer] == ["k3"]
    assert monitor.depth_contexts
    assert all(context is None for context in monitor.depth_contexts)


def test_close_retry_monitor_callbacks_do_not_see_first_failure(mocker) -> None:
    backend = mocker.Mock()
    attempts = {"count": 0}

    def fail_once(key: str, value: bytes, ttl: int | None = None) -> None:
        del key, value, ttl
        attempts["count"] += 1
        if attempts["count"] == 1:
            raise RuntimeError("transient-close-marker")

    backend.store.side_effect = fail_once
    monitor = _ContextMonitor()
    strategy = BatchedStorageStrategy(threshold=100, monitor=monitor)
    strategy.store(backend, "k1", b"v1")
    strategy.store(backend, "k2", b"v2")

    strategy.close()

    assert backend.store.call_count == 3
    assert monitor.stores == ["k1", "k2"]
    assert monitor.store_contexts
    assert all(context is None for context in monitor.store_contexts)
    assert monitor.depth_contexts
    assert all(context is None for context in monitor.depth_contexts)
    assert strategy.pending == 0


def test_close_preserves_first_control_error_and_retries_stop_signal(
    mocker,
) -> None:
    backend = mocker.Mock()
    strategy = BatchedStorageStrategy(threshold=100)
    strategy.store(backend, "k", b"v")
    first_error = KeyboardInterrupt("stop interrupted")
    stop = mocker.Mock()
    stop.set.side_effect = [first_error, None]
    strategy._stop = stop

    class _JoinInterruptedFlusher:
        def is_alive(self) -> bool:
            return True

        def join(self, timeout: float | None = None) -> None:
            del timeout
            raise SystemExit("join interrupted")

    strategy._flusher = _JoinInterruptedFlusher()  # type: ignore[assignment]

    with pytest.raises(KeyboardInterrupt) as raised:
        strategy.close()

    assert raised.value is first_error
    assert stop.set.call_count == 2
    backend.store.assert_called_once_with("k", b"v", ttl=None)
    assert strategy.pending == 0


def test_close_ordinary_lock_failure_does_not_spin_until_deadline(
    monkeypatch, mocker
) -> None:
    monkeypatch.setattr(batched_module, "_CLOSE_DRAIN_DEADLINE_S", 1.0)
    backend = mocker.Mock()
    strategy = BatchedStorageStrategy(threshold=100)
    strategy.store(backend, "k", b"v")
    lock = mocker.Mock()
    lock.acquire.side_effect = RuntimeError("lock-broken")
    strategy._flush_lock = lock

    started = time.monotonic()
    with pytest.raises(RuntimeError, match="lock-broken"):
        strategy.close()
    elapsed = time.monotonic() - started

    assert elapsed < 0.2
    assert strategy.pending == 1
    backend.store.assert_not_called()


def test_age_wait_interval_is_bounded_for_huge_and_tiny_ages() -> None:
    huge = BatchedStorageStrategy(max_buffer_age_s=1e100)
    huge_interval = huge._next_age_wait_interval(1e100)
    assert huge_interval <= threading.TIMEOUT_MAX
    assert huge_interval >= batched_module._AGE_WAIT_FLOOR_S

    tiny = BatchedStorageStrategy(max_buffer_age_s=1e-9)
    tiny_interval = tiny._next_age_wait_interval(1e-9)
    assert tiny_interval >= batched_module._AGE_WAIT_FLOOR_S


@settings(
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
    max_examples=40,
)
@given(
    age=st.floats(
        min_value=0.0,
        max_value=1e308,
        allow_nan=False,
        allow_infinity=False,
        exclude_min=True,
    )
)
def test_age_wait_interval_bounds_hold_for_any_finite_positive_age(age: float) -> None:
    strategy = BatchedStorageStrategy(max_buffer_age_s=age)
    empty_interval = strategy._next_age_wait_interval(age)
    assert batched_module._AGE_WAIT_FLOOR_S <= empty_interval <= threading.TIMEOUT_MAX
    with strategy._lock:
        strategy._buffer.append((object(), "k", b"v", None))
        strategy._oldest_ts = time.monotonic()
    live_interval = strategy._next_age_wait_interval(age)
    assert batched_module._AGE_WAIT_FLOOR_S <= live_interval <= threading.TIMEOUT_MAX


def test_huge_max_buffer_age_keeps_real_flusher_alive_and_closes_promptly() -> None:
    backend = _RecordingBackend()
    strategy = BatchedStorageStrategy(threshold=100, max_buffer_age_s=1e100)
    strategy.store(backend, "k", b"v")
    flusher = strategy._flusher
    assert flusher is not None
    time.sleep(0.05)
    assert flusher.is_alive(), "huge finite age killed the age-flusher thread"

    started = time.monotonic()
    strategy.close()
    elapsed = time.monotonic() - started

    assert elapsed < 2.0
    assert not flusher.is_alive()
    assert backend.keys == ["k"]
    assert strategy.pending == 0


def test_dead_age_flusher_is_restarted_by_later_store() -> None:
    backend = _RecordingBackend()
    stored = threading.Event()
    original_store = backend.store

    def store(key: str, value: bytes, ttl: int | None = None) -> None:
        original_store(key, value, ttl)
        stored.set()

    backend.store = store  # type: ignore[method-assign]

    dead_flusher = threading.Thread(target=lambda: None, daemon=True)
    dead_flusher.start()
    dead_flusher.join(timeout=2.0)
    assert not dead_flusher.is_alive()

    strategy = BatchedStorageStrategy(threshold=100, max_buffer_age_s=0.02)
    strategy._flusher = dead_flusher
    strategy.store(backend, "k", b"v")

    new_flusher = strategy._flusher
    assert new_flusher is not None
    assert new_flusher is not dead_flusher
    assert stored.wait(timeout=1.0)
    assert backend.keys == ["k"]
    assert strategy.pending == 0
    strategy.close()


def test_reentrant_monitor_flush_and_close_fail_fast(monkeypatch, mocker) -> None:
    monkeypatch.setattr(batched_module, "_FLUSH_LOCK_TIMEOUT_S", 0.2)
    monkeypatch.setattr(batched_module, "_CLOSE_DRAIN_DEADLINE_S", 0.2)
    backend = mocker.Mock()
    results: list[tuple[str, BaseException | None, float]] = []

    class _ReentrantMonitor(Monitor):
        def __init__(self, strategy: BatchedStorageStrategy) -> None:
            self.strategy = strategy
            self.store_calls = 0

        def on_store(self, key: str) -> None:
            del key
            self.store_calls += 1
            if self.store_calls != 1:
                return
            started = time.monotonic()
            try:
                self.strategy.flush()
            except BaseException as error:  # noqa: BLE001 - asserted below
                results.append(("flush", error, time.monotonic() - started))
            else:
                results.append(("flush", None, time.monotonic() - started))

            started = time.monotonic()
            try:
                self.strategy.close()
            except BaseException as error:  # noqa: BLE001 - asserted below
                results.append(("close", error, time.monotonic() - started))
            else:
                results.append(("close", None, time.monotonic() - started))

    strategy = BatchedStorageStrategy(threshold=2)
    monitor = _ReentrantMonitor(strategy)
    strategy.set_monitor(monitor)
    strategy.store(backend, "k1", b"v1")
    strategy.store(backend, "k2", b"v2")

    assert [entry[0] for entry in results] == ["flush", "close"]
    flush_error = results[0][1]
    close_error = results[1][1]
    assert type(flush_error) is StorageError
    assert str(flush_error) == "Batched storage flush failed."
    assert isinstance(close_error, RuntimeError)
    assert "cannot re-enter an active flush" in str(close_error)
    assert results[0][2] < 0.1
    assert results[1][2] < 0.1
    assert strategy._closed is False
    assert strategy.pending == 0
    assert [call.args[0] for call in backend.store.call_args_list] == ["k1", "k2"]

    strategy.close()
    assert strategy.pending == 0
    assert [call.args[0] for call in backend.store.call_args_list] == ["k1", "k2"]


def test_age_worker_monitor_callback_can_close_itself() -> None:
    class _FailFirstBackend:
        def __init__(self) -> None:
            self.writes: list[str] = []

        def store(self, key: str, value: bytes, ttl: int | None = None) -> None:
            del value, ttl
            if not self.writes:
                self.writes.append("failed")
                raise RuntimeError("backend down")
            self.writes.append(key)

    backend = _FailFirstBackend()
    done = threading.Event()
    results: list[tuple[str, BaseException | None]] = []

    class _AgeCloseMonitor(Monitor):
        def __init__(self, strategy: BatchedStorageStrategy) -> None:
            self.strategy = strategy

        def on_error(self, operation: str, error: BaseException) -> None:
            del operation, error
            try:
                self.strategy.close()
            except BaseException as raised:  # noqa: BLE001 - asserted below
                results.append(("error", raised))
            else:
                results.append(("ok", None))
            finally:
                done.set()

        def on_buffer_depth(self, depth: int) -> None:
            del depth

        def on_store(self, key: str) -> None:
            del key

    strategy = BatchedStorageStrategy(threshold=100, max_buffer_age_s=0.01)
    monitor = _AgeCloseMonitor(strategy)
    strategy.set_monitor(monitor)
    strategy.store(backend, "k", b"v")

    assert done.wait(timeout=2.0)
    assert results == [("ok", None)]
    flusher = strategy._flusher
    assert flusher is not None
    deadline = time.monotonic() + 2.0
    while flusher.is_alive() and time.monotonic() < deadline:
        time.sleep(0.005)
    assert not flusher.is_alive()
    assert strategy.pending == 0
    assert backend.writes == ["failed", "k"]
