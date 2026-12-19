"""Round-8 hardening tests for storage strategies."""

from __future__ import annotations

import threading
import time
from decimal import Decimal
from typing import Any

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from scrapy_extension.exceptions import ConfigurationError, StorageError
from scrapy_extension.monitor.base import Monitor, NullMonitor
from scrapy_extension.storage.strategies import (
    BatchedStorageStrategy,
    create_storage_strategy,
)


class _FaultyPublicationStrategy(BatchedStorageStrategy):
    """Fail one chosen state assignment after it has been published."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        object.__setattr__(self, "_failure_attribute", None)
        object.__setattr__(self, "_publication_failure", None)
        super().__init__(*args, **kwargs)

    def arm(self, attribute: str, error: BaseException) -> None:
        object.__setattr__(self, "_failure_attribute", attribute)
        object.__setattr__(self, "_publication_failure", error)

    def disarm(self) -> None:
        object.__setattr__(self, "_failure_attribute", None)
        object.__setattr__(self, "_publication_failure", None)

    def __setattr__(self, name: str, value: object) -> None:
        object.__setattr__(self, name, value)
        if name == object.__getattribute__(self, "_failure_attribute"):
            error = object.__getattribute__(self, "_publication_failure")
            object.__setattr__(self, "_failure_attribute", None)
            assert error is not None
            raise error


class _GaugeMonitor(Monitor):
    def __init__(self) -> None:
        self.calls: list[int] = []
        self.lock = threading.Lock()

    def on_buffer_depth(self, depth: int) -> None:
        with self.lock:
            self.calls.append(depth)

    def on_store(self, key: str) -> None:
        pass

    def on_error(self, operation: str, error: BaseException) -> None:
        pass


@pytest.mark.parametrize(
    "age",
    [
        True,
        False,
        "0.5",
        b"0.5",
        Decimal("0.5"),
        0,
        0.0,
        -0.1,
        float("nan"),
        float("inf"),
        float("-inf"),
        10**400,
    ],
)
def test_batched_constructor_rejects_invalid_max_buffer_age(age: object) -> None:
    with pytest.raises(ValueError, match="max_buffer_age_s"):
        BatchedStorageStrategy(max_buffer_age_s=age)  # type: ignore[arg-type]


@pytest.mark.parametrize("age", [1, 2.5])
def test_batched_constructor_normalizes_valid_max_buffer_age(age: int | float) -> None:
    strategy = BatchedStorageStrategy(max_buffer_age_s=age)
    assert type(strategy.max_buffer_age_s) is float
    assert strategy.max_buffer_age_s == float(age)


class _IntSubclass(int):
    pass


class _FloatSubclass(float):
    pass


@pytest.mark.parametrize("threshold", [_IntSubclass(2), _IntSubclass(0)])
def test_batched_constructor_rejects_int_subclass_threshold(threshold: int) -> None:
    with pytest.raises(ValueError, match="threshold"):
        BatchedStorageStrategy(threshold=threshold)


@pytest.mark.parametrize("max_pending", [_IntSubclass(4), _IntSubclass(1)])
def test_batched_constructor_rejects_int_subclass_max_pending(
    max_pending: int,
) -> None:
    with pytest.raises(ValueError, match="max_pending"):
        BatchedStorageStrategy(threshold=2, max_pending=max_pending)


@pytest.mark.parametrize("age", [_IntSubclass(1), _FloatSubclass(0.5)])
def test_batched_constructor_rejects_numeric_subclass_age(age: object) -> None:
    with pytest.raises(ValueError, match="max_buffer_age_s"):
        BatchedStorageStrategy(max_buffer_age_s=age)  # type: ignore[arg-type]


def test_batched_constructor_accepts_unbounded_int_threshold() -> None:
    threshold = 10**400
    strategy = BatchedStorageStrategy(threshold=threshold)
    assert strategy.threshold == threshold
    assert strategy.max_pending == 2 * threshold


@pytest.mark.parametrize(
    "age",
    [
        True,
        0,
        -1,
        float("nan"),
        float("inf"),
        "bad",
        "0",
        "-1",
        "1e999",
        Decimal("0.5"),
        10**400,
    ],
)
def test_factory_rejects_invalid_max_buffer_age(age: object) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        create_storage_strategy("batched", max_buffer_age_s=age)
    assert exc_info.value.setting_name == "max_buffer_age_s"


@pytest.mark.parametrize("age", [1, 0.5, "0.5"])
def test_factory_parses_valid_max_buffer_age(age: object) -> None:
    strategy = create_storage_strategy("batched", max_buffer_age_s=age)
    assert isinstance(strategy, BatchedStorageStrategy)
    assert strategy.max_buffer_age_s == float(age)  # type: ignore[arg-type]


def test_factory_accepts_unbounded_int_threshold() -> None:
    threshold = 10**400
    strategy = create_storage_strategy("batched", threshold=threshold)
    assert isinstance(strategy, BatchedStorageStrategy)
    assert strategy.threshold == threshold


def test_factory_reports_unhashable_name_as_configuration_error() -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        create_storage_strategy(["not", "a", "strategy"])  # type: ignore[arg-type]
    assert exc_info.value.setting_name == "storage_strategy"


def test_concurrent_flush_gauge_cannot_be_overwritten_by_stale_store(mocker) -> None:
    """A preempted store must not publish a depth older than a newer flush."""
    backend = mocker.Mock()
    monitor = _GaugeMonitor()
    strategy = BatchedStorageStrategy(threshold=10, monitor=monitor)
    original_emit = strategy._emit_buffer_depth
    store_entered = threading.Event()
    release_store = threading.Event()
    flush_written = threading.Event()
    first_emit = True

    def pause_first_store_emit(depth: int) -> None:
        nonlocal first_emit
        if first_emit and depth == 1:
            first_emit = False
            store_entered.set()
            assert release_store.wait(timeout=2.0)
        original_emit(depth)

    mocker.patch.object(
        strategy, "_emit_buffer_depth", side_effect=pause_first_store_emit
    )
    store_done = threading.Event()
    flush_done = threading.Event()
    errors: list[BaseException] = []

    def run_store() -> None:
        try:
            strategy.store(backend, "k1", b"v1")
        except BaseException as error:  # noqa: BLE001 - captured for assertion
            errors.append(error)
        finally:
            store_done.set()

    def run_flush() -> None:
        try:
            strategy.flush()
        except BaseException as error:  # noqa: BLE001 - captured for assertion
            errors.append(error)
        finally:
            flush_done.set()

    backend.store.side_effect = lambda *_args, **_kwargs: flush_written.set()
    store_thread = threading.Thread(target=run_store, daemon=True)
    store_thread.start()
    assert store_entered.wait(timeout=2.0), "store did not reach its depth publication"
    flush_thread = threading.Thread(target=run_flush, daemon=True)
    flush_thread.start()
    assert flush_written.wait(timeout=2.0), "flush did not write the buffered item"
    # Give the flush thread time to reach the gauge-publication lock while the
    # earlier store publication is still active.
    time.sleep(0.05)
    try:
        assert backend.store.call_count == 1
    finally:
        release_store.set()
    store_thread.join(timeout=2.0)
    flush_thread.join(timeout=2.0)

    assert not store_thread.is_alive()
    assert not flush_thread.is_alive()
    assert errors == []
    assert strategy.pending == 0
    assert monitor.calls[-1] == 0


@pytest.mark.parametrize("attribute", ["_buffer", "_oldest_ts", "_in_flight_count"])
def test_flush_snapshot_publication_interrupt_rolls_back(
    attribute: str, mocker
) -> None:
    backend = mocker.Mock()
    strategy = _FaultyPublicationStrategy(threshold=100)
    strategy.store(backend, "k1", b"v1")
    strategy.store(backend, "k2", b"v2")
    original_oldest = strategy._oldest_ts
    assert original_oldest is not None
    interrupt = KeyboardInterrupt(f"snapshot {attribute} interrupted")
    strategy.arm(attribute, interrupt)

    with pytest.raises(KeyboardInterrupt) as raised:
        strategy.flush()

    assert raised.value is interrupt
    assert strategy._in_flight_count == 0
    assert strategy.pending == 2
    assert [entry[1] for entry in strategy._buffer] == ["k1", "k2"]
    assert strategy._oldest_ts == original_oldest
    backend.store.assert_not_called()

    strategy.flush()
    assert [call.args[0] for call in backend.store.call_args_list] == ["k1", "k2"]
    assert strategy.pending == 0


def test_store_oldest_timestamp_publication_interrupt_rolls_back_admission(
    mocker,
) -> None:
    backend = mocker.Mock()
    strategy = _FaultyPublicationStrategy(threshold=10)
    interrupt = KeyboardInterrupt("oldest timestamp interrupted")
    strategy.arm("_oldest_ts", interrupt)

    with pytest.raises(KeyboardInterrupt) as raised:
        strategy.store(backend, "k1", b"v1")

    assert raised.value is interrupt
    assert strategy._buffer == []
    assert strategy._oldest_ts is None
    assert strategy._in_flight_count == 0
    assert strategy.pending == 0
    backend.store.assert_not_called()

    strategy.store(backend, "k2", b"v2")
    assert strategy.pending == 1
    strategy.flush()
    backend.store.assert_called_once_with("k2", b"v2", ttl=None)


@pytest.mark.parametrize("attribute", ["_buffer", "_oldest_ts", "_in_flight_count"])
def test_requeue_snapshot_tail_publication_interrupt_rolls_back(
    attribute: str, mocker
) -> None:
    backend = mocker.Mock()
    strategy = _FaultyPublicationStrategy(threshold=10)
    with strategy._lock:
        strategy._in_flight_count = 1
        strategy._buffer.append((backend, "new", b"v", None))
        strategy._oldest_ts = 123.0
    interrupt = MemoryError(f"requeue {attribute} interrupted")
    strategy.arm(attribute, interrupt)

    with pytest.raises(MemoryError) as raised:
        strategy._requeue_snapshot_tail([(backend, "old", b"o", None)])

    assert raised.value is interrupt
    assert strategy._in_flight_count == 1
    assert strategy.pending == 2
    assert [entry[1] for entry in strategy._buffer] == ["new"]
    assert strategy._oldest_ts == 123.0

    strategy._requeue_snapshot_tail([(backend, "old", b"o", None)])
    assert strategy._in_flight_count == 0
    assert strategy.pending == 2
    assert [entry[1] for entry in strategy._buffer] == ["old", "new"]
    assert strategy._oldest_ts == 123.0


@pytest.mark.parametrize("attribute", ["_buffer", "_oldest_ts", "_in_flight_count"])
def test_backend_failure_recovery_publication_interrupt_preserves_tail(
    attribute: str, mocker
) -> None:
    backend = mocker.Mock()
    strategy = _FaultyPublicationStrategy(threshold=10)

    def fail_and_arm(key: str, _value: bytes, *, ttl: int | None = None) -> None:
        strategy.arm(attribute, MemoryError(f"recovery {attribute} interrupted"))
        raise RuntimeError("backend down")

    # Arm inside the failing backend write; the snapshot itself is therefore
    # published normally and only recovery publication is interrupted.
    backend.store.side_effect = fail_and_arm
    strategy.store(backend, "k1", b"v1")
    strategy.store(backend, "k2", b"v2")

    with pytest.raises(RuntimeError, match="backend down"):
        strategy.flush()

    assert strategy._in_flight_count == 0
    assert strategy.pending == 2
    assert [entry[1] for entry in strategy._buffer] == ["k1", "k2"]
    assert strategy._oldest_ts is not None
    assert backend.store.call_count == 1

    backend.store.side_effect = None
    strategy.flush()
    assert [call.args[0] for call in backend.store.call_args_list] == [
        "k1",
        "k1",
        "k2",
    ]
    assert strategy.pending == 0


@pytest.mark.parametrize("raise_after_release", [False, True])
@pytest.mark.parametrize("item_count", [1, 3])
def test_release_interrupt_preserves_unattempted_tail_without_duplicate(
    raise_after_release: bool,
    item_count: int,
    monkeypatch,
    mocker,
) -> None:
    backend = mocker.Mock()
    strategy = BatchedStorageStrategy(threshold=100)
    for index in range(item_count):
        strategy.store(backend, f"k{index}", b"v")
    original_release = strategy._release_persisted_entry
    calls = 0
    interrupt = KeyboardInterrupt("release interrupted")

    def interrupted_release() -> None:
        nonlocal calls
        calls += 1
        if raise_after_release:
            original_release()
            if calls == 1:
                raise interrupt
            return
        if calls == 1:
            raise interrupt
        original_release()

    monkeypatch.setattr(strategy, "_release_persisted_entry", interrupted_release)

    with pytest.raises(KeyboardInterrupt) as raised:
        strategy.flush()

    assert raised.value is interrupt
    assert strategy._in_flight_count == 0
    assert strategy.pending == item_count - 1
    assert [entry[1] for entry in strategy._buffer] == [
        f"k{index}" for index in range(1, item_count)
    ]
    assert [call.args[0] for call in backend.store.call_args_list] == ["k0"]

    strategy.flush()
    assert [call.args[0] for call in backend.store.call_args_list] == [
        f"k{index}" for index in range(item_count)
    ]
    assert strategy.pending == 0


def test_recursive_flusher_publication_interrupt_rolls_back(mocker) -> None:
    strategy = _FaultyPublicationStrategy(threshold=100, max_buffer_age_s=10.0)
    interrupt = SystemExit("flusher publication interrupted")
    strategy.arm("_flusher", interrupt)

    with pytest.raises(SystemExit) as raised:
        strategy._ensure_flusher()

    assert raised.value is interrupt
    assert strategy._flusher is None

    strategy._ensure_flusher()
    assert strategy._flusher is not None
    assert strategy._flusher.is_alive()
    strategy.close()


def test_close_fence_publication_interrupt_rolls_back(mocker) -> None:
    backend = mocker.Mock()
    strategy = _FaultyPublicationStrategy(threshold=100)
    strategy.store(backend, "k1", b"v1")
    interrupt = KeyboardInterrupt("close fence interrupted")
    strategy.arm("_closed", interrupt)

    with pytest.raises(KeyboardInterrupt) as raised:
        strategy.close()

    assert raised.value is interrupt
    assert strategy._closed is False
    assert strategy.pending == 1
    backend.store.assert_not_called()

    strategy.close()
    backend.store.assert_called_once_with("k1", b"v1", ttl=None)
    assert strategy.pending == 0


def test_close_stop_signal_interrupt_still_drains_and_reraises(mocker) -> None:
    backend = mocker.Mock()
    strategy = BatchedStorageStrategy(threshold=100)
    strategy.store(backend, "k1", b"v1")
    interrupt = KeyboardInterrupt("stop signal interrupted")
    stop = mocker.Mock()
    stop.set.side_effect = interrupt
    strategy._stop = stop

    with pytest.raises(KeyboardInterrupt) as raised:
        strategy.close()

    assert raised.value is interrupt
    backend.store.assert_called_once_with("k1", b"v1", ttl=None)
    assert strategy.pending == 0

    strategy._stop = threading.Event()
    strategy.close()
    backend.store.assert_called_once()


def test_close_lock_timeout_error_is_redacted_storage_error(
    monkeypatch, mocker
) -> None:
    from scrapy_extension.storage.strategies import batched as batched_module

    monkeypatch.setattr(batched_module, "_CLOSE_DRAIN_DEADLINE_S", 0.01)
    backend = mocker.Mock()
    strategy = BatchedStorageStrategy(threshold=100)
    strategy.store(backend, "k1", b"v1")
    strategy._flush_lock.acquire()
    try:
        with pytest.raises(StorageError) as exc_info:
            strategy.close()
    finally:
        strategy._flush_lock.release()
    assert type(exc_info.value) is StorageError
    assert exc_info.value.key is None
    assert strategy.pending == 1


@settings(
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
    max_examples=60,
)
@given(
    item_count=st.integers(min_value=1, max_value=25),
    fail_index=st.integers(min_value=0, max_value=24),
)
def test_partial_failure_property_preserves_tail_and_accounting(
    item_count: int,
    fail_index: int,
    mocker,
) -> None:
    index = fail_index % item_count
    backend = mocker.Mock()
    attempts: list[str] = []
    failed = False

    def flaky_store(key: str, _value: bytes, *, ttl: int | None = None) -> None:
        nonlocal failed
        attempts.append(key)
        if len(attempts) == index + 1 and not failed:
            failed = True
            raise RuntimeError("transient failure")

    backend.store.side_effect = flaky_store
    strategy = BatchedStorageStrategy(threshold=item_count + 1)
    for position in range(item_count):
        strategy.store(backend, f"k{position}", b"v")
    assert strategy.pending == item_count
    assert strategy._in_flight_count == 0

    with pytest.raises(RuntimeError, match="transient failure"):
        strategy.flush()

    remaining = item_count - index
    assert strategy.pending == remaining
    assert strategy._in_flight_count == 0
    assert [entry[1] for entry in strategy._buffer] == [
        f"k{position}" for position in range(index, item_count)
    ]
    assert len(attempts) == index + 1

    strategy.flush()
    assert strategy.pending == 0
    assert strategy._in_flight_count == 0
    written = [call.args[0] for call in backend.store.call_args_list]
    assert written == [f"k{position}" for position in range(index + 1)] + [
        f"k{position}" for position in range(index, item_count)
    ]


def test_monitor_gauge_converges_with_concurrent_stores_and_flushes(mocker) -> None:
    backend = mocker.Mock()
    monitor = _GaugeMonitor()
    strategy = BatchedStorageStrategy(threshold=7, max_pending=1000, monitor=monitor)
    errors: list[BaseException] = []
    barrier = threading.Barrier(6)

    def store_worker(worker: int) -> None:
        try:
            barrier.wait(timeout=2.0)
            for index in range(40):
                strategy.store(backend, f"w{worker}-{index}", b"v")
        except BaseException as error:  # noqa: BLE001 - captured for assertion
            errors.append(error)

    def flush_worker() -> None:
        try:
            barrier.wait(timeout=2.0)
            for _ in range(20):
                strategy.flush()
        except BaseException as error:  # noqa: BLE001 - captured for assertion
            errors.append(error)

    threads = [
        threading.Thread(target=store_worker, args=(worker,), daemon=True)
        for worker in range(5)
    ]
    threads.append(threading.Thread(target=flush_worker, daemon=True))
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10.0)

    assert all(not thread.is_alive() for thread in threads)
    assert errors == []
    strategy.close()
    assert strategy.pending == 0
    assert monitor.calls[-1] == 0


def test_default_monitor_is_null_monitor() -> None:
    assert isinstance(BatchedStorageStrategy()._monitor, NullMonitor)
