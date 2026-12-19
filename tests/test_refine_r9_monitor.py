"""Round-9 monitor hardening: shared collector locks, reentry, and tags."""

from __future__ import annotations

import gc
import threading
import time
import weakref

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

import scrapy_extension.monitor.stats as stats_module
from scrapy_extension.monitor import (
    DEFAULT_POP_RATE_WINDOW_S,
    Monitor,
    NullMonitor,
    ScrapyStatsMonitor,
)
from scrapy_extension.monitor.stats import _pop_rate_window_tag


class _NonAtomicStats:
    """Collector whose read-modify-write increment has a forced yield point."""

    def __init__(self, *, delay: float = 0.0005) -> None:
        self._guard = threading.Lock()
        self._values: dict[str, int] = {}
        self._delay = delay

    def inc_value(self, key: str, **kwargs: object) -> None:
        del kwargs
        with self._guard:
            current = self._values.get(key, 0)
        time.sleep(self._delay)
        with self._guard:
            self._values[key] = current + 1

    def set_value(self, key: str, value: object, **kwargs: object) -> None:
        del key, value, kwargs
        raise AssertionError("unused")

    def snapshot(self) -> dict[str, int]:
        with self._guard:
            return dict(self._values)


class _SlowPairStats:
    """Collector recording depth/backpressure calls with a forced interleave."""

    def __init__(self) -> None:
        self._guard = threading.Lock()
        self.calls: list[tuple[str, object]] = []

    def set_value(self, key: str, value: object, **kwargs: object) -> None:
        del kwargs
        with self._guard:
            self.calls.append((key, value))
        if key == "queue/depth":
            time.sleep(0.001)

    def inc_value(self, key: str, **kwargs: object) -> None:
        del key, kwargs
        raise AssertionError("unused")


class _ReentrantDepthStats:
    def __init__(self) -> None:
        self.calls: list[tuple[str, object]] = []
        self.monitor: ScrapyStatsMonitor | None = None
        self.triggered = False

    def set_value(self, key: str, value: object, **kwargs: object) -> None:
        del kwargs
        self.calls.append((key, value))
        if key == "queue/depth" and value == 2_000 and not self.triggered:
            self.triggered = True
            assert self.monitor is not None
            self.monitor.on_queue_depth("q", 7)

    def inc_value(self, key: str, **kwargs: object) -> None:
        del key, kwargs
        raise AssertionError("unused")


class _UnhashableStats:
    __hash__ = None  # type: ignore[assignment]

    def __init__(self) -> None:
        self.calls: list[str] = []

    def inc_value(self, key: str, **kwargs: object) -> None:
        del kwargs
        self.calls.append(key)

    def set_value(self, key: str, value: object, **kwargs: object) -> None:
        del key, value, kwargs
        raise AssertionError("unused")


class _SlottedStats:
    __slots__ = ()

    def inc_value(self, key: str, **kwargs: object) -> None:
        del key, kwargs

    def set_value(self, key: str, value: object, **kwargs: object) -> None:
        del key, value, kwargs


class _InterruptOnceStats:
    def __init__(self) -> None:
        self.calls: list[str] = []
        self.fail_next = True

    def inc_value(self, key: str, **kwargs: object) -> None:
        del kwargs
        if self.fail_next:
            self.fail_next = False
            raise KeyboardInterrupt("stop")
        self.calls.append(key)

    def set_value(self, key: str, value: object, **kwargs: object) -> None:
        del key, value, kwargs
        raise AssertionError("unused")


def test_separate_monitors_sharing_collector_serialize_increments() -> None:
    stats = _NonAtomicStats()
    first = ScrapyStatsMonitor(stats)
    second = ScrapyStatsMonitor(stats)
    assert first._lock is second._lock

    thread_count = 2
    per_thread = 20
    barrier = threading.Barrier(thread_count)

    def worker(monitor: ScrapyStatsMonitor) -> None:
        barrier.wait(timeout=5.0)
        for _ in range(per_thread):
            monitor.on_push("q", 1.0)

    threads = [
        threading.Thread(target=worker, args=(first,), daemon=True),
        threading.Thread(target=worker, args=(second,), daemon=True),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10.0)
        assert not thread.is_alive()
    assert stats.snapshot() == {"queue/push_count": thread_count * per_thread}


def test_shared_lock_registry_is_per_collector_and_cleans_up() -> None:
    first_stats = _NonAtomicStats(delay=0.0)
    second_stats = _NonAtomicStats(delay=0.0)
    first_key = id(first_stats)
    lock = ScrapyStatsMonitor(first_stats)._lock
    other_lock = ScrapyStatsMonitor(second_stats)._lock
    assert lock is not other_lock
    assert first_key in stats_module._SHARED_STATS_LOCKS

    del first_stats
    gc.collect()
    assert first_key not in stats_module._SHARED_STATS_LOCKS


def test_unhashable_collector_shares_lock_and_slotted_fallback_still_works() -> None:
    unhashable = _UnhashableStats()
    first = ScrapyStatsMonitor(unhashable)
    second = ScrapyStatsMonitor(unhashable)
    assert first._lock is second._lock
    first.on_push("q", 1.0)
    second.on_dedup_hit("fp")
    assert unhashable.calls == ["queue/push_count", "dupefilter/hit_count"]

    slotted = _SlottedStats()
    with pytest.raises(TypeError):
        weakref.ref(slotted)
    third = ScrapyStatsMonitor(slotted)
    fourth = ScrapyStatsMonitor(slotted)
    assert third._lock is not fourth._lock
    third.on_push("q", 1.0)
    fourth.on_pop("q")


def test_shared_collector_depth_and_backpressure_pairs_stay_atomic() -> None:
    stats = _SlowPairStats()
    first = ScrapyStatsMonitor(stats, backpressure_threshold=1_000)
    second = ScrapyStatsMonitor(stats, backpressure_threshold=1_000)
    barrier = threading.Barrier(2)

    def worker(monitor: ScrapyStatsMonitor, depth: int) -> None:
        barrier.wait(timeout=5.0)
        for _ in range(10):
            monitor.on_queue_depth("q", depth)

    threads = [
        threading.Thread(target=worker, args=(first, 2_000), daemon=True),
        threading.Thread(target=worker, args=(second, 1), daemon=True),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10.0)
        assert not thread.is_alive()

    assert len(stats.calls) == 40
    for index in range(0, len(stats.calls), 2):
        first_key, depth = stats.calls[index]
        second_key, backpressure = stats.calls[index + 1]
        assert first_key == "queue/depth"
        assert second_key == "queue/backpressure"
        assert backpressure == (depth if depth > 1_000 else 0)


def test_shared_reentrant_lock_allows_cross_monitor_same_thread_callback() -> None:
    class _CallbackStats:
        def __init__(self) -> None:
            self.calls: list[str] = []
            self.second: ScrapyStatsMonitor | None = None
            self.fired = False

        def inc_value(self, key: str, **kwargs: object) -> None:
            del kwargs
            self.calls.append(key)
            if key == "queue/push_count" and not self.fired:
                self.fired = True
                assert self.second is not None
                self.second.on_dedup_hit("fp")

        def set_value(self, key: str, value: object, **kwargs: object) -> None:
            del key, value, kwargs
            raise AssertionError("unused")

    stats = _CallbackStats()
    first = ScrapyStatsMonitor(stats)
    second = ScrapyStatsMonitor(stats)
    assert first._lock is second._lock
    stats.second = second
    finished = threading.Event()

    def run() -> None:
        first.on_push("q", 1.0)
        finished.set()

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    assert finished.wait(timeout=5.0)
    thread.join(timeout=5.0)
    assert not thread.is_alive()
    assert stats.calls == ["queue/push_count", "dupefilter/hit_count"]


def test_control_exception_releases_shared_lock_for_later_hooks() -> None:
    stats = _InterruptOnceStats()
    first = ScrapyStatsMonitor(stats)
    second = ScrapyStatsMonitor(stats)
    with pytest.raises(KeyboardInterrupt):
        first.on_store("k")
    second.on_store("k")
    assert stats.calls == ["pipeline/store_count"]


class _HostileCompare:
    def __init__(self) -> None:
        self.calls = 0

    def __lt__(self, other: object) -> bool:
        del other
        self.calls += 1
        raise AssertionError("threshold comparison must not run")

    def __gt__(self, other: object) -> bool:
        del other
        self.calls += 1
        raise AssertionError("threshold comparison must not run")


class _RecordingStats:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str, object]] = []

    def inc_value(self, key: str, **kwargs: object) -> None:
        del kwargs
        self.calls.append(("inc", key, None))

    def set_value(self, key: str, value: object, **kwargs: object) -> None:
        del kwargs
        self.calls.append(("set", key, value))


def test_threshold_is_validated_once_per_depth_sample(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stats = _RecordingStats()
    monitor = ScrapyStatsMonitor(stats, backpressure_threshold=10)
    validate_calls = [0]
    original_validate = stats_module._exact_non_negative_int

    def counting_validate(value: object) -> int | None:
        validate_calls[0] += 1
        return original_validate(value)

    monkeypatch.setattr(stats_module, "_exact_non_negative_int", counting_validate)
    iterations = 25
    for _ in range(iterations):
        monitor.on_pop("q")
        monitor.on_last_pop_epoch(1_700_000_000.0)
        monitor.on_queue_depth("q", 5)
    assert validate_calls[0] == iterations


def test_threshold_mutation_reenables_and_disables_safely() -> None:
    stats = _RecordingStats()
    monitor = ScrapyStatsMonitor(stats, backpressure_threshold=10)
    monitor.backpressure_threshold = 20
    monitor.on_queue_depth("q", 11)
    assert stats.calls == [
        ("set", "queue/depth", 11),
        ("set", "queue/backpressure", 0),
    ]
    monitor.backpressure_threshold = 0
    monitor.on_queue_depth("q", 1)
    assert stats.calls[-2:] == [
        ("set", "queue/depth", 1),
        ("set", "queue/backpressure", 1),
    ]

    hostile = _HostileCompare()
    monitor.backpressure_threshold = hostile  # type: ignore[assignment]
    stats.calls.clear()
    monitor.on_queue_depth("q", 100)
    assert stats.calls == []
    assert hostile.calls == 0

    monitor.backpressure_threshold = 50
    monitor.on_queue_depth("q", 51)
    assert stats.calls == [
        ("set", "queue/depth", 51),
        ("set", "queue/backpressure", 51),
    ]


def test_reentrant_depth_hook_keeps_complete_pairs_contiguous() -> None:
    stats = _ReentrantDepthStats()
    monitor = ScrapyStatsMonitor(stats, backpressure_threshold=1_000)
    stats.monitor = monitor
    monitor.on_queue_depth("q", 2_000)
    assert stats.calls == [
        ("queue/depth", 2_000),
        ("queue/backpressure", 2_000),
        ("queue/depth", 7),
        ("queue/backpressure", 0),
    ]


def test_shared_lock_reentrant_depth_defers_across_shared_monitors() -> None:
    class _CrossMonitorDepthStats:
        def __init__(self) -> None:
            self.calls: list[tuple[str, object]] = []
            self.second: ScrapyStatsMonitor | None = None
            self.triggered = False

        def set_value(self, key: str, value: object, **kwargs: object) -> None:
            del kwargs
            self.calls.append((key, value))
            if key == "queue/depth" and value == 2_000 and not self.triggered:
                self.triggered = True
                assert self.second is not None
                self.second.on_queue_depth("q", 7)

        def inc_value(self, key: str, **kwargs: object) -> None:
            del key, kwargs
            raise AssertionError("unused")

    stats = _CrossMonitorDepthStats()
    first = ScrapyStatsMonitor(stats, backpressure_threshold=1_000)
    second = ScrapyStatsMonitor(stats, backpressure_threshold=1_000)
    stats.second = second
    assert first._lock is second._lock
    first.on_queue_depth("q", 2_000)
    assert stats.calls == [
        ("queue/depth", 2_000),
        ("queue/backpressure", 2_000),
        ("queue/depth", 7),
        ("queue/backpressure", 0),
    ]


@pytest.mark.parametrize(
    ("left", "right"),
    [
        (30, 30.0),
        (1, 1.0),
        (1_234_567, 1_234_567.0),
        (2**53, float(2**53)),
        (10**16, 1e16),
    ],
)
def test_pop_rate_window_tag_matches_equal_int_and_float_windows(
    left: int, right: float
) -> None:
    assert _pop_rate_window_tag(left) == _pop_rate_window_tag(right)


def test_pop_rate_window_tag_separates_distinct_large_values() -> None:
    assert _pop_rate_window_tag(2**53 + 1) != _pop_rate_window_tag(2**53)
    assert _pop_rate_window_tag(10**16 + 1) != _pop_rate_window_tag(10**16)
    stats = _RecordingStats()
    monitor = ScrapyStatsMonitor(stats)
    monitor.on_pop_rate(10**16, 1.0)
    monitor.on_pop_rate(1e16, 2.0)
    assert [key for _kind, key, _value in stats.calls] == [
        "queue/pop_rate_1e+16s",
        "queue/pop_rate_1e+16s",
    ]
    assert stats.calls[-1] == ("set", "queue/pop_rate_1e+16s", 2.0)


@settings(max_examples=100, deadline=None)
@given(
    a=st.one_of(
        st.integers(min_value=1, max_value=10**9),
        st.floats(
            min_value=1e-9,
            max_value=1e9,
            allow_nan=False,
            allow_infinity=False,
        ),
    ),
    b=st.one_of(
        st.integers(min_value=1, max_value=10**9),
        st.floats(
            min_value=1e-9,
            max_value=1e9,
            allow_nan=False,
            allow_infinity=False,
        ),
    ),
)
def test_mixed_numeric_window_tags_are_equal_for_equal_values(
    a: int | float, b: int | float
) -> None:
    tag_a = _pop_rate_window_tag(a)
    tag_b = _pop_rate_window_tag(b)
    assert tag_a.isascii()
    assert not any(ch.isspace() for ch in tag_a)
    if a == b:
        assert tag_a == tag_b
    else:
        assert tag_a != tag_b
    if isinstance(a, int) and a <= 10**9:
        assert tag_a == _pop_rate_window_tag(float(a))


class _Poison:
    def __repr__(self) -> str:
        raise AssertionError("NullMonitor must not inspect arguments")

    __str__ = __repr__

    def __bool__(self) -> bool:
        raise AssertionError("NullMonitor must not test arguments")


def test_null_monitor_semantics_and_zero_argument_intrusion() -> None:
    null = NullMonitor()
    assert type(null) is NullMonitor
    assert isinstance(null, Monitor)
    assert not isinstance(Monitor(), NullMonitor)
    assert vars(null) == {}
    poison = _Poison()
    assert null.on_push("q", 1.0) is None
    assert null.on_pop("q") is None
    assert null.on_dedup_hit(poison) is None  # type: ignore[arg-type]
    assert null.on_dedup_miss(poison) is None  # type: ignore[arg-type]
    assert null.on_queue_depth(poison, poison) is None  # type: ignore[arg-type]
    assert null.on_store(poison) is None  # type: ignore[arg-type]
    assert null.on_filter_full() is None
    assert null.on_pop_rate(poison, poison) is None  # type: ignore[arg-type]
    assert null.on_last_pop_epoch(poison) is None  # type: ignore[arg-type]
    assert null.on_filter_saturation(poison, poison) is None  # type: ignore[arg-type]
    assert null.on_error(poison, poison) is None  # type: ignore[arg-type]
    assert null.on_breaker_state(poison, poison) is None  # type: ignore[arg-type]
    assert null.on_connect(poison) is None  # type: ignore[arg-type]
    assert null.on_disconnect(poison, poison) is None  # type: ignore[arg-type]
    assert null.on_disconnect_result(poison, poison) is None  # type: ignore[arg-type]
    assert null.on_retry(poison, poison) is None  # type: ignore[arg-type]
    assert null.on_buffer_depth(poison) is None  # type: ignore[arg-type]
    assert null.on_delay_depth(poison) is None  # type: ignore[arg-type]


def test_monitor_defaults_unchanged() -> None:
    stats = _RecordingStats()
    monitor = ScrapyStatsMonitor(stats)
    assert monitor.backpressure_threshold == stats_module.DEFAULT_BACKPRESSURE_THRESHOLD
    assert monitor.pop_rate_window_s == DEFAULT_POP_RATE_WINDOW_S
    monitor.on_pop_rate(DEFAULT_POP_RATE_WINDOW_S, 0.0)
    assert stats.calls == [("set", "queue/pop_rate_1m", 0.0)]
