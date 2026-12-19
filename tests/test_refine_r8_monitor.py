"""Round-8 monitor hardening: contract parity, validation, and concurrency."""

from __future__ import annotations

import inspect
import math
import threading
import time
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from scrapy_extension.monitor import (
    DEFAULT_BACKPRESSURE_THRESHOLD,
    DEFAULT_POP_RATE_WINDOW_S,
    Monitor,
    NullMonitor,
    ScrapyStatsMonitor,
)
from scrapy_extension.monitor.stats import _pop_rate_window_tag

_MARKER = "r8-monitor-secret-marker"


class _RecordingStats:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str, object]] = []

    def inc_value(self, key: str, **kwargs: object) -> None:
        del kwargs
        self.calls.append(("inc", key, None))

    def set_value(self, key: str, value: object, **kwargs: object) -> None:
        del kwargs
        self.calls.append(("set", key, value))


class _HostileRepr:
    def __init__(self, marker: str = _MARKER) -> None:
        self.marker = marker
        self.repr_calls = 0

    def __repr__(self) -> str:
        self.repr_calls += 1
        return f"password={self.marker}"


class _HostileBool:
    def __init__(self, result: bool = True) -> None:
        self.result = result
        self.bool_calls = 0

    def __bool__(self) -> bool:
        self.bool_calls += 1
        return self.result

    def __repr__(self) -> str:
        raise AssertionError("hostile repr must not be invoked")


class _HostileCompare:
    def __init__(self) -> None:
        self.calls = 0

    def __lt__(self, other: object) -> bool:
        del other
        self.calls += 1
        raise AssertionError("hostile comparison must not be invoked")

    def __gt__(self, other: object) -> bool:
        del other
        self.calls += 1
        raise AssertionError("hostile comparison must not be invoked")


_VALID_HOOK_CALLS: dict[str, tuple[tuple[Any, ...], dict[str, Any]]] = {
    "on_push": (("q", 1.0), {}),
    "on_pop": (("q",), {}),
    "on_dedup_hit": (("fp",), {}),
    "on_dedup_miss": (("fp",), {}),
    "on_queue_depth": (("q", 1), {}),
    "on_store": (("k",), {}),
    "on_filter_full": ((), {}),
    "on_pop_rate": ((DEFAULT_POP_RATE_WINDOW_S, 1.0), {}),
    "on_last_pop_epoch": ((1_700_000_000.0,), {}),
    "on_filter_saturation": ((1, 2), {}),
    "on_error": (("push", RuntimeError("x")), {}),
    "on_breaker_state": (("redis-backend", "open"), {}),
    "on_connect": (("redis",), {}),
    "on_disconnect": (("redis", None), {}),
    "on_disconnect_result": (("redis", True), {}),
    "on_retry": (("redis", 1), {}),
    "on_buffer_depth": ((1,), {}),
    "on_delay_depth": ((1,), {}),
}


def test_monitor_hook_surface_is_consistent_across_implementations() -> None:
    base_hooks = {name for name in vars(Monitor) if name.startswith("on_")}
    stats_hooks = {name for name in vars(ScrapyStatsMonitor) if name.startswith("on_")}
    assert base_hooks == stats_hooks == set(_VALID_HOOK_CALLS)
    for name in base_hooks:
        assert inspect.signature(getattr(Monitor, name)) == inspect.signature(
            getattr(ScrapyStatsMonitor, name)
        )
        assert inspect.signature(getattr(NullMonitor, name)) == inspect.signature(
            getattr(ScrapyStatsMonitor, name)
        )


@pytest.mark.parametrize("monitor_factory", [Monitor, NullMonitor])
def test_noop_monitors_accept_every_hook(monitor_factory: type[Monitor]) -> None:
    monitor = monitor_factory()
    for name, (args, kwargs) in _VALID_HOOK_CALLS.items():
        assert getattr(monitor, name)(*args, **kwargs) is None


def test_monitor_package_exports_backpressure_default() -> None:
    from scrapy_extension import monitor as monitor_package

    assert "DEFAULT_BACKPRESSURE_THRESHOLD" in monitor_package.__all__
    assert monitor_package.DEFAULT_BACKPRESSURE_THRESHOLD == (
        DEFAULT_BACKPRESSURE_THRESHOLD
    )


class TestConstructorValidation:
    @pytest.mark.parametrize(
        "value",
        [True, False, -1, 1.0, 1.5, "10", None, [], object()],
    )
    def test_rejects_invalid_backpressure_threshold(self, value: object) -> None:
        with pytest.raises(ValueError):
            ScrapyStatsMonitor(_RecordingStats(), backpressure_threshold=value)  # type: ignore[arg-type]

    def test_rejects_hostile_threshold_without_repr(self) -> None:
        hostile = _HostileRepr()
        with pytest.raises(ValueError) as exc_info:
            ScrapyStatsMonitor(
                _RecordingStats(),
                backpressure_threshold=hostile,  # type: ignore[arg-type]
            )
        assert hostile.repr_calls == 0
        assert _MARKER not in str(exc_info.value)

    @pytest.mark.parametrize(
        "value",
        [
            True,
            False,
            0,
            0.0,
            -1,
            -0.5,
            math.nan,
            math.inf,
            -math.inf,
            "60",
            None,
            [],
            object(),
            10**400,
        ],
    )
    def test_rejects_invalid_pop_rate_window(self, value: object) -> None:
        with pytest.raises(ValueError):
            ScrapyStatsMonitor(_RecordingStats(), pop_rate_window_s=value)  # type: ignore[arg-type]

    def test_rejects_hostile_window_without_repr(self) -> None:
        hostile = _HostileRepr()
        with pytest.raises(ValueError) as exc_info:
            ScrapyStatsMonitor(
                _RecordingStats(),
                pop_rate_window_s=hostile,  # type: ignore[arg-type]
            )
        assert hostile.repr_calls == 0
        assert _MARKER not in str(exc_info.value)

    def test_accepts_boundary_and_integral_values(self) -> None:
        zero = ScrapyStatsMonitor(_RecordingStats(), backpressure_threshold=0)
        assert zero.backpressure_threshold == 0
        window = ScrapyStatsMonitor(_RecordingStats(), pop_rate_window_s=60)
        assert window.pop_rate_window_s == 60


class TestPopRateTag:
    @pytest.mark.parametrize(
        ("window", "expected"),
        [
            (DEFAULT_POP_RATE_WINDOW_S, "queue/pop_rate_1m"),
            (60, "queue/pop_rate_1m"),
            (30.0, "queue/pop_rate_30s"),
            (30, "queue/pop_rate_30s"),
            (45.5, "queue/pop_rate_45.5s"),
            (0.1, "queue/pop_rate_0.1s"),
            (60.0000001, "queue/pop_rate_60.0000001s"),
            (59.9999999, "queue/pop_rate_59.9999999s"),
        ],
    )
    def test_tag_is_precise(self, window: int | float, expected: str) -> None:
        stats = _RecordingStats()
        monitor = ScrapyStatsMonitor(stats)
        monitor.on_pop_rate(window, 2.5)
        assert stats.calls == [("set", expected, 2.5)]

    def test_near_default_windows_do_not_collide_with_each_other(self) -> None:
        stats = _RecordingStats()
        monitor = ScrapyStatsMonitor(stats)
        monitor.on_pop_rate(60.0000001, 1.0)
        monitor.on_pop_rate(60.0000002, 2.0)
        monitor.on_pop_rate(60.0, 3.0)
        keys = [key for _, key, _ in stats.calls]
        assert len(set(keys)) == 3
        assert "queue/pop_rate_1m" in keys
        assert "queue/pop_rate_60s" not in keys

    @pytest.mark.parametrize(
        "rate",
        [
            -0.1,
            -1,
            True,
            False,
            math.nan,
            math.inf,
            -math.inf,
            "1.0",
            None,
            [],
            object(),
        ],
    )
    def test_invalid_rate_is_ignored_without_touching_gauge(self, rate: object) -> None:
        stats = _RecordingStats()
        monitor = ScrapyStatsMonitor(stats)
        monitor.on_pop_rate(60.0, 1.5)
        stats.calls.clear()
        monitor.on_pop_rate(60.0, rate)  # type: ignore[arg-type]
        assert stats.calls == []

    @pytest.mark.parametrize(
        "window", [-1.0, 0.0, 0, True, math.nan, math.inf, 10**400, "60", None]
    )
    def test_invalid_window_is_ignored(self, window: object) -> None:
        stats = _RecordingStats()
        monitor = ScrapyStatsMonitor(stats)
        monitor.on_pop_rate(window, 1.5)  # type: ignore[arg-type]
        assert stats.calls == []


@settings(max_examples=100, deadline=None)
@given(
    a=st.floats(
        min_value=1e-9,
        max_value=1e6,
        allow_nan=False,
        allow_infinity=False,
    ),
    b=st.floats(
        min_value=1e-9,
        max_value=1e6,
        allow_nan=False,
        allow_infinity=False,
    ),
)
def test_window_tag_is_injective_for_distinct_finite_floats(a: float, b: float) -> None:
    tag_a = _pop_rate_window_tag(a)
    tag_b = _pop_rate_window_tag(b)
    assert tag_a.isascii()
    assert not any(ch.isspace() for ch in tag_a)
    if a != b:
        assert tag_a != tag_b


class TestFilterSaturationOverflow:
    def test_huge_used_and_small_capacity_clamps_to_one(self) -> None:
        stats = _RecordingStats()
        monitor = ScrapyStatsMonitor(stats)
        monitor.on_filter_saturation(10**400, 1)
        assert stats.calls == [("set", "dupefilter/filter_saturation", 1.0)]

    def test_huge_used_below_capacity_still_computes_ratio(self) -> None:
        stats = _RecordingStats()
        monitor = ScrapyStatsMonitor(stats)
        monitor.on_filter_saturation(10**400, 10**401)
        assert len(stats.calls) == 1
        kind, key, value = stats.calls[0]
        assert (kind, key) == ("set", "dupefilter/filter_saturation")
        assert value == pytest.approx(0.1)

    def test_tiny_used_over_huge_capacity_underflows_cleanly(self) -> None:
        stats = _RecordingStats()
        monitor = ScrapyStatsMonitor(stats)
        monitor.on_filter_saturation(1, 10**400)
        assert stats.calls == [("set", "dupefilter/filter_saturation", 0.0)]


class TestDisconnectResultValidation:
    def test_non_bool_outcomes_are_ignored_without_truthiness_probe(self) -> None:
        stats = _RecordingStats()
        monitor = ScrapyStatsMonitor(stats)
        hostile_true = _HostileBool(True)
        hostile_false = _HostileBool(False)
        for invalid in (1, 0, "true", "false", None, [], hostile_true, hostile_false):
            monitor.on_disconnect_result("redis", invalid)  # type: ignore[arg-type]
        assert stats.calls == []
        assert hostile_true.bool_calls == 0
        assert hostile_false.bool_calls == 0

    def test_exact_booleans_are_recorded(self) -> None:
        stats = _RecordingStats()
        monitor = ScrapyStatsMonitor(stats)
        monitor.on_disconnect_result("redis", True)
        monitor.on_disconnect_result("redis", False)
        assert stats.calls == [
            ("inc", "backend/disconnect_success_count", None),
            ("inc", "backend/disconnect_failure_count", None),
        ]


class TestQueueDepthThresholdSafety:
    def test_hostile_mutated_threshold_does_not_run_comparison_protocol(self) -> None:
        stats = _RecordingStats()
        monitor = ScrapyStatsMonitor(stats, backpressure_threshold=10)
        hostile = _HostileCompare()
        monitor.backpressure_threshold = hostile  # type: ignore[assignment]
        monitor.on_queue_depth("q", 50)
        assert stats.calls == []
        assert hostile.calls == 0

    def test_zero_threshold_is_valid(self) -> None:
        stats = _RecordingStats()
        monitor = ScrapyStatsMonitor(stats, backpressure_threshold=0)
        monitor.on_queue_depth("q", 0)
        monitor.on_queue_depth("q", 1)
        assert stats.calls == [
            ("set", "queue/depth", 0),
            ("set", "queue/backpressure", 0),
            ("set", "queue/depth", 1),
            ("set", "queue/backpressure", 1),
        ]


class _NonAtomicStats:
    """Read-modify-write collector with a forced scheduling point."""

    def __init__(self, *, delay: float = 0.0002) -> None:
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


class _RecordingSlowStats:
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


class TestThreadSafety:
    def test_concurrent_pop_counters_are_not_lost(self) -> None:
        stats = _NonAtomicStats()
        monitor = ScrapyStatsMonitor(stats)
        thread_count = 4
        per_thread = 25
        barrier = threading.Barrier(thread_count)

        def worker() -> None:
            barrier.wait(timeout=5.0)
            for _ in range(per_thread):
                monitor.on_pop("q")

        threads = [
            threading.Thread(target=worker, daemon=True) for _ in range(thread_count)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10.0)
            assert not thread.is_alive()
        values = stats.snapshot()
        total = thread_count * per_thread
        assert values["queue/pop_attempt_count"] == total
        assert values["queue/pop_count"] == total

    def test_depth_and_backpressure_pair_is_not_interleaved(self) -> None:
        stats = _RecordingSlowStats()
        monitor = ScrapyStatsMonitor(stats, backpressure_threshold=1_000)
        barrier = threading.Barrier(2)

        def worker(depth: int) -> None:
            barrier.wait(timeout=5.0)
            for _ in range(10):
                monitor.on_queue_depth("q", depth)

        threads = [
            threading.Thread(target=worker, args=(2_000,), daemon=True),
            threading.Thread(target=worker, args=(1,), daemon=True),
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
            expected = depth if depth > 1_000 else 0
            assert backpressure == expected


class _ReentrantStats:
    def __init__(self) -> None:
        self.calls: list[str] = []
        self.monitor: ScrapyStatsMonitor | None = None
        self._entered = False

    def inc_value(self, key: str, **kwargs: object) -> None:
        del kwargs
        self.calls.append(key)
        if key == "queue/push_count" and not self._entered:
            self._entered = True
            assert self.monitor is not None
            self.monitor.on_dedup_hit("fp")

    def set_value(self, key: str, value: object, **kwargs: object) -> None:
        del key, value, kwargs
        raise AssertionError("unused")


def test_same_thread_collector_reentry_does_not_deadlock() -> None:
    stats = _ReentrantStats()
    monitor = ScrapyStatsMonitor(stats)
    stats.monitor = monitor
    finished = threading.Event()

    def run() -> None:
        monitor.on_push("q", 1.0)
        finished.set()

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    assert finished.wait(timeout=5.0)
    thread.join(timeout=5.0)
    assert not thread.is_alive()
    assert stats.calls == ["queue/push_count", "dupefilter/hit_count"]
