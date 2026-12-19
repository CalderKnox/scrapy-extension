"""Regression tests for round-7 fuzz findings fixed at integration."""

from __future__ import annotations

import base64
import json
import math
from typing import Any
from unittest.mock import MagicMock

import pytest

from scrapy_extension.backends._json_codec import JSONSerializer
from scrapy_extension.monitor.stats import ScrapyStatsMonitor
from scrapy_extension.queue.strategies.base import QueueStrategyRestoreError
from scrapy_extension.queue.strategies.delay import DelayQueueStrategy
from scrapy_extension.queue.strategies.time_wheel import TimeWheelQueueStrategy

_MARKER = "round7-fuzz-secret-marker"


class _RecordingStats:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str, object]] = []

    def inc_value(self, key: str, **kwargs: object) -> None:
        self.calls.append(("inc", key, kwargs))

    def set_value(self, key: str, value: object, **kwargs: object) -> None:
        self.calls.append(("set", key, value))


def _manager() -> MagicMock:
    manager = MagicMock(name="ConnectionManager")
    manager.get_queue_backend.return_value = MagicMock(name="QueueBackend")
    return manager


def _item() -> str:
    return base64.b64encode(b"held-item").decode("ascii")


@pytest.mark.parametrize(
    "bad_value",
    [True, False, "100.0", [1.0], None, math.nan, math.inf],
    ids=["true", "false", "text", "list", "none", "nan", "inf"],
)
def test_delay_restore_rejects_coerced_snapshot_wall_time(bad_value: object) -> None:
    strategy = DelayQueueStrategy(
        _manager(), clock=lambda: 100.0, wall_clock=lambda: 1_000.0
    )
    strategy.push("q", b"x", delay=5.0)
    state = json.loads(strategy.snapshot() or b"{}")
    state["snapshot_wall_time"] = bad_value
    with pytest.raises(QueueStrategyRestoreError):
        strategy.restore(json.dumps(state).encode())


@pytest.mark.parametrize(
    ("field", "bad_value"),
    [
        ("ready_at", True),
        ("ready_at", "125.0"),
        ("priority", True),
        ("priority", "2.0"),
    ],
)
def test_delay_v1_restore_rejects_coerced_entry_numbers(
    field: str, bad_value: object
) -> None:
    strategy = DelayQueueStrategy(
        _manager(), clock=lambda: 100.0, wall_clock=lambda: 1_000.0
    )
    entry: dict[str, object] = {
        "ready_at": 125.0,
        "item_b64": _item(),
        "priority": 1.0,
    }
    entry[field] = bad_value
    state = {"version": 1, "strategy": "delay", "items": [entry]}
    with pytest.raises(QueueStrategyRestoreError):
        strategy.restore(json.dumps(state).encode())


@pytest.mark.parametrize(
    ("field", "bad_value"),
    [
        ("priority", True),
        ("priority", "2.0"),
        ("ready_at", True),
        ("ready_at", "125.0"),
    ],
)
def test_time_wheel_v1_restore_rejects_coerced_entry_numbers(
    field: str, bad_value: object
) -> None:
    strategy = TimeWheelQueueStrategy(
        _manager(), clock=lambda: 100.0, wall_clock=lambda: 1_000.0
    )
    entry: dict[str, object] = {
        "ready_at": 125.0,
        "item_b64": _item(),
        "priority": 1.0,
    }
    entry[field] = bad_value
    state = {
        "version": 1,
        "strategy": "time_wheel",
        "slots_flat": [entry],
        "overflow": [],
    }
    with pytest.raises(QueueStrategyRestoreError):
        strategy.restore(json.dumps(state).encode())


@pytest.mark.parametrize(
    "bad_value",
    [True, "1000.0", [1000.0], None, math.nan, math.inf],
    ids=["true", "text", "list", "none", "nan", "inf"],
)
def test_time_wheel_v2_restore_rejects_coerced_snapshot_wall_time(
    bad_value: object,
) -> None:
    strategy = TimeWheelQueueStrategy(
        _manager(), clock=lambda: 100.0, wall_clock=lambda: 1_000.0
    )
    strategy.push("q", b"x", delay=5.0)
    state = json.loads(strategy.snapshot() or b"{}")
    state["snapshot_wall_time"] = bad_value
    with pytest.raises(QueueStrategyRestoreError):
        strategy.restore(json.dumps(state).encode())


@pytest.mark.parametrize(
    ("field", "bad_value"),
    [("priority", True), ("priority", "2.0")],
)
def test_time_wheel_v2_restore_rejects_coerced_priority(
    field: str, bad_value: object
) -> None:
    strategy = TimeWheelQueueStrategy(
        _manager(), clock=lambda: 100.0, wall_clock=lambda: 1_000.0
    )
    strategy.push("q", b"x", delay=5.0)
    state = json.loads(strategy.snapshot() or b"{}")
    state["slots_flat"][0][field] = bad_value
    with pytest.raises(QueueStrategyRestoreError):
        strategy.restore(json.dumps(state).encode())


def test_json_codec_deep_serialize_raises_typed_value_error() -> None:
    obj: Any = 0
    for _ in range(2_000):
        obj = [obj]
    with pytest.raises(ValueError, match="nesting is too deep"):
        JSONSerializer().serialize(obj)


def test_json_codec_deep_deserialize_raises_typed_value_error() -> None:
    payload = b"[" * 2_000 + b"0" + b"]" * 2_000
    with pytest.raises(ValueError, match="nesting is too deep"):
        JSONSerializer().deserialize(payload)


def test_monitor_gauge_hooks_ignore_non_numeric_or_bool_values() -> None:
    stats = _RecordingStats()
    monitor = ScrapyStatsMonitor(stats)
    hostile_values: list[object] = [
        _MARKER,
        True,
        False,
        math.nan,
        math.inf,
        None,
        [_MARKER],
    ]
    for value in hostile_values:
        monitor.on_queue_depth(_MARKER, value)  # type: ignore[arg-type]
        monitor.on_buffer_depth(value)  # type: ignore[arg-type]
        monitor.on_delay_depth(value)  # type: ignore[arg-type]
        monitor.on_last_pop_epoch(value)  # type: ignore[arg-type]
        monitor.on_filter_saturation(value, 10)  # type: ignore[arg-type]
        if value is not None:
            monitor.on_filter_saturation(1, value)  # type: ignore[arg-type]
        monitor.on_pop_rate(value, 1.0)  # type: ignore[arg-type]
        monitor.on_pop_rate(60.0, value)  # type: ignore[arg-type]
    for value in (-1, 1.5):
        monitor.on_queue_depth(_MARKER, value)  # type: ignore[arg-type]
        monitor.on_buffer_depth(value)  # type: ignore[arg-type]
        monitor.on_delay_depth(value)  # type: ignore[arg-type]
        monitor.on_filter_saturation(value, 10)  # type: ignore[arg-type]
        monitor.on_filter_saturation(1, value)  # type: ignore[arg-type]
    for window in (-1.0, 0.0, 0):
        monitor.on_pop_rate(window, 1.0)
    assert stats.calls == []


def test_monitor_gauge_hooks_still_record_valid_values() -> None:
    stats = _RecordingStats()
    monitor = ScrapyStatsMonitor(stats)
    monitor.on_queue_depth("q", 3)
    monitor.on_buffer_depth(4)
    monitor.on_delay_depth(5)
    monitor.on_last_pop_epoch(1_700_000_000.5)
    monitor.on_filter_saturation(50, 100)
    monitor.on_pop_rate(60.0, 2.0)
    assert (
        "set",
        "queue/depth",
        3,
    ) in stats.calls
    assert ("set", "pipeline/buffer_depth", 4) in stats.calls
    assert ("set", "queue/delay_depth", 5) in stats.calls
    assert ("set", "queue/last_pop_epoch", 1_700_000_000.5) in stats.calls
    assert ("set", "dupefilter/filter_saturation", 0.5) in stats.calls
    assert ("set", "queue/pop_rate_1m", 2.0) in stats.calls
