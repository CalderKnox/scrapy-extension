"""Focused regressions for queue-strategy refinement fixes."""

from __future__ import annotations

import json
import logging
from collections import deque
from unittest.mock import MagicMock

import pytest

import scrapy_extension.queue.strategies.delay as delay_module
from scrapy_extension.queue.strategies.delay import DelayQueueStrategy
from scrapy_extension.queue.strategies.time_wheel import TimeWheelQueueStrategy
from scrapy_extension.queue.strategies.work_stealing import (
    WorkStealingQueueStrategy,
)


def _time_wheel(*, wheel_size: int = 60, clock_value: float = 0.0):
    manager = MagicMock(name="ConnectionManager")
    backend = MagicMock(name="QueueBackend")
    backend.pop.return_value = None
    manager.get_queue_backend.return_value = backend
    clock = [clock_value]
    strategy = TimeWheelQueueStrategy(
        manager,
        wheel_size=wheel_size,
        ticks_per_second=1.0,
        clock=lambda: clock[0],
    )
    return strategy, backend, clock


def test_bulk_wheel_drain_recomputes_each_touched_slot_once(monkeypatch):
    """Draining k due entries from one slot must not rescan the slot k times."""
    strategy, backend, clock = _time_wheel(wheel_size=4)
    count = 500
    for index in range(count):
        strategy.push("q", index.to_bytes(4, "big"), delay=1.0)
    clock[0] = 1.0
    strategy.push("q", b"future-same-slot", delay=4.0)

    recomputed_slots: list[int] = []
    original = strategy._recompute_slot_min_deadline

    def record(slot: int) -> None:
        recomputed_slots.append(slot)
        original(slot)

    monkeypatch.setattr(strategy, "_recompute_slot_min_deadline", record)

    assert strategy.pop("q") is None

    assert backend.push.call_count == count
    assert recomputed_slots == [1]
    assert strategy._slot_min_deadlines[1] == 5.0
    assert list(strategy._wheel[1]) == [(5.0, b"future-same-slot", 0.0)]


def test_bulk_wheel_drain_failure_still_refreshes_touched_slot(monkeypatch):
    """A partial batch failure publishes the slot minimum of the surviving tail."""
    strategy, backend, clock = _time_wheel(wheel_size=4)
    for index in range(3):
        strategy.push("q", index.to_bytes(4, "big"), delay=1.0)
    clock[0] = 1.0

    original = strategy._recompute_slot_min_deadline
    recomputed_slots: list[int] = []

    def record(slot: int) -> None:
        recomputed_slots.append(slot)
        original(slot)

    monkeypatch.setattr(strategy, "_recompute_slot_min_deadline", record)
    backend.push.side_effect = [None, RuntimeError("publish failed")]

    with pytest.raises(RuntimeError, match="publish failed"):
        strategy.pop("q")

    assert recomputed_slots == [1]
    assert len(strategy._wheel[1]) == 2
    assert strategy._slot_min_deadlines[1] == 1.0
    assert strategy._next_release_at() == 1.0


def test_wheel_drain_scans_slot_entries_linearly():
    """Slot discovery must not subscript the deque once per position."""
    reads: list[int] = []

    class CountingDeque(deque):
        def __getitem__(self, index):
            reads.append(index)
            return super().__getitem__(index)

    strategy, backend, clock = _time_wheel(wheel_size=4)
    for index in range(50):
        strategy.push("q", index.to_bytes(4, "big"), delay=1.0)
    strategy._wheel[1] = CountingDeque(strategy._wheel[1])
    clock[0] = 1.0

    assert strategy.pop("q") is None

    assert backend.push.call_count == 50
    assert reads == [0]
    assert list(strategy._wheel[1]) == []


def _work_stealing(*, peer_ids=("w2", "w3")):
    manager = MagicMock(name="ConnectionManager")
    backend = MagicMock(name="QueueBackend")
    backend.pop.return_value = None
    backend.pop_with_ack.return_value = (None, None)
    manager.get_queue_backend.return_value = backend
    manager.backend_type = "redis"
    strategy = WorkStealingQueueStrategy(
        manager,
        worker_id="w1",
        peer_ids=peer_ids,
        steal_timeout=0.0,
    )
    return strategy, backend


def test_pop_rescan_rotates_from_steal_cursor_and_advances_it():
    """The post-blocking rescan must honor and advance the round-robin cursor."""
    strategy, backend = _work_stealing()
    backend.pop.side_effect = [None, b"from-w2"]
    assert strategy.pop("q") == b"from-w2"
    assert strategy._steal_idx == 1

    peer_w3 = strategy._worker_queue("q", "w3")
    w3_calls = 0

    def pop(queue_name: str, timeout: float):
        nonlocal w3_calls
        del timeout
        if queue_name == peer_w3:
            w3_calls += 1
            if w3_calls == 2:  # steal phase empty; rescan finds it
                return b"from-w3-rescan"
        return None

    backend.pop.side_effect = pop

    assert strategy.pop("q", timeout=1.0) == b"from-w3-rescan"
    assert w3_calls == 2
    assert strategy._steal_idx == 0


def test_pop_with_ack_rescan_rotates_from_steal_cursor_and_advances_it():
    strategy, backend = _work_stealing()
    backend.pop_with_ack.side_effect = [(None, None), (b"from-w2", "T2")]
    assert strategy.pop_with_ack("q") == (b"from-w2", "T2")
    assert strategy._steal_idx == 1

    peer_w3 = strategy._worker_queue("q", "w3")
    w3_calls = 0

    def pop_with_ack(queue_name: str, timeout: float):
        nonlocal w3_calls
        del timeout
        if queue_name == peer_w3:
            w3_calls += 1
            if w3_calls == 2:  # steal phase empty; rescan finds token delivery
                return (b"from-w3-rescan", "token-w3")
        return (None, None)

    backend.pop_with_ack.side_effect = pop_with_ack

    assert strategy.pop_with_ack("q", timeout=1.0) == (
        b"from-w3-rescan",
        "token-w3",
    )
    assert w3_calls == 2
    assert strategy._steal_idx == 0


def _delay_with_monitor(*, clock_value: float = 100.0):
    manager = MagicMock(name="ConnectionManager")
    monitor = MagicMock(name="Monitor")
    strategy = DelayQueueStrategy(
        manager,
        default_delay=10.0,
        clock=lambda: clock_value,
        wall_clock=lambda: 1_000.0,
        monitor=monitor,
    )
    return strategy, monitor


def test_delay_restore_publishes_recovered_depth_gauge():
    source, _source_monitor = _delay_with_monitor()
    source.push("q", b"a")
    source.push("q", b"b")
    state = source.snapshot()
    assert state is not None

    destination, monitor = _delay_with_monitor()
    destination.restore(state)

    monitor.on_delay_depth.assert_called_once_with(2)
    assert len(destination._holding) == 2


def test_delay_restore_empty_state_clears_depth_gauge():
    strategy, monitor = _delay_with_monitor()
    strategy.push("q", b"held")
    monitor.reset_mock()

    empty_state = json.dumps({"version": 1, "strategy": "delay", "items": []}).encode()
    strategy.restore(empty_state)

    monitor.on_delay_depth.assert_called_once_with(0)
    assert strategy._holding == []


def test_delay_close_clears_depth_gauge_once():
    strategy, monitor = _delay_with_monitor()
    strategy.push("q", b"held")
    monitor.reset_mock()

    strategy.close()
    strategy.close()

    monitor.on_delay_depth.assert_called_once_with(0)
    assert strategy._holding == []


def test_delay_restore_monitor_failure_isolated_from_recovery(monkeypatch):
    source, _source_monitor = _delay_with_monitor()
    source.push("q", b"recovered")
    state = source.snapshot()
    assert state is not None

    destination, monitor = _delay_with_monitor()
    monitor.on_delay_depth.side_effect = RuntimeError("monitor failed")
    monkeypatch.setattr(
        delay_module.logger,
        "debug",
        MagicMock(side_effect=SystemExit("logger failed")),
    )

    destination.restore(state)

    assert [entry[2] for entry in destination._holding] == [b"recovered"]


def test_delay_close_monitor_failure_isolated_from_cleanup(monkeypatch):
    strategy, monitor = _delay_with_monitor()
    strategy.push("q", b"held")
    monitor.on_delay_depth.side_effect = RuntimeError("monitor failed")
    monkeypatch.setattr(
        delay_module.logger,
        "debug",
        MagicMock(side_effect=SystemExit("logger failed")),
    )

    strategy.close()

    assert strategy._holding == []


def test_delay_monitor_fallback_preserves_context_isolation(caplog):
    """The fallback debug log still runs outside an active exception handler."""
    strategy, monitor = _delay_with_monitor()
    monitor.on_delay_depth.side_effect = RuntimeError("monitor marker")

    with caplog.at_level(logging.DEBUG, logger=delay_module.__name__):
        strategy.push("q", b"held")

    debug_records = [r for r in caplog.records if "on_delay_depth" in r.message]
    assert len(debug_records) == 1
    assert debug_records[0].exc_info is None
    assert "monitor marker" not in caplog.text
