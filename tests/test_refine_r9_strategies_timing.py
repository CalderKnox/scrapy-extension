"""Round-9 refinement regressions for strategy timing, snapshots, and restores.

Covers:
- Time-wheel release lookup uses a maintained heap instead of scanning all
  wheel slots on every pop, including stale-entry cleanup and container swaps.
- Delay/time-wheel/ring-buffer snapshots release their state lock before
  base64/JSON encoding while preserving atomic snapshot contents.
- Restore validation rejects inconsistent time-wheel deadlines and malformed
  metadata/counters atomically.
- BaseException publication interruptions roll back restore and exact-slot
  wheel rebuild state, and touched slot minima still refresh after rebuild
  failures.
- Time-wheel queue_len does not hold the holding-state lock across backend I/O.
"""

from __future__ import annotations

import base64
import json
import math
import sys
from typing import Any
from unittest.mock import MagicMock

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

import scrapy_extension.queue.strategies.delay as delay_module
import scrapy_extension.queue.strategies.ring_buffer as ring_buffer_module
import scrapy_extension.queue.strategies.time_wheel as time_wheel_module
from scrapy_extension.exceptions import QueueError
from scrapy_extension.queue.strategies.delay import DelayQueueStrategy
from scrapy_extension.queue.strategies.ring_buffer import RingBufferQueueStrategy
from scrapy_extension.queue.strategies.time_wheel import (
    MAX_WHEEL_SIZE,
    TimeWheelQueueStrategy,
)


def _manager() -> tuple[MagicMock, MagicMock]:
    manager = MagicMock(name="ConnectionManager")
    backend = MagicMock(name="QueueBackend")
    backend.pop.return_value = None
    backend.queue_len.return_value = 0
    manager.get_queue_backend.return_value = backend
    return manager, backend


def _time_wheel(
    *,
    wheel_size: int = 8,
    clock_value: float = 0.0,
    ticks_per_second: float = 1.0,
) -> tuple[TimeWheelQueueStrategy, MagicMock, list[float]]:
    manager, backend = _manager()
    clock = [clock_value]
    strategy = TimeWheelQueueStrategy(
        manager,
        wheel_size=wheel_size,
        ticks_per_second=ticks_per_second,
        clock=lambda: clock[0],
        wall_clock=lambda: 1_000.0,
    )
    return strategy, backend, clock


class _LockDepthProbe:
    """Lock proxy recording whether a state lock is held."""

    def __init__(self, lock: Any) -> None:
        self._lock = lock
        self.depth = 0

    def __enter__(self) -> _LockDepthProbe:
        self._lock.acquire()
        self.depth += 1
        return self

    def __exit__(self, *exc_info: object) -> bool:
        self.depth -= 1
        self._lock.release()
        return False


# --------------------------------------------------------------------------- release lookup


def test_time_wheel_next_release_does_not_scan_slots_or_stale_entries() -> None:
    """Release lookup stays heap-based and drops drained slot minima."""
    strategy, _backend, clock = _time_wheel(wheel_size=4, clock_value=0.0)
    strategy.push("q", b"due", delay=1.0)  # wheel, ready_at=1
    strategy.push("q", b"long", delay=9.0)  # overflow, ready_at=9
    assert strategy._next_release_at() == 1.0

    clock[0] = 1.0
    assert strategy.pop("q") is None  # drains b"due" into the live backend
    assert strategy._slot_min_deadlines[1 % 4] is None
    assert strategy._next_release_at() == 9.0

    clock[0] = 9.0
    assert strategy.pop("q") is None
    assert strategy._next_release_at() is None


def test_time_wheel_next_release_uses_heap_with_replaced_minima_container() -> None:
    """A replaced slot-minima container is validated by index, never iterated."""
    strategy, _backend, clock = _time_wheel(wheel_size=16, clock_value=0.0)
    strategy.push("q", b"held", delay=3.0)

    class CountingMinima(list[float | None]):
        iter_calls = 0
        index_calls = 0

        def __iter__(self) -> Any:
            CountingMinima.iter_calls += 1
            return super().__iter__()

        def __getitem__(self, index: Any) -> float | None:
            CountingMinima.index_calls += 1
            return super().__getitem__(index)

    minima = CountingMinima(strategy._slot_min_deadlines)
    strategy._slot_min_deadlines = minima
    CountingMinima.iter_calls = 0
    CountingMinima.index_calls = 0

    assert strategy._next_release_at() == 3.0
    assert CountingMinima.iter_calls == 0
    assert CountingMinima.index_calls <= 2

    CountingMinima.index_calls = 0
    assert strategy._next_release_at() == 3.0
    assert CountingMinima.iter_calls == 0
    assert CountingMinima.index_calls <= 2
    clock[0] = 3.0
    strategy.pop("q")
    assert strategy._next_release_at() is None


def test_time_wheel_next_release_matches_brute_force_property() -> None:
    """Heap-backed release lookup matches a brute-force model across operations."""

    @settings(
        max_examples=40,
        derandomize=True,
        deadline=None,
        suppress_health_check=[HealthCheck.too_slow],
    )
    @given(
        operations=st.lists(
            st.one_of(
                st.tuples(
                    st.just("push"),
                    st.integers(min_value=0, max_value=8),
                    st.integers(min_value=0, max_value=12),
                ),
                st.tuples(
                    st.just("advance"),
                    st.integers(min_value=0, max_value=7),
                    st.just(0),
                ),
                st.tuples(st.just("pop"), st.just(0), st.just(0)),
                st.tuples(st.just("clear"), st.just(0), st.just(0)),
                st.tuples(st.just("restore"), st.just(0), st.just(0)),
            ),
            max_size=20,
        )
    )
    def run(operations: list[tuple[str, int, int]]) -> None:
        clock = [0.0]
        strategy = TimeWheelQueueStrategy(
            _manager()[0],
            wheel_size=5,
            ticks_per_second=1.0,
            clock=lambda: clock[0],
            wall_clock=lambda: 1_000.0,
        )
        for operation, amount, _extra in operations:
            if operation == "push":
                strategy.push("q", f"item-{amount}".encode(), delay=float(amount))
            elif operation == "advance":
                clock[0] += amount
            elif operation == "pop":
                strategy.pop("q")
            elif operation == "clear":
                strategy.clear("q")
            else:
                state = strategy.snapshot()
                restored = TimeWheelQueueStrategy(
                    _manager()[0],
                    wheel_size=5,
                    ticks_per_second=1.0,
                    clock=lambda: clock[0],
                    wall_clock=lambda: 1_000.0,
                )
                restored.restore(state)
                strategy = restored

            brute_force = [
                math.ceil(ready_at * strategy._ticks_per_second)
                / strategy._ticks_per_second
                for slot in strategy._wheel
                for ready_at, _item, _priority in slot
            ]
            if strategy._overflow:
                brute_force.append(strategy._overflow[0][0])
            expected = min(brute_force) if brute_force else None
            actual = strategy._next_release_at()
            if expected is None:
                assert actual is None
            else:
                assert actual == pytest.approx(expected)

    run()


# --------------------------------------------------------------------------- snapshot locking


@pytest.mark.parametrize("kind", ["delay", "time_wheel", "ring_buffer"])
def test_snapshots_encode_outside_state_lock(
    kind: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """base64/JSON encoding must not run while the state lock is held."""
    if kind == "delay":
        manager, _backend = _manager()
        strategy: Any = DelayQueueStrategy(
            manager, clock=lambda: 0.0, wall_clock=lambda: 1_000.0
        )
        strategy.push("q", b"delay-payload", delay=5.0)
        probe = _LockDepthProbe(strategy._state_lock)
        strategy._state_lock = probe
        module = delay_module
    elif kind == "time_wheel":
        strategy, _backend, _clock = _time_wheel(wheel_size=8)
        strategy.push("q", b"wheel-payload", delay=2.0)
        strategy.push("q", b"overflow-payload", delay=50.0)
        probe = _LockDepthProbe(strategy._state_lock)
        strategy._state_lock = probe
        module = time_wheel_module
    else:
        manager, _backend = _manager()
        strategy = RingBufferQueueStrategy(manager, capacity=4)
        strategy.push("q", b"ring-payload")
        probe = _LockDepthProbe(strategy._lock)
        strategy._lock = probe
        module = ring_buffer_module

    encode_depths: list[int] = []
    dump_depths: list[int] = []
    original_encode = base64.b64encode
    original_dumps = json.dumps

    def checking_encode(data: bytes) -> bytes:
        encode_depths.append(probe.depth)
        return original_encode(data)

    def checking_dumps(*args: Any, **kwargs: Any) -> Any:
        dump_depths.append(probe.depth)
        return original_dumps(*args, **kwargs)

    monkeypatch.setattr(module.base64, "b64encode", checking_encode)
    monkeypatch.setattr(module.json, "dumps", checking_dumps)

    blob = strategy.snapshot()

    assert blob is not None
    assert probe.depth == 0
    assert encode_depths
    assert all(depth == 0 for depth in encode_depths)
    assert dump_depths == [0]


def test_time_wheel_queue_len_releases_lock_before_backend_io() -> None:
    """queue_len must not hold the holding-state lock across backend I/O."""
    strategy, backend, _clock = _time_wheel(wheel_size=8)
    strategy.push("q", b"held", delay=2.0)
    probe = _LockDepthProbe(strategy._state_lock)
    strategy._state_lock = probe
    observed_depths: list[int] = []

    def backend_len(_queue_name: str) -> int:
        observed_depths.append(probe.depth)
        return 3

    backend.queue_len.side_effect = backend_len
    assert strategy.queue_len("q") == 4
    assert observed_depths == [0]
    assert probe.depth == 0


# --------------------------------------------------------------------------- restore validation


def _time_wheel_state(entries: list[dict[str, Any]], **extra: Any) -> bytes:
    data: dict[str, Any] = {
        "version": 2,
        "strategy": "time_wheel",
        "snapshot_wall_time": 1_000.0,
        "slots_flat": entries,
        "overflow": [],
    }
    data.update(extra)
    return json.dumps(data).encode("utf-8")


def test_time_wheel_restore_rejects_inconsistent_deadline_atomically() -> None:
    strategy, _backend, _clock = _time_wheel(clock_value=10.0)
    strategy.push("q", b"resident", delay=5.0)
    before = strategy.snapshot()
    state = _time_wheel_state(
        [
            {
                "remaining": 1.0,
                "deadline": 9.0,
                "item_b64": base64.b64encode(b"bad").decode("ascii"),
                "priority": 0.0,
                "sequence": 0,
            }
        ]
    )

    with pytest.raises(QueueError, match="snapshot restore failed"):
        strategy.restore(state)

    assert strategy.snapshot() == before
    assert [entry[1] for slot in strategy._wheel for entry in slot] == [b"resident"]


@pytest.mark.parametrize("wheel_size_metadata", [True, 0, MAX_WHEEL_SIZE + 1, "8"])
def test_time_wheel_restore_rejects_invalid_wheel_size_metadata(
    wheel_size_metadata: object,
) -> None:
    strategy, _backend, _clock = _time_wheel(clock_value=10.0)
    strategy.push("q", b"resident", delay=5.0)
    before = strategy.snapshot()
    state = _time_wheel_state([], wheel_size=wheel_size_metadata)

    with pytest.raises(QueueError, match="snapshot restore failed"):
        strategy.restore(state)

    assert strategy.snapshot() == before


def test_time_wheel_restore_rejects_unbounded_sequence_atomically() -> None:
    strategy, _backend, _clock = _time_wheel(clock_value=10.0)
    strategy.push("q", b"resident", delay=5.0)
    before = strategy.snapshot()
    state = _time_wheel_state(
        [
            {
                "remaining": 1.0,
                "item_b64": base64.b64encode(b"bad").decode("ascii"),
                "priority": 0.0,
                "sequence": sys.maxsize + 1,
            }
        ]
    )

    with pytest.raises(QueueError, match="snapshot restore failed"):
        strategy.restore(state)

    assert strategy.snapshot() == before


def test_time_wheel_restore_accepts_legacy_v2_without_deadline_or_sequence() -> None:
    """Older v2 snapshots lacked deadline/sequence and must remain restorable."""
    strategy, backend, clock = _time_wheel(clock_value=0.0)
    state = _time_wheel_state(
        [
            {
                "remaining": 2.0,
                "item_b64": base64.b64encode(b"legacy").decode("ascii"),
                "priority": 0.0,
            }
        ]
    )
    strategy.restore(state)
    assert strategy.queue_len("q") == 1
    clock[0] = 2.0
    strategy.pop("q")
    backend.push.assert_called_once_with("q", b"legacy", 0.0)


def test_time_wheel_restore_v1_legacy_slot_without_ready_at_is_due() -> None:
    """Legacy v1 wheel slots lacked ready_at and restore as immediately due."""
    strategy, backend, clock = _time_wheel(clock_value=5.0)
    state = json.dumps(
        {
            "version": 1,
            "strategy": "time_wheel",
            "slots_flat": [
                {
                    "item_b64": base64.b64encode(b"legacy").decode("ascii"),
                    "priority": 1.0,
                }
            ],
            "overflow": [],
        }
    ).encode("utf-8")

    strategy.restore(state)
    assert strategy.queue_len("q") == 1
    assert strategy.pop("q") is None
    backend.push.assert_called_once_with("q", b"legacy", 1.0)
    assert clock[0] == 5.0


def test_time_wheel_restore_v1_overflow_requires_ready_at() -> None:
    """Legacy v1 overflow entries always had ready_at; missing is malformed."""
    strategy, _backend, _clock = _time_wheel(clock_value=5.0)
    strategy.push("q", b"resident", delay=2.0)
    before = strategy.snapshot()
    state = json.dumps(
        {
            "version": 1,
            "strategy": "time_wheel",
            "slots_flat": [],
            "overflow": [
                {
                    "item_b64": base64.b64encode(b"bad").decode("ascii"),
                    "priority": 0.0,
                }
            ],
        }
    ).encode("utf-8")

    with pytest.raises(QueueError, match="snapshot restore failed"):
        strategy.restore(state)

    assert strategy.snapshot() == before


def test_ring_restore_rejects_invalid_capacity_relation_and_counter() -> None:
    manager, _backend = _manager()
    strategy = RingBufferQueueStrategy(manager, capacity=4)
    strategy.push("q", b"resident")
    before = strategy.snapshot()

    too_many = json.dumps(
        {
            "version": 1,
            "strategy": "ring_buffer",
            "capacity": 1,
            "items": [
                base64.b64encode(b"a").decode("ascii"),
                base64.b64encode(b"b").decode("ascii"),
            ],
            "dropped": 0,
        }
    ).encode("utf-8")
    with pytest.raises(QueueError, match="snapshot restore failed"):
        strategy.restore(too_many)
    assert strategy.snapshot() == before

    huge_counter = json.dumps(
        {
            "version": 1,
            "strategy": "ring_buffer",
            "capacity": 4,
            "items": [],
            "dropped": sys.maxsize + 1,
        }
    ).encode("utf-8")
    with pytest.raises(QueueError, match="snapshot restore failed"):
        strategy.restore(huge_counter)
    assert strategy.snapshot() == before


# --------------------------------------------------------------------------- BaseException rollback


def test_delay_restore_publication_retries_rollback_and_reraises_original() -> None:
    class InterruptingDelay(DelayQueueStrategy):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            object.__setattr__(self, "_interrupts", [])
            super().__init__(*args, **kwargs)

        def __setattr__(self, name: str, value: object) -> None:
            interrupts = getattr(self, "_interrupts", None)
            if interrupts and interrupts[0][0] == name:
                _, error = interrupts.pop(0)
                raise error
            object.__setattr__(self, name, value)

    manager, _backend = _manager()
    source = DelayQueueStrategy(
        manager, clock=lambda: 100.0, wall_clock=lambda: 1_000.0
    )
    source.push("q", b"replacement", delay=10.0)
    state = source.snapshot()
    assert state is not None

    target = InterruptingDelay(manager, clock=lambda: 100.0, wall_clock=lambda: 1_000.0)
    target.push("q", b"resident", delay=5.0)
    before = target.snapshot()
    publish_error = KeyboardInterrupt("publish seq interrupted")
    rollback_error = KeyboardInterrupt("rollback holding interrupted")
    target._interrupts.extend(
        [
            ("_seq", publish_error),
            ("_holding", rollback_error),
        ]
    )

    with pytest.raises(KeyboardInterrupt) as raised:
        target.restore(state)

    assert raised.value is publish_error
    assert target.snapshot() == before
    assert [entry[2] for entry in target._holding] == [b"resident"]


def test_time_wheel_restore_publication_retries_rollback_and_reraises_original() -> (
    None
):
    class InterruptingTimeWheel(TimeWheelQueueStrategy):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            object.__setattr__(self, "_interrupts", [])
            super().__init__(*args, **kwargs)

        def __setattr__(self, name: str, value: object) -> None:
            interrupts = getattr(self, "_interrupts", None)
            if interrupts and interrupts[0][0] == name:
                _, error = interrupts.pop(0)
                raise error
            object.__setattr__(self, name, value)

    manager, _backend = _manager()
    source = TimeWheelQueueStrategy(
        manager,
        wheel_size=8,
        clock=lambda: 0.0,
        wall_clock=lambda: 1_000.0,
    )
    source.push("q", b"replacement", delay=10.0)
    state = source.snapshot()
    assert state is not None

    target = InterruptingTimeWheel(
        manager,
        wheel_size=8,
        clock=lambda: 0.0,
        wall_clock=lambda: 1_000.0,
    )
    target.push("q", b"resident", delay=2.0)
    before = target.snapshot()
    publish_error = KeyboardInterrupt("publish overflow interrupted")
    rollback_error = KeyboardInterrupt("rollback overflow interrupted")
    target._interrupts.extend(
        [
            ("_overflow", publish_error),
            ("_overflow", rollback_error),
        ]
    )

    with pytest.raises(KeyboardInterrupt) as raised:
        target.restore(state)

    assert raised.value is publish_error
    assert target.snapshot() == before
    assert [entry[1] for slot in target._wheel for entry in slot] == [b"resident"]


class _InterruptingSlotList(list[Any]):
    """Outer wheel container that can interrupt one slot publication."""

    def __init__(self, iterable: list[Any], *, fail_index: int) -> None:
        super().__init__(iterable)
        self.fail_index = fail_index
        self.armed = True

    def __setitem__(self, index: int, value: Any) -> None:
        if self.armed and index == self.fail_index:
            self.armed = False
            raise KeyboardInterrupt("slot publication interrupted")
        super().__setitem__(index, value)


@pytest.mark.parametrize("container_attr", ["_wheel", "_wheel_sequences"])
def test_time_wheel_exact_slot_publication_interrupt_rolls_back_both(
    container_attr: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Exact-deque drain publication must restore both parallel containers."""
    strategy, backend, clock = _time_wheel(wheel_size=4, clock_value=0.0)
    strategy.push("q", b"due", delay=1.0)
    clock[0] = 1.0

    failing_container = _InterruptingSlotList(
        list(getattr(strategy, container_attr)), fail_index=1
    )
    setattr(strategy, container_attr, failing_container)
    recomputed_slots: list[int] = []
    original_recompute = strategy._recompute_slot_min_deadline

    def record_recompute(slot: int) -> None:
        recomputed_slots.append(slot)
        original_recompute(slot)

    monkeypatch.setattr(strategy, "_recompute_slot_min_deadline", record_recompute)

    with pytest.raises(KeyboardInterrupt, match="slot publication interrupted"):
        strategy.pop("q")

    assert list(strategy._wheel[1]) == [(1.0, b"due", 0.0)]
    assert list(strategy._wheel_sequences[1]) == [0]
    assert strategy._slot_min_deadlines[1] == 1.0
    assert strategy._next_release_at() == 1.0
    assert recomputed_slots == [1]
    assert backend.push.call_count == 1

    # A matching sequences/entries pair remains internally consistent.
    assert len(strategy._wheel[1]) == len(strategy._wheel_sequences[1])
    assert strategy.pop("q") is None
    assert backend.push.call_count == 2
    assert list(strategy._wheel[1]) == []
    assert list(strategy._wheel_sequences[1]) == []


def test_time_wheel_failed_exact_rebuild_still_refreshes_all_touched_slots(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A rebuild interruption in one slot must not skip other slot minima."""
    strategy, _backend, clock = _time_wheel(wheel_size=4, clock_value=0.0)
    strategy.push("q", b"first", delay=1.0)  # ready_at=1, slot1
    strategy.push("q", b"second", delay=2.0)  # ready_at=2, slot2
    clock[0] = 10.0

    # The interruption is armed for slot 2; whichever exact slot runs first,
    # both touched slots must still have their minima refreshed.
    strategy._wheel = _InterruptingSlotList(list(strategy._wheel), fail_index=2)
    recomputed_slots: list[int] = []
    original_recompute = strategy._recompute_slot_min_deadline

    def record_recompute(slot: int) -> None:
        recomputed_slots.append(slot)
        original_recompute(slot)

    monkeypatch.setattr(strategy, "_recompute_slot_min_deadline", record_recompute)

    with pytest.raises(KeyboardInterrupt, match="slot publication interrupted"):
        strategy.pop("q")

    assert set(recomputed_slots) == {1, 2}
    for slot in (1, 2):
        assert len(strategy._wheel[slot]) == len(strategy._wheel_sequences[slot])
        expected = min(
            (entry[0] for entry in strategy._wheel[slot]),
            default=None,
        )
        assert strategy._slot_min_deadlines[slot] == expected
    assert len(strategy._wheel[2]) == 1
