"""Round-9 coverage regressions for queue-strategy edge branches.

Targets the defensive error/rollback paths in the queue strategies:
hostile type/iterator/conversion inputs, bounded rollback retries, custom
container failures, and snapshot guards for non-finite internal deadlines.
"""

from __future__ import annotations

import math
from collections import deque
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest

import scrapy_extension.core.types as core_types_module
import scrapy_extension.queue.strategies.base as base_module
import scrapy_extension.queue.strategies.delay as delay_module
import scrapy_extension.queue.strategies.priority as priority_module
import scrapy_extension.queue.strategies.ring_buffer as ring_buffer_module
import scrapy_extension.queue.strategies.time_wheel as time_wheel_module
from scrapy_extension.queue.strategies.base import (
    _BoundQueueAckToken,
    _safe_class_name,
    _safe_type_name,
)
from scrapy_extension.queue.strategies.delay import DelayQueueStrategy
from scrapy_extension.queue.strategies.factory import QueueStrategyType
from scrapy_extension.queue.strategies.priority import PriorityQueueStrategy
from scrapy_extension.queue.strategies.ring_buffer import RingBufferQueueStrategy
from scrapy_extension.queue.strategies.round_robin import RoundRobinQueueStrategy
from scrapy_extension.queue.strategies.throttle import ThrottleQueueStrategy
from scrapy_extension.queue.strategies.time_wheel import TimeWheelQueueStrategy
from scrapy_extension.queue.strategies.work_stealing import WorkStealingQueueStrategy


def _manager() -> tuple[MagicMock, MagicMock]:
    manager = MagicMock(name="ConnectionManager")
    manager.backend_type = "redis"
    backend = MagicMock(name="QueueBackend")
    backend.pop.return_value = None
    backend.pop_with_ack.return_value = (None, None)
    backend.queue_len.return_value = 0
    manager.get_queue_backend.return_value = backend
    return manager, backend


def _time_wheel(
    *,
    wheel_size: int = 4,
    clock_value: float = 0.0,
) -> tuple[TimeWheelQueueStrategy, MagicMock, list[float]]:
    manager, backend = _manager()
    clock = [clock_value]
    strategy = TimeWheelQueueStrategy(
        manager,
        wheel_size=wheel_size,
        ticks_per_second=1.0,
        clock=lambda: clock[0],
        wall_clock=lambda: 1_000.0,
    )
    return strategy, backend, clock


def _shorten_retry_range(
    monkeypatch: pytest.MonkeyPatch,
    module: Any,
    *,
    attempts: int = 2,
) -> None:
    """Limit a module's ``range(3)`` retry loops to fewer iterations."""
    real_range = range

    def shortened(stop: int) -> range:
        if stop == 3:
            return real_range(attempts)
        return real_range(stop)

    monkeypatch.setattr(module, "range", shortened, raising=False)


# ---------------------------------------------------------------------------
# base helpers and bound ack token
# ---------------------------------------------------------------------------


def test_safe_class_name_falls_back_for_non_type_instance() -> None:
    assert _safe_class_name(object()) == "object"


def test_safe_type_name_falls_back_when_type_lookup_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def exploding_type(_value: object) -> type:
        raise RuntimeError("hostile type dispatch")

    monkeypatch.setattr(core_types_module, "type", exploding_type, raising=False)
    assert _safe_type_name("value") == "object"


class _InterruptClearToken(_BoundQueueAckToken):
    """Armable token whose reservation clear always raises."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        object.__setattr__(self, "_clear_armed", False)
        super().__init__(*args, **kwargs)

    def __setattr__(self, name: str, value: object) -> None:
        if (
            name == "_settlement_in_progress"
            and value is False
            and getattr(self, "_clear_armed", False)
        ):
            raise KeyboardInterrupt("reservation clear interrupted")
        object.__setattr__(self, name, value)


def test_bound_ack_token_cleanup_breaks_after_final_interruption() -> None:
    backend = MagicMock(name="QueueBackend")
    backend.ack.side_effect = RuntimeError("broker down")
    token = _InterruptClearToken(backend, "q", object())
    token._clear_armed = True  # noqa: SLF001

    with pytest.raises(RuntimeError, match="broker down"):
        token.ack()

    assert token.state == "pending"
    assert token._settlement_in_progress is True  # noqa: SLF001
    backend.ack.assert_called_once()


def test_bound_ack_token_cleanup_exhausts_shortened_retry_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _shorten_retry_range(monkeypatch, base_module, attempts=2)
    backend = MagicMock(name="QueueBackend")
    backend.ack.side_effect = RuntimeError("broker down")
    token = _InterruptClearToken(backend, "q", object())
    token._clear_armed = True  # noqa: SLF001

    with pytest.raises(RuntimeError, match="broker down"):
        token.ack()

    assert token.state == "pending"
    backend.ack.assert_called_once()


class _FailingStateToken(_BoundQueueAckToken):
    """Armable token that interrupts terminal-state publication every time."""

    def __init__(
        self,
        backend: Any,
        queue_name: str,
        token: Any,
        errors: list[BaseException],
    ) -> None:
        object.__setattr__(self, "_errors", list(errors))
        object.__setattr__(self, "_publish_armed", False)
        super().__init__(backend, queue_name, token)

    def __setattr__(self, name: str, value: object) -> None:
        if (
            name == "_state"
            and value in ("acked", "nacked")
            and getattr(self, "_publish_armed", False)
        ):
            errors = self.__dict__.get("_errors")
            if errors:
                raise errors.pop(0)
        object.__setattr__(self, name, value)


def test_bound_ack_token_publication_retries_and_reraises_first_error() -> None:
    backend = MagicMock(name="QueueBackend")
    errors: list[BaseException] = [
        KeyboardInterrupt("publish one"),
        KeyboardInterrupt("publish two"),
        KeyboardInterrupt("publish three"),
    ]
    token = _FailingStateToken(backend, "q", object(), errors)
    token._publish_armed = True  # noqa: SLF001

    with pytest.raises(KeyboardInterrupt) as raised:
        token.ack()

    assert raised.value is errors[0]
    backend.ack.assert_called_once_with("q", token=token.token)


def test_bound_ack_token_publication_exhausts_shortened_retry_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _shorten_retry_range(monkeypatch, base_module, attempts=2)
    backend = MagicMock(name="QueueBackend")
    errors: list[BaseException] = [
        KeyboardInterrupt("publish one"),
        KeyboardInterrupt("publish two"),
    ]
    token = _FailingStateToken(backend, "q", object(), errors)
    token._publish_armed = True  # noqa: SLF001

    with pytest.raises(KeyboardInterrupt) as raised:
        token.ack()

    assert raised.value is errors[0]
    backend.ack.assert_called_once()


# ---------------------------------------------------------------------------
# factory
# ---------------------------------------------------------------------------


def test_queue_strategy_type_missing_reports_valid_values_without_value_repr() -> None:
    class _HostileValue:
        def __repr__(self) -> str:
            raise AssertionError("invalid value repr must not be rendered")

    with pytest.raises(ValueError) as exc_info:
        QueueStrategyType._missing_(_HostileValue())

    message = str(exc_info.value)
    assert message.startswith("value is not a valid QueueStrategyType.")
    assert "'passthrough'" in message
    assert "'ring_buffer'" in message


# ---------------------------------------------------------------------------
# delay
# ---------------------------------------------------------------------------


def test_delay_snapshot_rejects_non_finite_remaining_delay() -> None:
    manager, _backend = _manager()
    clock = [0.0]
    strategy = DelayQueueStrategy(
        manager,
        clock=lambda: clock[0],
        wall_clock=lambda: 1_000.0,
    )
    strategy.push("q", b"held", delay=1e308)
    clock[0] = -1e308

    with pytest.raises(ValueError, match="remaining delay must be finite"):
        strategy.snapshot()


class _InterruptingDelay(DelayQueueStrategy):
    """Delay strategy whose armed attribute assignments raise one error."""

    def __init__(
        self,
        *args: Any,
        interrupt_error: BaseException,
        **kwargs: Any,
    ) -> None:
        object.__setattr__(self, "_interrupt_names", set())
        object.__setattr__(self, "_interrupt_error", interrupt_error)
        super().__init__(*args, **kwargs)

    def __setattr__(self, name: str, value: object) -> None:
        if name in getattr(self, "_interrupt_names", ()):
            raise self._interrupt_error
        object.__setattr__(self, name, value)


def _delay_restore_target(
    *,
    error: BaseException,
    arm_holding: bool = True,
) -> tuple[_InterruptingDelay, bytes]:
    manager, _backend = _manager()
    source = DelayQueueStrategy(
        manager,
        clock=lambda: 100.0,
        wall_clock=lambda: 1_000.0,
    )
    source.push("q", b"recovered", delay=5.0)
    state = source.snapshot()
    assert state is not None
    target = _InterruptingDelay(
        manager,
        clock=lambda: 100.0,
        wall_clock=lambda: 1_000.0,
        interrupt_error=error,
    )
    target.push("q", b"resident", delay=5.0)
    if arm_holding:
        target._interrupt_names.add("_holding")  # noqa: SLF001
    return target, state


def test_delay_restore_rollback_breaks_after_final_interruption() -> None:
    error = KeyboardInterrupt("delay rollback interrupted")
    target, state = _delay_restore_target(error=error)

    with pytest.raises(KeyboardInterrupt) as raised:
        target.restore(state)

    assert raised.value is error
    assert [entry[2] for entry in target._holding] == [b"resident"]  # noqa: SLF001


def test_delay_restore_rollback_exhausts_shortened_retry_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _shorten_retry_range(monkeypatch, delay_module, attempts=2)
    error = KeyboardInterrupt("delay rollback interrupted")
    target, state = _delay_restore_target(error=error)

    with pytest.raises(KeyboardInterrupt) as raised:
        target.restore(state)

    assert raised.value is error
    assert [entry[2] for entry in target._holding] == [b"resident"]  # noqa: SLF001


# ---------------------------------------------------------------------------
# priority
# ---------------------------------------------------------------------------


def test_priority_level_rejects_failed_float_conversion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manager, _backend = _manager()
    strategy = PriorityQueueStrategy(manager, levels=2)

    class _ConversionFailingFloat(float):
        armed = False

        def __new__(cls, value: Any = 0.0) -> _ConversionFailingFloat:
            if cls.armed:
                raise OverflowError("hostile conversion")
            return super().__new__(cls, value)

    priority = _ConversionFailingFloat(0.5)
    _ConversionFailingFloat.armed = True
    monkeypatch.setattr(
        priority_module,
        "float",
        _ConversionFailingFloat,
        raising=False,
    )
    with pytest.raises(ValueError, match="priority must be finite, got <"):
        strategy._level_for(priority)


# ---------------------------------------------------------------------------
# ring buffer
# ---------------------------------------------------------------------------


class _PopFailDeque(deque[bytes]):
    def popleft(self) -> bytes:
        raise RuntimeError("popleft failed before removal")


class _PopThenFailAppendleftDeque(deque[bytes]):
    def __init__(self, iterable: Any = ()) -> None:
        super().__init__(iterable)
        self.fail_appendleft = True

    def popleft(self) -> bytes:
        super().popleft()
        raise RuntimeError("popleft failed after removal")

    def appendleft(self, value: bytes) -> None:
        if self.fail_appendleft:
            raise RuntimeError("appendleft failed")
        super().appendleft(value)


def _ring_strategy_with_failing_buffer(
    buffer: deque[bytes],
) -> RingBufferQueueStrategy:
    manager, _backend = _manager()
    strategy = RingBufferQueueStrategy(manager, capacity=4)
    strategy.push("q", b"item")
    strategy._buffer = buffer  # noqa: SLF001
    return strategy


def test_ring_pop_failure_without_removal_skips_rollback() -> None:
    strategy = _ring_strategy_with_failing_buffer(_PopFailDeque([b"item"]))

    with pytest.raises(RuntimeError, match="popleft failed before removal"):
        strategy.pop("q")

    assert list(strategy._buffer) == [b"item"]  # noqa: SLF001


def test_ring_pop_rollback_breaks_after_final_appendleft_failure() -> None:
    strategy = _ring_strategy_with_failing_buffer(
        _PopThenFailAppendleftDeque([b"item"])
    )

    with pytest.raises(RuntimeError, match="popleft failed after removal"):
        strategy.pop("q")

    assert len(strategy._buffer) == 0  # noqa: SLF001


def test_ring_pop_rollback_exhausts_shortened_retry_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _shorten_retry_range(monkeypatch, ring_buffer_module, attempts=2)
    strategy = _ring_strategy_with_failing_buffer(
        _PopThenFailAppendleftDeque([b"item"])
    )

    with pytest.raises(RuntimeError, match="popleft failed after removal"):
        strategy.pop("q")

    assert len(strategy._buffer) == 0  # noqa: SLF001


# ---------------------------------------------------------------------------
# round robin
# ---------------------------------------------------------------------------


class _RejectAppendDeque(deque[bytes]):
    def append(self, value: bytes) -> None:
        raise RuntimeError("append rejected")


class _AppendThenRejectPopDeque(deque[bytes]):
    def append(self, value: bytes) -> None:
        super().append(value)
        raise RuntimeError("append failed after adding")

    def pop(self) -> bytes:
        raise RuntimeError("rollback pop failed")


def _round_robin_with_source_deque(
    buffer: deque[bytes],
) -> RoundRobinQueueStrategy:
    strategy = RoundRobinQueueStrategy(MagicMock(name="ConnectionManager"))
    strategy.push("q", b"first", source="A")
    strategy._sources["A"] = buffer  # noqa: SLF001
    return strategy


def test_round_robin_append_failure_without_growth_skips_rollback_pop() -> None:
    strategy = _round_robin_with_source_deque(_RejectAppendDeque([b"first"]))

    with pytest.raises(RuntimeError, match="append rejected"):
        strategy.push("q", b"second", source="A")

    assert strategy.queue_len("q") == 1
    assert strategy.pop("q") == b"first"


def test_round_robin_append_rollback_pop_failure_is_isolated() -> None:
    strategy = _round_robin_with_source_deque(_AppendThenRejectPopDeque([b"first"]))

    with pytest.raises(RuntimeError, match="append failed after adding"):
        strategy.push("q", b"second", source="A")

    assert list(strategy._sources["A"]) == [b"first", b"second"]  # noqa: SLF001


# ---------------------------------------------------------------------------
# throttle
# ---------------------------------------------------------------------------


def test_throttle_rejects_huge_int_interval_conversion_failure() -> None:
    manager, _backend = _manager()

    with pytest.raises(ValueError, match=r"min_interval must be finite, got <int>"):
        ThrottleQueueStrategy(manager, min_interval=10**400)


# ---------------------------------------------------------------------------
# work stealing
# ---------------------------------------------------------------------------


def test_work_stealing_rejects_peer_iterator_runtime_failure() -> None:
    manager, _backend = _manager()

    def failing_peers() -> Any:
        yield "w2"
        raise RuntimeError("hostile peer iterator")

    with pytest.raises(
        ValueError, match="peer_ids must contain only non-empty strings"
    ):
        WorkStealingQueueStrategy(
            manager,
            worker_id="w1",
            peer_ids=failing_peers(),
        )


def test_work_stealing_worker_queue_rejects_non_string_worker() -> None:
    manager, _backend = _manager()
    strategy = WorkStealingQueueStrategy(manager, worker_id="w1")

    with pytest.raises(ValueError, match=r"worker_id must be a string, got <int>"):
        strategy._worker_queue("q", 7)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# time wheel
# ---------------------------------------------------------------------------


class _FailAppendDeque(deque[Any]):
    def append(self, value: Any) -> None:
        raise RuntimeError("entry append failed")


class _FailSequenceAppendDeque(deque[Any]):
    def append(self, value: Any) -> None:
        raise RuntimeError("sequence append failed")


class _FailMinimaSet(list[float | None]):
    def __setitem__(self, index: Any, value: Any) -> None:
        raise RuntimeError("minima restore failed")


def test_time_wheel_rebuild_release_heap_includes_live_minima() -> None:
    strategy, _backend, _clock = _time_wheel(wheel_size=4)
    strategy.push("q", b"held", delay=2.0)
    strategy._slot_release_heap = []  # noqa: SLF001
    strategy._rebuild_release_heap()
    assert strategy._slot_release_heap == [(2.0, 2, 2.0)]  # noqa: SLF001


class _InterruptingTimeWheel(TimeWheelQueueStrategy):
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        object.__setattr__(self, "_interrupt_names", set())
        super().__init__(*args, **kwargs)

    def __setattr__(self, name: str, value: object) -> None:
        if name in getattr(self, "_interrupt_names", ()):
            raise KeyboardInterrupt(f"{name} interrupted")
        object.__setattr__(self, name, value)


def test_time_wheel_restore_strategy_state_returns_after_final_interruption() -> None:
    manager, _backend = _manager()
    strategy = _InterruptingTimeWheel(
        manager,
        wheel_size=4,
        ticks_per_second=1.0,
        clock=lambda: 0.0,
        wall_clock=lambda: 1_000.0,
    )
    strategy.push("q", b"held", delay=2.0)
    previous_state = strategy._capture_strategy_state()
    strategy._interrupt_names.add("_wheel")  # noqa: SLF001

    assert strategy._restore_strategy_state(previous_state) is None
    assert strategy._wheel is previous_state[0]


def test_time_wheel_restore_strategy_state_exhausts_shortened_retry_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _shorten_retry_range(monkeypatch, time_wheel_module, attempts=2)
    manager, _backend = _manager()
    strategy = _InterruptingTimeWheel(
        manager,
        wheel_size=4,
        ticks_per_second=1.0,
        clock=lambda: 0.0,
        wall_clock=lambda: 1_000.0,
    )
    strategy.push("q", b"held", delay=2.0)
    previous_state = strategy._capture_strategy_state()
    strategy._interrupt_names.add("_wheel")  # noqa: SLF001

    assert strategy._restore_strategy_state(previous_state) is None
    assert strategy._wheel is previous_state[0]


def test_time_wheel_append_failure_with_unchanged_minimum_rebuilds_heap() -> None:
    strategy, _backend, _clock = _time_wheel(wheel_size=1)
    strategy.push("q", b"first", delay=0.2)
    strategy._wheel[0] = _FailAppendDeque(strategy._wheel[0])  # noqa: SLF001

    with pytest.raises(RuntimeError, match="entry append failed"):
        strategy.push("q", b"second", delay=0.4)

    assert list(strategy._wheel[0]) == [(0.2, b"first", 0.0)]  # noqa: SLF001
    assert list(strategy._wheel_sequences[0]) == [0]  # noqa: SLF001
    assert strategy._slot_min_deadlines[0] == 0.2  # noqa: SLF001
    assert strategy._slot_release_heap == [(1.0, 0, 0.2)]  # noqa: SLF001


def test_time_wheel_append_failure_ignores_minima_rollback_failure() -> None:
    strategy, _backend, _clock = _time_wheel(wheel_size=4)
    slot = 1
    strategy._wheel_sequences[slot] = _FailSequenceAppendDeque()  # noqa: SLF001
    strategy._slot_min_deadlines = _FailMinimaSet(  # noqa: SLF001
        strategy._slot_min_deadlines
    )

    with pytest.raises(RuntimeError, match="sequence append failed"):
        strategy._append_wheel_entry(slot, (1.0, b"item", 0.0))

    assert list(strategy._wheel[slot]) == []  # noqa: SLF001
    assert strategy._slot_release_heap == []  # noqa: SLF001


def test_time_wheel_append_failure_isolates_rebuild_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    strategy, _backend, _clock = _time_wheel(wheel_size=4)
    slot = 1
    strategy._wheel[slot] = _FailAppendDeque()  # noqa: SLF001

    def failing_rebuild() -> None:
        raise RuntimeError("rebuild failed")

    monkeypatch.setattr(strategy, "_rebuild_release_heap", failing_rebuild)
    with pytest.raises(RuntimeError, match="entry append failed"):
        strategy._append_wheel_entry(slot, (1.0, b"item", 0.0))

    assert strategy._slot_min_deadlines[slot] is None  # noqa: SLF001


def test_time_wheel_recompute_min_deadline_isolates_heap_and_rebuild_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    strategy, _backend, _clock = _time_wheel(wheel_size=4)
    slot = 1
    strategy.push("q", b"held", delay=1.0)
    strategy._slot_min_deadlines[slot] = None  # noqa: SLF001

    real_heapq = time_wheel_module.heapq

    def failing_heappush(*_args: Any, **_kwargs: Any) -> None:
        raise RuntimeError("heap push failed")

    monkeypatch.setattr(
        time_wheel_module,
        "heapq",
        SimpleNamespace(
            heappush=failing_heappush,
            heapify=real_heapq.heapify,
        ),
    )

    def failing_rebuild() -> None:
        raise RuntimeError("rebuild failed")

    monkeypatch.setattr(strategy, "_rebuild_release_heap", failing_rebuild)
    with pytest.raises(RuntimeError, match="heap push failed"):
        strategy._recompute_slot_min_deadline(slot)

    assert strategy._slot_min_deadlines[slot] == 1.0  # noqa: SLF001


class _DrainSubclassDeque(deque[Any]):
    """Deque subclass that forces the non-exact settlement path."""


class _FailInsertDeque(deque[Any]):
    def insert(self, index: int, value: Any) -> None:
        raise RuntimeError("insert failed")


class _FailDeleteDeque(deque[Any]):
    def __delitem__(self, index: Any) -> None:
        raise RuntimeError("sequence delete failed")


def _time_wheel_drain_fixture(
    *,
    entries: deque[Any],
    sequences: deque[Any],
    slot: int = 1,
) -> tuple[TimeWheelQueueStrategy, MagicMock]:
    manager, backend = _manager()
    clock = [0.0]
    strategy = TimeWheelQueueStrategy(
        manager,
        wheel_size=4,
        ticks_per_second=1.0,
        clock=lambda: clock[0],
        wall_clock=lambda: 1_000.0,
    )
    strategy._wheel[slot] = entries  # noqa: SLF001
    strategy._wheel_sequences[slot] = sequences  # noqa: SLF001
    strategy._slot_min_deadlines[slot] = 1.0  # noqa: SLF001
    clock[0] = 1.0
    return strategy, backend


def test_time_wheel_drain_backend_failure_skips_unneeded_rollback_mutations() -> None:
    strategy, backend = _time_wheel_drain_fixture(
        entries=_DrainSubclassDeque([(1.0, b"due", 0.0)]),
        sequences=deque([0]),
    )
    backend.push.side_effect = RuntimeError("backend push failed")

    with pytest.raises(RuntimeError, match="backend push failed"):
        strategy._drain_ready("q")

    assert backend.push.call_count == 1
    assert list(strategy._wheel[1]) == [(1.0, b"due", 0.0)]  # noqa: SLF001
    assert list(strategy._wheel_sequences[1]) == [0]  # noqa: SLF001


def test_time_wheel_drain_rollback_breaks_after_final_insert_failure() -> None:
    strategy, backend = _time_wheel_drain_fixture(
        entries=_FailInsertDeque([(1.0, b"due", 0.0)]),
        sequences=_FailDeleteDeque([0]),
    )

    with pytest.raises(RuntimeError, match="sequence delete failed"):
        strategy._drain_ready("q")

    assert backend.push.call_count == 1
    assert list(strategy._wheel[1]) == []  # noqa: SLF001
    assert list(strategy._wheel_sequences[1]) == [0]  # noqa: SLF001


def test_time_wheel_drain_rollback_exhausts_shortened_retry_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    strategy, backend = _time_wheel_drain_fixture(
        entries=_FailInsertDeque([(1.0, b"due", 0.0)]),
        sequences=_FailDeleteDeque([0]),
    )
    _shorten_retry_range(monkeypatch, time_wheel_module, attempts=2)

    with pytest.raises(RuntimeError, match="sequence delete failed"):
        strategy._drain_ready("q")

    assert backend.push.call_count == 1
    assert list(strategy._wheel_sequences[1]) == [0]  # noqa: SLF001


class _AlwaysFailSlotList(list[Any]):
    def __init__(self, iterable: list[Any], *, fail_index: int) -> None:
        super().__init__(iterable)
        self.fail_index = fail_index

    def __setitem__(self, index: Any, value: Any) -> None:
        if index == self.fail_index:
            raise KeyboardInterrupt("slot publication interrupted")
        super().__setitem__(index, value)


def _time_wheel_exact_slot_fixture() -> TimeWheelQueueStrategy:
    strategy, _backend, clock = _time_wheel(wheel_size=4)
    strategy.push("q", b"due", delay=1.0)
    clock[0] = 1.0
    strategy._wheel = _AlwaysFailSlotList(  # noqa: SLF001
        strategy._wheel,
        fail_index=1,
    )
    return strategy


def test_time_wheel_exact_slot_rollback_breaks_after_final_interruption() -> None:
    strategy = _time_wheel_exact_slot_fixture()

    with pytest.raises(KeyboardInterrupt, match="slot publication interrupted"):
        strategy.pop("q")

    assert list(strategy._wheel[1]) == [(1.0, b"due", 0.0)]  # noqa: SLF001
    assert list(strategy._wheel_sequences[1]) == [0]  # noqa: SLF001


def test_time_wheel_exact_slot_rollback_exhausts_shortened_retry_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    strategy = _time_wheel_exact_slot_fixture()
    _shorten_retry_range(monkeypatch, time_wheel_module, attempts=2)

    with pytest.raises(KeyboardInterrupt, match="slot publication interrupted"):
        strategy.pop("q")

    assert list(strategy._wheel[1]) == [(1.0, b"due", 0.0)]  # noqa: SLF001


def test_time_wheel_snapshot_rejects_non_finite_wheel_deadline() -> None:
    strategy, _backend, _clock = _time_wheel(wheel_size=4)
    strategy._wheel[1].append((math.inf, b"corrupt-wheel", 0.0))  # noqa: SLF001
    strategy._wheel_sequences[1].append(0)  # noqa: SLF001

    with pytest.raises(ValueError, match="deadline must be finite"):
        strategy.snapshot()


def test_time_wheel_snapshot_rejects_non_finite_overflow_deadline() -> None:
    strategy, _backend, _clock = _time_wheel(wheel_size=4)
    strategy._overflow = [(math.inf, 0, b"corrupt-overflow", 0.0)]  # noqa: SLF001

    with pytest.raises(ValueError, match="deadline must be finite"):
        strategy.snapshot()
