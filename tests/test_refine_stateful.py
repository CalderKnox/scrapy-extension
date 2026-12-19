"""Hypothesis stateful tests comparing in-memory components to reference models.

Each state machine models the documented behavior of one pure/in-memory
component with simple Python containers and drives the real implementation
through bounded, deterministic sequences of operations. Every rule asserts the
implementation's observable result and every invariant checks that no accepted
item was lost, duplicated, or leaked as stale state.
"""

from __future__ import annotations

import hashlib
from collections import OrderedDict, deque
from types import SimpleNamespace
from typing import Any

import pytest
from hypothesis import HealthCheck, settings
from hypothesis import strategies as st
from hypothesis.stateful import (
    RuleBasedStateMachine,
    invariant,
    precondition,
    rule,
    run_state_machine_as_test,
)
from scrapy.http import Request

from scrapy_extension.backends.circuit_breaker import (
    BreakerState,
    CircuitBreaker,
    CircuitBreakerOpenError,
)
from scrapy_extension.dupefilter.dupefilter import (
    BackendDupeFilter,
    DupeFilterLifecycleUnavailable,
)
from scrapy_extension.dupefilter.filters.memory_filter import MemoryMembershipFilter
from scrapy_extension.exceptions import QueueError
from scrapy_extension.queue.snapshot import (
    MAX_SNAPSHOT_GC_DELETIONS,
    MAX_SNAPSHOT_GC_GENERATIONS,
    SnapshotRepository,
    SnapshotRepositoryError,
)
from scrapy_extension.queue.strategies.delay import DelayQueueStrategy
from scrapy_extension.queue.strategies.priority import PriorityQueueStrategy
from scrapy_extension.queue.strategies.ring_buffer import RingBufferQueueStrategy
from scrapy_extension.queue.strategies.round_robin import RoundRobinQueueStrategy
from scrapy_extension.queue.strategies.throttle import ThrottleQueueStrategy
from scrapy_extension.queue.strategies.time_wheel import TimeWheelQueueStrategy
from scrapy_extension.queue.strategies.work_stealing import WorkStealingQueueStrategy

_STATE_SETTINGS = settings(
    max_examples=120,
    stateful_step_count=15,
    deadline=None,
    derandomize=True,
    suppress_health_check=list(HealthCheck),
)

_ITEMS = st.sampled_from([b"item-0", b"item-1", b"item-2", b"item-3"])
_PRIORITIES = st.integers(-2, 2)


class _FakeQueueBackend:
    """In-memory FIFO queue backend recording each pushed (item, priority)."""

    def __init__(self) -> None:
        self.queues: dict[str, deque[tuple[bytes, float]]] = {}
        self.fail_next_push = False

    def entries(self, queue_name: str) -> list[tuple[bytes, float]]:
        return list(self.queues.get(queue_name, ()))

    def push(self, queue_name: str, item: bytes, priority: float = 0.0) -> None:
        if self.fail_next_push:
            self.fail_next_push = False
            raise QueueError(
                "injected backend push failure",
                queue_name=queue_name,
                operation="push",
            )
        self.queues.setdefault(queue_name, deque()).append((item, priority))

    def pop(self, queue_name: str, timeout: float = 0.0) -> bytes | None:
        del timeout
        queue = self.queues.get(queue_name)
        if not queue:
            return None
        item, _priority = queue.popleft()
        if not queue:
            del self.queues[queue_name]
        return item

    def pop_with_ack(
        self, queue_name: str, timeout: float = 0.0
    ) -> tuple[bytes | None, object | None]:
        return self.pop(queue_name, timeout), None

    def queue_len(self, queue_name: str) -> int:
        return len(self.queues.get(queue_name, ()))

    def clear_queue(self, queue_name: str) -> None:
        self.queues.pop(queue_name, None)


class _FakeManager:
    """Minimal ConnectionManager double with a switchable durability receipt."""

    backend_type = None

    def __init__(
        self,
        backend: _FakeQueueBackend | None = None,
        *,
        durable: bool = True,
    ) -> None:
        self.backend = backend if backend is not None else _FakeQueueBackend()
        self.durable = durable

    def get_queue_backend(self) -> _FakeQueueBackend:
        return self.backend

    def get_storage_backend(self) -> Any:
        raise NotImplementedError("queue only")

    def _push_queue_with_durability(
        self,
        queue_name: str,
        item: bytes,
        priority: float = 0.0,
        *,
        require_durable: bool = False,
    ) -> Any:
        if require_durable and not self.durable:
            raise QueueError(
                "Selected queue route is not worker-crash durable",
                queue_name=queue_name,
                operation="push",
            )
        self.backend.push(queue_name, item, priority)
        return SimpleNamespace(worker_crash_durable=self.durable)


# ---------------------------------------------------------------------------
# Ring buffer
# ---------------------------------------------------------------------------


class _RingBufferMachine(RuleBasedStateMachine):
    def __init__(self, full_policy: str) -> None:
        super().__init__()
        self.full_policy = full_policy
        self.capacity = 3
        self.manager = _FakeManager()
        self.strategy = RingBufferQueueStrategy(
            self.manager,
            capacity=self.capacity,
            full_policy=full_policy,  # type: ignore[arg-type]
        )
        self.model_items: deque[bytes] = deque()
        self.model_dropped = 0
        self.model_closed = False

    def _push(self, item: bytes) -> bool:
        """Apply the documented push contract to the reference model."""
        if self.model_closed:
            return False
        if len(self.model_items) < self.capacity:
            self.model_items.append(item)
            return True
        if self.full_policy == "reject":
            return False
        self.model_items.popleft()
        self.model_items.append(item)
        self.model_dropped += 1
        return True

    @rule(item=_ITEMS)
    def push(self, item: bytes) -> None:
        accepted = self._push(item)
        if accepted:
            self.strategy.push("q", item)
        else:
            with pytest.raises(QueueError):
                self.strategy.push("q", item)

    @rule(item=_ITEMS, require_durable=st.booleans())
    def prepare_commit(self, item: bytes, require_durable: bool) -> None:
        prepared = self.strategy._prepare_push("q", delay=0.0, priority=0.0)
        if require_durable:
            with pytest.raises(QueueError):
                prepared.commit(item, require_durable=True)
            return
        accepted = self._push(item)
        if accepted:
            assert prepared.commit(item, require_durable=False) is False
        else:
            with pytest.raises(QueueError):
                prepared.commit(item, require_durable=False)

    @rule()
    def pop(self) -> None:
        expected = self.model_items.popleft() if self.model_items else None
        assert self.strategy.pop("q") == expected

    @rule()
    def clear(self) -> None:
        self.strategy.clear("q")
        self.model_items.clear()

    @rule()
    def close(self) -> None:
        self.strategy.close()
        self.model_closed = True

    @rule()
    def reopen(self) -> None:
        self.strategy.open()
        self.model_closed = False

    @rule()
    def snapshot_restore(self) -> None:
        state = self.strategy.snapshot()
        if not self.model_items and self.model_dropped == 0:
            assert state is None
        else:
            assert state is not None
        self.strategy = RingBufferQueueStrategy(
            self.manager,
            capacity=self.capacity,
            full_policy=self.full_policy,  # type: ignore[arg-type]
        )
        self.strategy.restore(state)
        self.model_closed = False

    @invariant()
    def matches_reference_model(self) -> None:
        assert self.strategy.queue_len("q") == len(self.model_items)
        assert self.strategy._dropped == self.model_dropped
        assert self.strategy._closed is self.model_closed
        assert list(self.strategy._buffer) == list(self.model_items)


def test_ring_buffer_state_machine_reject() -> None:
    run_state_machine_as_test(
        lambda: _RingBufferMachine("reject"),
        settings=_STATE_SETTINGS,
    )


def test_ring_buffer_state_machine_drop_oldest() -> None:
    run_state_machine_as_test(
        lambda: _RingBufferMachine("drop_oldest"),
        settings=_STATE_SETTINGS,
    )


# ---------------------------------------------------------------------------
# Round robin
# ---------------------------------------------------------------------------


_SOURCES = st.sampled_from(["alpha", "beta", "gamma"])


class _RoundRobinMachine(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        self.manager = _FakeManager()
        self.strategy = RoundRobinQueueStrategy(self.manager)
        self.sources: OrderedDict[str, deque[bytes]] = OrderedDict()

    def _push(self, item: bytes, source: str) -> None:
        self.sources.setdefault(source, deque()).append(item)

    def _pop(self) -> bytes | None:
        if not self.sources:
            return None
        source, dq = next(iter(self.sources.items()))
        item = dq.popleft()
        if dq:
            self.sources.move_to_end(source)
        else:
            del self.sources[source]
        return item

    @rule(item=_ITEMS, source=_SOURCES)
    def push(self, item: bytes, source: str) -> None:
        self.strategy.push("q", item, source=source)
        self._push(item, source)

    @rule(source=_SOURCES, require_durable=st.booleans())
    def prepare_commit(self, source: str, require_durable: bool) -> None:
        item = b"prepared"
        prepared = self.strategy._prepare_push("q", source=source)
        if require_durable:
            with pytest.raises(QueueError):
                prepared.commit(item, require_durable=True)
            return
        assert prepared.commit(item, require_durable=False) is False
        self._push(item, source)

    @rule()
    def pop(self) -> None:
        assert self.strategy.pop("q") == self._pop()

    @rule()
    def clear(self) -> None:
        self.strategy.clear("q")
        self.sources.clear()

    @rule()
    def snapshot_restore(self) -> None:
        state = self.strategy.snapshot()
        if not self.sources:
            assert state is None
        else:
            assert state is not None
        self.strategy = RoundRobinQueueStrategy(self.manager)
        self.strategy.restore(state)

    @invariant()
    def matches_reference_model(self) -> None:
        assert self.strategy.queue_len("q") == sum(
            len(dq) for dq in self.sources.values()
        )
        assert list(self.strategy._sources) == list(self.sources)
        assert all(self.strategy._sources[source] for source in self.sources)


def test_round_robin_state_machine() -> None:
    run_state_machine_as_test(_RoundRobinMachine, settings=_STATE_SETTINGS)


# ---------------------------------------------------------------------------
# Priority
# ---------------------------------------------------------------------------


class _PriorityMachine(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        self.levels = 3
        self.center = self.levels // 2
        self.manager = _FakeManager(durable=True)
        self.strategy = PriorityQueueStrategy(self.manager, levels=self.levels)
        self.buckets: list[deque[bytes]] = [deque() for _ in range(self.levels)]

    def _level_for(self, priority: int) -> int:
        return min(self.levels - 1, max(0, self.center - priority))

    def _push(self, item: bytes, priority: int) -> None:
        self.buckets[self._level_for(priority)].append(item)

    def _pop(self) -> bytes | None:
        for bucket in self.buckets:
            if bucket:
                return bucket.popleft()
        return None

    @rule(item=_ITEMS, priority=_PRIORITIES)
    def push(self, item: bytes, priority: int) -> None:
        self.strategy.push("q", item, priority=priority)
        self._push(item, priority)

    @rule(
        item=_ITEMS,
        priority=_PRIORITIES,
        require_durable=st.booleans(),
        durable=st.booleans(),
    )
    def prepare_commit(
        self, item: bytes, priority: int, require_durable: bool, durable: bool
    ) -> None:
        self.manager.durable = durable
        prepared = self.strategy._prepare_push("q", priority=priority)
        if require_durable and not durable:
            with pytest.raises(QueueError):
                prepared.commit(item, require_durable=True)
            return
        assert prepared.commit(item, require_durable=require_durable) is durable
        self._push(item, priority)

    @rule()
    def pop(self) -> None:
        assert self.strategy.pop("q") == self._pop()

    @rule()
    def clear(self) -> None:
        self.strategy.clear("q")
        for bucket in self.buckets:
            bucket.clear()

    @rule()
    def snapshot_restore_noop(self) -> None:
        assert self.strategy.snapshot() is None
        self.strategy.restore(b"ignored-by-stateless-strategy")

    @invariant()
    def matches_reference_model(self) -> None:
        assert self.strategy.queue_len("q") == sum(len(b) for b in self.buckets)


def test_priority_state_machine() -> None:
    run_state_machine_as_test(_PriorityMachine, settings=_STATE_SETTINGS)


# ---------------------------------------------------------------------------
# Delay
# ---------------------------------------------------------------------------


class _DelayMachine(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        self.clock = 0.0
        self.wall_clock = 100.0
        self.manager = _FakeManager(durable=True)
        self.strategy = self._new_strategy()
        self.live: deque[tuple[bytes, float]] = deque()
        self.held: list[tuple[float, int, bytes, float]] = []
        self.next_seq = 0
        self.fail_next_push = False

    def _new_strategy(self) -> DelayQueueStrategy:
        return DelayQueueStrategy(
            self.manager,
            clock=lambda: self.clock,
            wall_clock=lambda: self.wall_clock,
        )

    def _push_held(self, item: bytes, delay: float, priority: float) -> None:
        self.held.append((self.clock + delay, self.next_seq, item, priority))
        self.next_seq += 1

    @rule(item=_ITEMS, delay=st.integers(0, 4), priority=_PRIORITIES)
    def push(self, item: bytes, delay: int, priority: int) -> None:
        if delay <= 0:
            if self.fail_next_push:
                with pytest.raises(QueueError):
                    self.strategy.push("q", item, priority=float(priority), delay=0.0)
                self.fail_next_push = False
                return
            self.strategy.push("q", item, priority=float(priority), delay=0.0)
            self.live.append((item, float(priority)))
            return
        self.strategy.push("q", item, priority=float(priority), delay=float(delay))
        self._push_held(item, float(delay), float(priority))

    @rule(
        item=_ITEMS,
        delay=st.integers(0, 4),
        priority=st.integers(-1, 1),
        require_durable=st.booleans(),
        durable=st.booleans(),
    )
    def prepare_commit(
        self,
        item: bytes,
        delay: int,
        priority: int,
        require_durable: bool,
        durable: bool,
    ) -> None:
        self.manager.durable = durable
        prepared = self.strategy._prepare_push(
            "q", priority=float(priority), delay=float(delay)
        )
        if delay > 0:
            if require_durable:
                with pytest.raises(QueueError):
                    prepared.commit(item, require_durable=True)
                return
            assert prepared.commit(item, require_durable=False) is False
            self._push_held(item, float(delay), float(priority))
            return
        if require_durable and not durable:
            with pytest.raises(QueueError):
                prepared.commit(item, require_durable=True)
            return
        if self.fail_next_push:
            with pytest.raises(QueueError):
                prepared.commit(item, require_durable=require_durable)
            self.fail_next_push = False
            return
        assert prepared.commit(item, require_durable=require_durable) is durable
        self.live.append((item, float(priority)))

    @rule(delta=st.integers(0, 3))
    def advance_clock(self, delta: int) -> None:
        self.clock += delta

    @rule()
    def arm_backend_push_failure(self) -> None:
        if not self.fail_next_push:
            self.fail_next_push = True
            self.manager.backend.fail_next_push = True

    @rule()
    def pop(self) -> None:
        try:
            result = self.strategy.pop("q")
        except QueueError:
            # The one-shot failure fired on the first due held item, which
            # stays held for retry; no live pop occurred.
            assert self.fail_next_push is True
            assert self.manager.backend.fail_next_push is False
            self.fail_next_push = False
            return
        due = sorted(entry for entry in self.held if entry[0] <= self.clock)
        for ready_at, seq, item, priority in due:
            self.live.append((item, priority))
            self.held.remove((ready_at, seq, item, priority))
        expected = self.live.popleft()[0] if self.live else None
        assert result == expected

    @rule()
    def clear(self) -> None:
        self.strategy.clear("q")
        self.live.clear()
        self.held.clear()

    @rule()
    def close(self) -> None:
        self.strategy.close()
        self.held.clear()

    @rule()
    def snapshot_restore(self) -> None:
        state = self.strategy.snapshot()
        if not self.held:
            assert state is None
        else:
            assert state is not None
        self.strategy = self._new_strategy()
        self.strategy.restore(state)
        ordered = sorted(self.held, key=lambda entry: (entry[0], entry[1]))
        self.held = [
            (ready_at, seq, item, priority)
            for seq, (ready_at, _old_seq, item, priority) in enumerate(ordered)
        ]
        self.next_seq = len(self.held)

    @invariant()
    def matches_reference_model(self) -> None:
        assert self.strategy.queue_len("q") == len(self.live) + len(self.held)
        assert self.manager.backend.entries("q") == list(self.live)
        assert self.manager.backend.fail_next_push is self.fail_next_push


def test_delay_state_machine() -> None:
    run_state_machine_as_test(_DelayMachine, settings=_STATE_SETTINGS)


# ---------------------------------------------------------------------------
# Time wheel
# ---------------------------------------------------------------------------


class _TimeWheelMachine(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        self.clock = 0.0
        self.wall_clock = 100.0
        self.wheel_size = 4
        self.wheel_duration = 4.0
        self.manager = _FakeManager(durable=True)
        self.strategy = self._new_strategy()
        self.live: deque[tuple[bytes, float]] = deque()
        self.held: list[tuple[float, int, bytes, float]] = []
        self.next_seq = 0
        self.fail_next_push = False

    def _new_strategy(self) -> TimeWheelQueueStrategy:
        return TimeWheelQueueStrategy(
            self.manager,
            wheel_size=self.wheel_size,
            ticks_per_second=1.0,
            clock=lambda: self.clock,
            wall_clock=lambda: self.wall_clock,
        )

    def _push_held(self, item: bytes, delay: float, priority: float) -> None:
        self.held.append((self.clock + delay, self.next_seq, item, priority))
        self.next_seq += 1

    @rule(item=_ITEMS, delay=st.integers(0, 6), priority=_PRIORITIES)
    def push(self, item: bytes, delay: int, priority: int) -> None:
        if delay == 0:
            if self.fail_next_push:
                with pytest.raises(QueueError):
                    self.strategy.push("q", item, priority=float(priority), delay=0.0)
                self.fail_next_push = False
                return
            self.strategy.push("q", item, priority=float(priority), delay=0.0)
            self.live.append((item, float(priority)))
            return
        self.strategy.push("q", item, priority=float(priority), delay=float(delay))
        self._push_held(item, float(delay), float(priority))

    @rule(
        item=_ITEMS,
        delay=st.integers(0, 6),
        priority=st.integers(-1, 1),
        require_durable=st.booleans(),
        durable=st.booleans(),
    )
    def prepare_commit(
        self,
        item: bytes,
        delay: int,
        priority: int,
        require_durable: bool,
        durable: bool,
    ) -> None:
        self.manager.durable = durable
        prepared = self.strategy._prepare_push(
            "q", priority=float(priority), delay=float(delay)
        )
        if delay > 0:
            if require_durable:
                with pytest.raises(QueueError):
                    prepared.commit(item, require_durable=True)
                return
            assert prepared.commit(item, require_durable=False) is False
            self._push_held(item, float(delay), float(priority))
            return
        if require_durable and not durable:
            with pytest.raises(QueueError):
                prepared.commit(item, require_durable=True)
            return
        if self.fail_next_push:
            with pytest.raises(QueueError):
                prepared.commit(item, require_durable=require_durable)
            self.fail_next_push = False
            return
        assert prepared.commit(item, require_durable=require_durable) is durable
        self.live.append((item, float(priority)))

    @rule(delta=st.integers(0, 3))
    def advance_clock(self, delta: int) -> None:
        self.clock += delta

    @rule()
    def arm_backend_push_failure(self) -> None:
        if not self.fail_next_push:
            self.fail_next_push = True
            self.manager.backend.fail_next_push = True

    @rule()
    def pop(self) -> None:
        try:
            result = self.strategy.pop("q")
        except QueueError:
            # The one-shot failure fired on the first due held item, which
            # stays held for retry; no live pop occurred.
            assert self.fail_next_push is True
            assert self.manager.backend.fail_next_push is False
            self.fail_next_push = False
            return
        due = sorted(entry for entry in self.held if entry[0] <= self.clock)
        for ready_at, seq, item, priority in due:
            self.live.append((item, priority))
            self.held.remove((ready_at, seq, item, priority))
        expected = self.live.popleft()[0] if self.live else None
        assert result == expected

    @rule()
    def clear(self) -> None:
        self.strategy.clear("q")
        self.live.clear()
        self.held.clear()

    @rule()
    def close(self) -> None:
        self.strategy.close()
        self.held.clear()

    @rule()
    def snapshot_restore(self) -> None:
        state = self.strategy.snapshot()
        if not self.held:
            assert state is None
        else:
            assert state is not None
        self.strategy = self._new_strategy()
        self.strategy.restore(state)
        ordered = sorted(self.held, key=lambda entry: (entry[0], entry[1]))
        rebased: list[tuple[float, int, bytes, float]] = []
        for seq, (ready_at, _old_seq, item, priority) in enumerate(ordered):
            rebased_ready = ready_at if ready_at > self.clock else self.clock
            rebased.append((rebased_ready, seq, item, priority))
        self.held = rebased
        self.next_seq = len(self.held)

    @invariant()
    def matches_reference_model(self) -> None:
        assert self.strategy.queue_len("q") == len(self.live) + len(self.held)
        assert self.manager.backend.entries("q") == list(self.live)
        assert self.manager.backend.fail_next_push is self.fail_next_push


def test_time_wheel_state_machine() -> None:
    run_state_machine_as_test(_TimeWheelMachine, settings=_STATE_SETTINGS)


# ---------------------------------------------------------------------------
# Work stealing
# ---------------------------------------------------------------------------


class _WorkStealingMachine(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        self.manager = _FakeManager(durable=True)
        self.main = WorkStealingQueueStrategy(
            self.manager, worker_id="w0", peer_ids=("w1", "w2")
        )
        self.peers = [
            WorkStealingQueueStrategy(self.manager, worker_id="w1"),
            WorkStealingQueueStrategy(self.manager, worker_id="w2"),
        ]
        self.queues: dict[str, deque[bytes]] = {
            "w0": deque(),
            "w1": deque(),
            "w2": deque(),
        }
        self.steal_idx = 0

    @rule(item=_ITEMS)
    def push_own(self, item: bytes) -> None:
        self.main.push("q", item)
        self.queues["w0"].append(item)

    @rule(item=_ITEMS, require_durable=st.booleans())
    def prepare_push_own(self, item: bytes, require_durable: bool) -> None:
        prepared = self.main._prepare_push("q")
        assert prepared.commit(item, require_durable=require_durable) is True
        self.queues["w0"].append(item)

    @rule(peer=st.integers(0, 1), item=_ITEMS)
    def push_peer(self, peer: int, item: bytes) -> None:
        worker = f"w{peer + 1}"
        self.peers[peer].push("q", item)
        self.queues[worker].append(item)

    @rule()
    def pop(self) -> None:
        if self.queues["w0"]:
            expected = self.queues["w0"].popleft()
        else:
            expected = None
            for offset in range(2):
                idx = (self.steal_idx + offset) % 2
                peer = f"w{idx + 1}"
                if self.queues[peer]:
                    expected = self.queues[peer].popleft()
                    self.steal_idx = (idx + 1) % 2
                    break
        assert self.main.pop("q") == expected

    @rule()
    def clear(self) -> None:
        self.main.clear("q")
        self.queues["w0"].clear()

    @rule()
    def snapshot_restore_noop(self) -> None:
        assert self.main.snapshot() is None
        self.main.restore(b"ignored-by-stateless-strategy")

    @invariant()
    def matches_reference_model(self) -> None:
        assert self.main.queue_len("q") == sum(
            len(queue) for queue in self.queues.values()
        )
        assert self.main._steal_idx == self.steal_idx


def test_work_stealing_state_machine() -> None:
    run_state_machine_as_test(_WorkStealingMachine, settings=_STATE_SETTINGS)


# ---------------------------------------------------------------------------
# Throttle
# ---------------------------------------------------------------------------


class _ThrottleMachine(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        self.min_interval = 3.0
        self.clock = 0.0
        self.manager = _FakeManager(durable=True)
        self.strategy = ThrottleQueueStrategy(
            self.manager,
            min_interval=self.min_interval,
            clock=lambda: self.clock,
        )
        self.live: deque[tuple[bytes, float]] = deque()
        self.last_pop: float | None = None

    @rule(item=_ITEMS, priority=_PRIORITIES)
    def push(self, item: bytes, priority: int) -> None:
        self.strategy.push("q", item, priority=priority)
        self.live.append((item, float(priority)))

    @rule(item=_ITEMS, priority=_PRIORITIES)
    def prepare_commit(self, item: bytes, priority: int) -> None:
        prepared = self.strategy._prepare_push("q", priority=priority)
        assert prepared.commit(item, require_durable=True) is True
        self.live.append((item, float(priority)))

    @rule(delta=st.integers(0, 4))
    def advance_clock(self, delta: int) -> None:
        self.clock += delta

    @rule()
    def pop(self) -> None:
        throttled = (
            self.last_pop is not None
            and (self.clock - self.last_pop) < self.min_interval
        )
        if throttled:
            assert self.strategy.pop("q") is None
            return
        if self.live:
            item, _priority = self.live.popleft()
            self.last_pop = self.clock
            assert self.strategy.pop("q") == item
        else:
            assert self.strategy.pop("q") is None

    @rule()
    def clear(self) -> None:
        self.strategy.clear("q")
        self.live.clear()
        self.last_pop = None

    @invariant()
    def matches_reference_model(self) -> None:
        assert self.strategy.queue_len("q") == len(self.live)
        assert self.manager.backend.entries("q") == list(self.live)
        assert self.strategy._last_pop == self.last_pop


def test_throttle_state_machine() -> None:
    run_state_machine_as_test(_ThrottleMachine, settings=_STATE_SETTINGS)


# ---------------------------------------------------------------------------
# Dupefilter lifecycle and reservations
# ---------------------------------------------------------------------------


class _DupeFilterMachine(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        self.membership = MemoryMembershipFilter(maxsize=None)
        self.dupefilter = BackendDupeFilter(
            None,
            membership_filter=self.membership,
            owns_connection_manager=False,
        )
        self.requests = [
            Request(f"https://example.test/stateful-{index}") for index in range(4)
        ]
        self.lifecycle = "new"
        self.markers: set[int] = set()
        self.receipts: dict[int, str] = {}
        # slot -> [reservation, active, request_index] or None
        self.slots: list[list[Any] | None] = [None] * 4

    def _active_slot_count(self) -> int:
        return sum(1 for slot in self.slots if slot is not None and slot[1] is True)

    def _retire_local_state(self) -> None:
        for slot in self.slots:
            if slot is not None:
                slot[1] = False
        self.receipts.clear()

    @precondition(lambda self: self.lifecycle != "closed")
    @rule(slot=st.integers(0, 3), request_index=st.integers(0, 3))
    def reserve(self, slot: int, request_index: int) -> None:
        existing = self.slots[slot]
        if existing is not None and existing[1] is True:
            return
        decision = self.dupefilter.request_seen_with_reservation(
            self.requests[request_index]
        )
        expected_seen = request_index in self.markers
        assert decision.seen is expected_seen
        assert decision.observational is False
        if expected_seen:
            assert decision.reservation is None
            return
        assert decision.reservation is not None
        self.slots[slot] = [decision.reservation, True, request_index]

    @rule(slot=st.integers(0, 3))
    def commit_slot(self, slot: int) -> None:
        entry = self.slots[slot]
        if entry is None:
            return
        reservation, active, request_index = entry
        self.dupefilter.commit_reservation(reservation)
        if active:
            self.markers.add(request_index)
            entry[1] = False

    @rule(slot=st.integers(0, 3))
    def rollback_slot(self, slot: int) -> None:
        entry = self.slots[slot]
        if entry is None:
            return
        reservation, active, _request_index = entry
        self.dupefilter.rollback_reservation(reservation)
        if active:
            entry[1] = False

    @precondition(lambda self: self.lifecycle != "closed")
    @rule(request_index=st.integers(0, 3))
    def legacy_request_seen(self, request_index: int) -> None:
        request = self.requests[request_index]
        expected_seen = request_index in self.markers
        assert self.dupefilter.request_seen(request) is expected_seen
        if not expected_seen:
            assert request_index not in self.receipts
            self.markers.add(request_index)
            self.receipts[request_index] = "pending"

    @precondition(lambda self: self.lifecycle != "closed")
    @rule(request_index=st.integers(0, 3))
    def consume_receipt(self, request_index: int) -> None:
        request = self.requests[request_index]
        expected = self.receipts.get(request_index) == "pending"
        assert self.dupefilter.consume_reservation(request) is expected
        if expected:
            self.receipts[request_index] = "handoff"

    @precondition(lambda self: self.lifecycle != "closed")
    @rule(request_index=st.integers(0, 3))
    def settle_receipt(self, request_index: int) -> None:
        request = self.requests[request_index]
        expected = self.receipts.get(request_index) == "handoff"
        assert self.dupefilter.settle_reservation(request) is expected
        if expected:
            del self.receipts[request_index]

    @precondition(lambda self: self.lifecycle != "closed")
    @rule(request_index=st.integers(0, 3))
    def forget_request(self, request_index: int) -> None:
        request = self.requests[request_index]
        self.dupefilter.forget(request)
        if request_index in self.receipts:
            del self.receipts[request_index]
            self.markers.discard(request_index)

    @rule()
    def open_filter(self) -> None:
        if self.lifecycle == "closed":
            with pytest.raises(RuntimeError):
                self.dupefilter.open()
            return
        self.dupefilter.open()
        if self.lifecycle == "new":
            self._retire_local_state()
            self.lifecycle = "open"

    @precondition(lambda self: self.lifecycle != "closed")
    @rule()
    def clear_filter(self) -> None:
        self.dupefilter.clear()
        self.markers.clear()
        self._retire_local_state()

    @rule()
    def close_filter(self) -> None:
        self.dupefilter.close("stateful-machine")
        if self.lifecycle != "closed":
            self._retire_local_state()
            self.lifecycle = "closed"

    @precondition(lambda self: self.lifecycle == "closed")
    @rule()
    def closed_filter_rejects_admission(self) -> None:
        request = self.requests[0]
        with pytest.raises(DupeFilterLifecycleUnavailable):
            self.dupefilter.request_seen(request)
        with pytest.raises(DupeFilterLifecycleUnavailable):
            self.dupefilter.request_seen_with_reservation(request)
        with pytest.raises(RuntimeError):
            self.dupefilter.clear()
        with pytest.raises(RuntimeError):
            self.dupefilter.forget(request)
        with pytest.raises(RuntimeError):
            self.dupefilter.open()

    @invariant()
    def matches_reference_model(self) -> None:
        assert self.dupefilter._lifecycle_state == self.lifecycle
        assert len(self.membership) == len(self.markers)
        for index, request in enumerate(self.requests):
            fingerprint = self.dupefilter.request_fingerprint(request).encode()
            assert (fingerprint in self.membership) is (index in self.markers)
        assert self.dupefilter._retry_allowance_slots_reserved == len(self.receipts)
        assert not self.dupefilter._retry_allowances
        assert not self.dupefilter._legacy_add_intents
        assert sum(
            len(receipts) for receipts in self.dupefilter._legacy_reservations.values()
        ) == sum(status == "pending" for status in self.receipts.values())
        assert sum(
            len(receipts) for receipts in self.dupefilter._legacy_handoffs.values()
        ) == sum(status == "handoff" for status in self.receipts.values())
        active = self._active_slot_count()
        assert len(self.dupefilter._active_reservations) == active
        assert len(self.dupefilter._reservations_by_owner) == active


def test_dupefilter_state_machine() -> None:
    run_state_machine_as_test(_DupeFilterMachine, settings=_STATE_SETTINGS)


# ---------------------------------------------------------------------------
# Circuit breaker
# ---------------------------------------------------------------------------


class _BreakerClock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now

    def advance(self, delta: int) -> None:
        self.now += delta


class _CircuitBreakerMachine(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        self.clock = _BreakerClock()
        self.events: list[str] = []
        self.executed: list[str] = []
        self.breaker = CircuitBreaker(
            "backend-test",
            failure_threshold=2,
            reset_timeout=3.0,
            time_fn=self.clock,
            failure_exceptions=(RuntimeError,),
            on_state_change=lambda _name, state: self.events.append(state),
        )
        self.state = "closed"
        self.failures = 0
        self.last_failure_time: float | None = None
        self.model_events: list[str] = []

    def _ok(self) -> str:
        self.executed.append("ok")
        return "ok"

    def _fail(self) -> Any:
        self.executed.append("fail")
        raise RuntimeError("backend failure")

    def _input_error(self) -> Any:
        self.executed.append("input-error")
        raise ValueError("caller input error")

    def _reset_then_ok(self) -> str:
        self.executed.append("reset-ok")
        self.breaker.reset()
        return "ok"

    def _reset_then_fail(self) -> Any:
        self.executed.append("reset-fail")
        self.breaker.reset()
        raise RuntimeError("backend failure after reset")

    def _admit(self) -> tuple[bool, str | None]:
        if self.state == "open":
            if (
                self.last_failure_time is not None
                and self.clock.now - self.last_failure_time
                >= self.breaker.reset_timeout
            ):
                self.state = "half_open"
                self._record_event("half_open")
                return True, "half_open"
            return False, None
        return True, self.state

    def _record_event(self, state: str) -> None:
        self.model_events.append(state)

    def _record_success(self, admitted_state: str) -> None:
        self.failures = 0
        self.last_failure_time = None
        if admitted_state == "half_open":
            self.state = "closed"
            self._record_event("closed")

    def _record_failure(self, admitted_state: str) -> None:
        if admitted_state == "half_open":
            self.state = "open"
            self.failures = 0
            self.last_failure_time = self.clock.now
            self._record_event("open")
            return
        self.failures += 1
        self.last_failure_time = self.clock.now
        if self.failures >= self.breaker.failure_threshold:
            self.state = "open"
            self._record_event("open")

    def _model_reset(self) -> None:
        prior = self.state
        self.state = "closed"
        self.failures = 0
        self.last_failure_time = None
        if prior != "closed":
            self._record_event("closed")

    @rule(delta=st.integers(0, 5))
    def advance_time(self, delta: int) -> None:
        self.clock.advance(delta)

    @rule()
    def call_success(self) -> None:
        admitted, admitted_state = self._admit()
        before = len(self.executed)
        if not admitted:
            with pytest.raises(CircuitBreakerOpenError):
                self.breaker.call(self._ok)
            assert len(self.executed) == before
            return
        assert admitted_state is not None
        assert self.breaker.call(self._ok) == "ok"
        assert len(self.executed) == before + 1
        self._record_success(admitted_state)

    @rule()
    def call_failure(self) -> None:
        admitted, admitted_state = self._admit()
        before = len(self.executed)
        if not admitted:
            with pytest.raises(CircuitBreakerOpenError):
                self.breaker.call(self._fail)
            assert len(self.executed) == before
            return
        assert admitted_state is not None
        with pytest.raises(RuntimeError, match="backend failure"):
            self.breaker.call(self._fail)
        assert len(self.executed) == before + 1
        self._record_failure(admitted_state)

    @rule()
    def call_input_error(self) -> None:
        admitted, _admitted_state = self._admit()
        before = len(self.executed)
        if not admitted:
            with pytest.raises(CircuitBreakerOpenError):
                self.breaker.call(self._input_error)
            assert len(self.executed) == before
            return
        with pytest.raises(ValueError, match="caller input error"):
            self.breaker.call(self._input_error)
        assert len(self.executed) == before + 1

    @rule()
    def reset_breaker(self) -> None:
        self._model_reset()
        self.breaker.reset()

    @rule(succeed=st.booleans())
    def call_resets_breaker_reentrantly(self, succeed: bool) -> None:
        admitted, admitted_state = self._admit()
        before = len(self.executed)
        if not admitted:
            func = self._reset_then_ok if succeed else self._reset_then_fail
            with pytest.raises(CircuitBreakerOpenError):
                self.breaker.call(func)
            assert len(self.executed) == before
            return
        assert admitted_state is not None
        if succeed:
            assert self.breaker.call(self._reset_then_ok) == "ok"
        else:
            with pytest.raises(RuntimeError, match="backend failure after reset"):
                self.breaker.call(self._reset_then_fail)
        assert len(self.executed) == before + 1
        prior_state = self.state
        self.state = "closed"
        self.failures = 0
        self.last_failure_time = None
        if prior_state != "closed":
            self._record_event("closed")

    @invariant()
    def matches_reference_model(self) -> None:
        assert self.breaker.state is BreakerState(self.state)
        assert self.breaker.failure_count == self.failures
        assert self.breaker.last_failure_time == self.last_failure_time
        assert self.events == self.model_events
        assert not self.breaker._pending_state_changes
        assert len(self.model_events) == len(self.events)


def test_circuit_breaker_state_machine() -> None:
    run_state_machine_as_test(_CircuitBreakerMachine, settings=_STATE_SETTINGS)


# ---------------------------------------------------------------------------
# Snapshot repository
# ---------------------------------------------------------------------------


class _InMemorySnapshotStorage:
    def __init__(self) -> None:
        self.values: dict[str, bytes] = {}
        self.delete_mode = "normal"

    def retrieve(self, key: str) -> bytes | None:
        return self.values.get(key)

    def store(self, key: str, data: bytes, ttl: int | None = None) -> None:
        del ttl
        self.values[key] = bytes(data)

    def delete(self, key: str) -> bool:
        mode = self.delete_mode
        if mode == "normal":
            return self.values.pop(key, None) is not None
        if mode == "stale_false":
            self.values.pop(key, None)
            return False
        if mode == "effect_then_raise":
            self.values.pop(key, None)
            raise RuntimeError("delete reply lost after effect")
        if mode == "noop_true":
            return True
        if mode == "raise_noop":
            raise RuntimeError("delete unavailable")
        raise AssertionError(f"unknown delete mode {mode!r}")

    def list_storage_keys(self, prefix: str = "", *, limit: int = 1_000) -> list[str]:
        return [key for key in self.values if key.startswith(prefix)][:limit]


class _SnapshotRepositoryMachine(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        self.max_bytes = 16
        self.chunk_bytes = 4
        self.storage = _InMemorySnapshotStorage()
        self.repository = SnapshotRepository(
            self.storage,
            max_bytes=self.max_bytes,
            chunk_bytes=self.chunk_bytes,
        )
        self.keys = [
            "queue:snapshot:v3:0::1:stateful-a",
            "queue:snapshot:v3:0::1:stateful-b",
        ]
        self.model: dict[str, dict[str, Any]] = {
            key: {
                "committed": False,
                "state": None,
                "current_chunks": 0,
                "old_chunks": 0,
            }
            for key in self.keys
        }

    def _chunk_count(self, state: bytes | None) -> int:
        if not state:
            return 0
        return (len(state) + self.chunk_bytes - 1) // self.chunk_bytes

    def _chunk_prefix(self, key: str) -> str:
        digest = hashlib.sha256(key.encode("utf-8")).hexdigest()
        return f"queue:snapshot-chunk:v2:{digest}:"

    def _assert_read(self, repository: SnapshotRepository, key_index: int) -> None:
        key = self.keys[key_index]
        model = self.model[key]
        result = repository.read(key)
        if model["committed"]:
            assert result.found is True
            assert result.manifest is True
            assert result.state == model["state"]
            assert result.generation is not None
        else:
            assert result.found is False
            assert result.state is None
            assert result.manifest is False
            assert result.generation is None

    @rule(
        key_index=st.integers(0, 1),
        state=st.one_of(st.none(), st.binary(min_size=0, max_size=16)),
    )
    def commit(self, key_index: int, state: bytes | None) -> None:
        key = self.keys[key_index]
        model = self.model[key]
        self.repository.commit(key, state)
        if model["committed"]:
            model["old_chunks"] += model["current_chunks"]
        model["committed"] = True
        model["state"] = state
        model["current_chunks"] = self._chunk_count(state)

    @rule(key_index=st.integers(0, 1), kind=st.sampled_from(["oversized", "mutable"]))
    def commit_invalid(self, key_index: int, kind: str) -> None:
        key = self.keys[key_index]
        payload: Any = (
            b"x" * (self.max_bytes + 4) if kind == "oversized" else bytearray(b"m")
        )
        before = dict(self.storage.values)
        with pytest.raises(SnapshotRepositoryError):
            self.repository.commit(key, payload)
        assert self.storage.values == before

    @rule(key_index=st.integers(0, 1))
    def read_snapshot(self, key_index: int) -> None:
        self._assert_read(self.repository, key_index)

    @rule(key_index=st.integers(0, 1))
    def read_with_fresh_repository(self, key_index: int) -> None:
        fresh = SnapshotRepository(
            self.storage,
            max_bytes=self.max_bytes,
            chunk_bytes=self.chunk_bytes,
        )
        self._assert_read(fresh, key_index)

    @rule(key_index=st.integers(0, 1))
    def gc_all_old_generations(self, key_index: int) -> None:
        key = self.keys[key_index]
        model = self.model[key]
        expected = model["old_chunks"]
        deleted = self.repository.gc(key, quiescent=True)
        assert deleted == expected
        model["old_chunks"] = 0

    @rule(key_index=st.integers(0, 1))
    def gc_bounded_deletion(self, key_index: int) -> None:
        key = self.keys[key_index]
        model = self.model[key]
        expected = model["old_chunks"]
        deleted = self.repository.gc(key, quiescent=True, max_deletions=1)
        if expected == 0:
            assert deleted == 0
        else:
            assert deleted == 1
            model["old_chunks"] = expected - 1

    @rule(
        key_index=st.integers(0, 1),
        mode=st.sampled_from(
            ["normal", "effect_then_raise", "stale_false", "noop_true", "raise_noop"]
        ),
    )
    def gc_under_delete_mode(self, key_index: int, mode: str) -> None:
        key = self.keys[key_index]
        model = self.model[key]
        expected = model["old_chunks"]
        self.storage.delete_mode = mode
        try:
            if mode in ("noop_true", "raise_noop") and expected > 0:
                with pytest.raises(SnapshotRepositoryError) as exc_info:
                    self.repository.gc(key, quiescent=True)
                assert exc_info.value.confirmed_deletions == 0
                return
            deleted = self.repository.gc(key, quiescent=True)
            if expected == 0:
                assert deleted == 0
            elif mode in ("normal", "effect_then_raise"):
                assert deleted == expected
                model["old_chunks"] = 0
            else:
                assert mode == "stale_false"
                assert deleted == 0
                model["old_chunks"] = 0
        finally:
            self.storage.delete_mode = "normal"

    @rule(key_index=st.integers(0, 1))
    def gc_requires_quiescence(self, key_index: int) -> None:
        before = dict(self.storage.values)
        with pytest.raises(ValueError):
            self.repository.gc(self.keys[key_index])
        assert self.storage.values == before

    @rule(
        key_index=st.integers(0, 1),
        kind=st.sampled_from(
            ["zero_generations", "zero_deletions", "generation_cap", "deletion_cap"]
        ),
    )
    def gc_rejects_invalid_limits(self, key_index: int, kind: str) -> None:
        before = dict(self.storage.values)
        key = self.keys[key_index]
        if kind in ("zero_generations", "zero_deletions"):
            kwargs = (
                {"max_generations": 0}
                if kind == "zero_generations"
                else {"max_deletions": 0}
            )
            with pytest.raises(ValueError):
                self.repository.gc(key, quiescent=True, **kwargs)
        else:
            kwargs = (
                {"max_generations": MAX_SNAPSHOT_GC_GENERATIONS + 1}
                if kind == "generation_cap"
                else {"max_deletions": MAX_SNAPSHOT_GC_DELETIONS + 1}
            )
            with pytest.raises(SnapshotRepositoryError):
                self.repository.gc(key, quiescent=True, **kwargs)
        assert self.storage.values == before

    @rule(key_index=st.integers(0, 1))
    def maintenance_fence_blocks_operations(self, key_index: int) -> None:
        key = self.keys[key_index]
        before = dict(self.storage.values)
        with self.repository._maintenance_lease():
            with pytest.raises(SnapshotRepositoryError):
                self.repository.read(key)
            with pytest.raises(SnapshotRepositoryError):
                self.repository.commit(key, b"fenced")
            with pytest.raises(SnapshotRepositoryError):
                self.repository.gc(key, quiescent=True)
        assert self.storage.values == before

    @rule(key_index=st.integers(0, 1))
    def active_leases_fence_maintenance(self, key_index: int) -> None:
        key = self.keys[key_index]
        before = dict(self.storage.values)
        with self.repository._commit_lease():
            with pytest.raises(SnapshotRepositoryError):
                self.repository.gc(key, quiescent=True)
        with self.repository._reader_lease():
            with pytest.raises(SnapshotRepositoryError):
                self.repository.gc(key, quiescent=True)
        assert self.storage.values == before

    @invariant()
    def matches_reference_model(self) -> None:
        for key_index, key in enumerate(self.keys):
            self._assert_read(self.repository, key_index)
            model = self.model[key]
            prefix = self._chunk_prefix(key)
            stored_chunks = sum(
                1 for stored_key in self.storage.values if stored_key.startswith(prefix)
            )
            assert stored_chunks == (model["current_chunks"] + model["old_chunks"])
        assert self.storage.delete_mode == "normal"
        assert self.repository._active_readers == 0
        assert self.repository._active_commits == 0
        assert self.repository._maintenance_active is False
        assert self.repository._maintenance_owner is None
        assert not self.repository._reader_threads
        assert not self.repository._commit_threads


def test_snapshot_repository_state_machine() -> None:
    run_state_machine_as_test(_SnapshotRepositoryMachine, settings=_STATE_SETTINGS)
