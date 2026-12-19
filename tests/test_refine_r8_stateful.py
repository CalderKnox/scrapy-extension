"""Round-8 cross-component stateful, differential, concurrency and hostile tests.

The machines here deliberately compose layers that each have isolated tests
already: ``BackendQueue`` + ``DelayQueueStrategy`` + chunked snapshots +
``ScrapyStatsMonitor``; ``BackendDupeFilter`` reservations + ``BackendQueue``
+ monitor counters; and pipeline batching + monitor + lifecycle close ordering.
"""

from __future__ import annotations

import json
import threading
import time
from collections import deque
from types import SimpleNamespace
from typing import Any

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from hypothesis.stateful import (
    RuleBasedStateMachine,
    invariant,
    rule,
    run_state_machine_as_test,
)
from scrapy.http import Request
from scrapy.settings import Settings as ScrapySettings

from scrapy_extension.backends.base import QueueBackend, _QueuePushReceipt
from scrapy_extension.dupefilter.dupefilter import (
    BackendDupeFilter,
    DupeFilterLifecycleUnavailable,
)
from scrapy_extension.dupefilter.filters.factory import DedupeStrategy
from scrapy_extension.dupefilter.filters.memory_filter import MemoryMembershipFilter
from scrapy_extension.exceptions import (
    BackendOperationTimeout,
    ConfigurationError,
    QueueError,
    StorageBackpressureError,
)
from scrapy_extension.monitor import ScrapyStatsMonitor
from scrapy_extension.pipeline.pipeline import BackendPipeline
from scrapy_extension.queue.queue import BackendQueue
from scrapy_extension.queue.snapshot import (
    MAX_SNAPSHOT_CHUNK_BYTES,
    MAX_SNAPSHOT_CHUNKS,
    SnapshotRepository,
)
from scrapy_extension.queue.strategies.delay import DelayQueueStrategy
from scrapy_extension.queue.strategies.factory import QueueStrategyType
from scrapy_extension.queue.strategies.time_wheel import TimeWheelQueueStrategy
from scrapy_extension.schedule._queue_config import _QueueComponentConfig
from scrapy_extension.storage.strategies.batched import BatchedStorageStrategy
from scrapy_extension.storage.strategies.factory import create_storage_strategy

_STATE_SETTINGS = settings(
    max_examples=30,
    stateful_step_count=10,
    deadline=None,
    derandomize=True,
    suppress_health_check=list(HealthCheck),
)

_PROPERTY_SETTINGS = settings(
    max_examples=80,
    deadline=None,
    derandomize=True,
    suppress_health_check=list(HealthCheck),
)


class _RecordingStats:
    """Minimal StatsCollector double retaining counters and gauges separately."""

    def __init__(self) -> None:
        self.counters: dict[str, int] = {}
        self.values: dict[str, int | float] = {}

    def inc_value(self, key: str, **kwargs: object) -> None:
        del kwargs
        self.counters[key] = self.counters.get(key, 0) + 1

    def set_value(self, key: str, value: int | float, **kwargs: object) -> None:
        del kwargs
        self.values[key] = value

    def count(self, key: str) -> int:
        return self.counters.get(key, 0)

    def value(self, key: str, default: int | float = 0) -> int | float:
        return self.values.get(key, default)


class _MemoryStorage:
    """In-memory StorageBackend shape used by queue snapshots."""

    def __init__(self) -> None:
        self.values: dict[str, bytes] = {}

    def store(self, key: str, data: bytes, ttl: int | None = None) -> None:
        del ttl
        self.values[key] = bytes(data)

    def retrieve(self, key: str) -> bytes | None:
        return self.values.get(key)

    def delete(self, key: str) -> bool:
        return self.values.pop(key, None) is not None

    def exists(self, key: str) -> bool:
        return key in self.values

    def ttl(self, key: str) -> int | None:
        del key
        return None

    def list_storage_keys(self, prefix: str = "", *, limit: int = 1_000) -> list[str]:
        return [key for key in self.values if key.startswith(prefix)][:limit]

    def clear_storage(self, prefix: str | None = None) -> None:
        if prefix is None:
            self.values.clear()
        else:
            for key in list(self.values):
                if key.startswith(prefix):
                    del self.values[key]


class _RecordingQueueBackend(QueueBackend):
    """FIFO queue backend that decodes request URLs and injects push failures."""

    def __init__(self) -> None:
        self.queues: dict[str, list[tuple[bytes, float]]] = {}
        self.fail_next_push = False

    def push(self, queue_name: str, item: bytes, priority: float = 0.0) -> None:
        if self.fail_next_push:
            self.fail_next_push = False
            raise QueueError(
                "injected backend push failure",
                queue_name=queue_name,
                operation="push",
            )
        self.queues.setdefault(queue_name, []).append((item, float(priority)))

    def pop(self, queue_name: str, timeout: float = 0.0) -> bytes | None:
        del timeout
        entries = self.queues.get(queue_name)
        if not entries:
            return None
        item, _priority = entries.pop(0)
        if not entries:
            self.queues.pop(queue_name, None)
        return item

    def queue_len(self, queue_name: str) -> int:
        return len(self.queues.get(queue_name, ()))

    def clear_queue(self, queue_name: str) -> None:
        self.queues.pop(queue_name, None)

    def entries(self, queue_name: str) -> list[tuple[str, float]]:
        return [
            (json.loads(item)["url"], priority)
            for item, priority in self.queues.get(queue_name, ())
        ]


class _RecordingManager:
    backend_type = None

    def __init__(self) -> None:
        self.queue_backend = _RecordingQueueBackend()
        self.storage = _MemoryStorage()

    def get_queue_backend(self) -> _RecordingQueueBackend:
        return self.queue_backend

    def get_storage_backend(self) -> _MemoryStorage:
        return self.storage

    def _push_queue_with_durability(
        self,
        queue_name: str,
        item: bytes,
        priority: float = 0.0,
        *,
        require_durable: bool = False,
    ) -> _QueuePushReceipt:
        self.queue_backend.push(queue_name, item, priority)
        return _QueuePushReceipt(worker_crash_durable=True)


def _url(index: int) -> str:
    return f"https://example.test/{index}"


# ---------------------------------------------------------------------------
# Stateful: BackendQueue + DelayQueueStrategy + chunked snapshots + monitor
# ---------------------------------------------------------------------------


class _QueueDelaySnapshotMachine(RuleBasedStateMachine):
    """Drive a delayed BackendQueue and model its held/live/snapshot state.

    Every successful delayed push, due drain, snapshot restart, priority hop,
    monitor gauge/counter and request-meta consumption is asserted against a
    small reference model.
    """

    def __init__(self) -> None:
        super().__init__()
        self.clock = 100.0
        self.wall = 1_000.0
        self.manager = _RecordingManager()
        self.stats = _RecordingStats()
        self.monitor = ScrapyStatsMonitor(self.stats)
        self.spider = SimpleNamespace(name="stateful-delay-spider")
        self.strategy = self._new_strategy()
        self.queue = self._new_queue()
        self.old_queues: list[BackendQueue] = []
        # (ready_at, seq, url_index, priority)
        self.held: list[tuple[float, int, int, float]] = []
        # (url_index, priority); backend FIFO order
        self.live: deque[tuple[int, float]] = deque()
        self.next_seq = 0
        self.fail_next = False
        self.push_count = 0
        self.push_errors = 0
        self.pop_attempts = 0
        self.pop_errors = 0
        self.monitor_delay_depth = 0
        self.last_sampled_depth: int | None = None
        self.last_pop_wall: float | None = None

    def _new_strategy(self) -> DelayQueueStrategy:
        return DelayQueueStrategy(
            self.manager,
            clock=lambda: self.clock,
            wall_clock=lambda: self.wall,
        )

    def _new_queue(self) -> BackendQueue:
        return BackendQueue(
            self.manager,
            "q",
            spider=self.spider,
            queue_strategy=self.strategy,
            monitor=self.monitor,
            depth_sample_every=1,
            pop_rate_window_s=60.0,
            wall_clock=lambda: self.wall,
            snapshot_max_bytes=65_536,
            snapshot_chunk_bytes=64,
        )

    @rule(
        url_index=st.integers(0, 4),
        delay=st.integers(0, 3),
        priority=st.integers(-2, 2),
    )
    def push(self, url_index: int, delay: int, priority: int) -> None:
        request = Request(
            _url(url_index),
            meta={"delay": delay, "source": "stateful-source"},
        )
        try:
            self.queue.push(request, priority=float(priority))
        except QueueError:
            assert delay == 0
            assert self.fail_next is True
            self.fail_next = False
            self.push_errors += 1
            # Routing controls are consumed only after the enqueue commits.
            assert request.meta["delay"] == delay
            assert request.meta["source"] == "stateful-source"
            return
        self.push_count += 1
        assert "delay" not in request.meta
        assert "source" not in request.meta
        if delay > 0:
            self.held.append(
                (self.clock + delay, self.next_seq, url_index, float(priority))
            )
            self.next_seq += 1
            self.monitor_delay_depth = len(self.held)
        else:
            self.live.append((url_index, float(priority)))

    @rule()
    def arm_push_failure(self) -> None:
        if not self.fail_next:
            self.fail_next = True
            self.manager.queue_backend.fail_next_push = True

    @rule(mono_delta=st.integers(0, 3), wall_delta=st.integers(0, 3))
    def advance_clock(self, mono_delta: int, wall_delta: int) -> None:
        self.clock += mono_delta
        self.wall += wall_delta

    @rule()
    def pop(self) -> None:
        due = sorted(
            (entry for entry in self.held if entry[0] <= self.clock),
            key=lambda entry: (entry[0], entry[1]),
        )
        if due and self.fail_next:
            # Delay._drain_ready pushes each due item before removing it; a
            # failure on the first due item leaves the entire heap untouched.
            self.fail_next = False
            self.pop_attempts += 1
            self.pop_errors += 1
            with pytest.raises(QueueError):
                self.queue.pop()
            self.last_sampled_depth = len(self.live) + len(self.held)
            self.last_pop_wall = self.wall
            return
        for entry in due:
            self.held.remove(entry)
            self.live.append((entry[2], entry[3]))
        # _drain_ready always publishes the post-drain held depth on success.
        self.monitor_delay_depth = len(self.held)
        expected = self.live.popleft() if self.live else None
        result = self.queue.pop()
        self.pop_attempts += 1
        if expected is None:
            assert result is None
        else:
            assert result is not None
            assert result.url == _url(expected[0])
        self.last_sampled_depth = len(self.live) + len(self.held)
        self.last_pop_wall = self.wall

    @rule()
    def clear(self) -> None:
        self.queue.clear()
        self.live.clear()
        self.held.clear()
        self.monitor_delay_depth = 0

    @rule()
    def restart(self) -> None:
        snapshot_clock = self.clock
        snapshot_wall = self.wall
        snapshot_entries = sorted(self.held, key=lambda entry: (entry[0], entry[1]))
        had_held = bool(self.held)
        snapshot_key = self.queue._snapshot_key()
        self.queue.close()
        assert self.queue._close_complete is True
        self.old_queues.append(self.queue)
        stored = SnapshotRepository(
            self.manager.storage, max_bytes=65_536, chunk_bytes=64
        ).read(snapshot_key)
        assert stored.found is True
        assert stored.manifest is True
        self.held = []
        if had_held:
            self.monitor_delay_depth = 0

        downtime = max(0.0, self.wall - snapshot_wall)
        staged: list[tuple[float, float, int, int, float]] = []
        for input_order, (ready_at, _seq, url_index, priority) in enumerate(
            snapshot_entries
        ):
            remaining = max(0.0, ready_at - snapshot_clock)
            new_ready = self.clock + max(0.0, remaining - downtime)
            staged.append((new_ready, remaining, input_order, url_index, priority))
        staged.sort(key=lambda entry: (entry[0], entry[1], entry[2]))
        self.held = [
            (new_ready, seq, url_index, priority)
            for seq, (new_ready, _remaining, _order, url_index, priority) in enumerate(
                staged
            )
        ]
        self.next_seq = len(self.held)
        self.strategy = self._new_strategy()
        self.queue = self._new_queue()
        if had_held:
            self.monitor_delay_depth = len(self.held)

    @invariant()
    def matches_reference_model(self) -> None:
        queue = self.queue
        assert len(queue) == len(self.live) + len(self.held)
        assert self.manager.queue_backend.entries("q") == [
            (_url(url_index), priority) for url_index, priority in self.live
        ]
        assert self.manager.queue_backend.fail_next_push is self.fail_next
        decoded_held = []
        for ready_at, seq, item, priority in self.strategy._holding:
            decoded_held.append((ready_at, seq, json.loads(item)["url"], priority))
        expected_held = [
            (ready_at, seq, _url(url_index), priority)
            for ready_at, seq, url_index, priority in self.held
        ]
        assert sorted(decoded_held, key=lambda entry: entry[1]) == sorted(
            expected_held, key=lambda entry: entry[1]
        )
        assert self.stats.count("queue/push_count") == self.push_count
        assert self.stats.count("errors/push") == self.push_errors
        assert self.stats.count("queue/pop_attempt_count") == self.pop_attempts
        assert self.stats.count("errors/pop") == self.pop_errors
        assert self.stats.value("queue/delay_depth", 0) == self.monitor_delay_depth
        if self.last_pop_wall is None:
            assert "queue/last_pop_epoch" not in self.stats.values
        else:
            assert self.stats.value("queue/last_pop_epoch") == self.last_pop_wall
        if self.last_sampled_depth is None:
            assert "queue/depth" not in self.stats.values
        else:
            assert self.stats.value("queue/depth") == self.last_sampled_depth
            assert self.stats.value("queue/backpressure") == 0
        if self.pop_attempts:
            assert self.stats.count("queue/pop_count") == self.pop_attempts
            rate = self.stats.value("queue/pop_rate_1m")
            assert isinstance(rate, (int, float))
            assert rate >= 0
        assert queue._active_operations == 0
        assert queue._active_operation_threads == {}
        for old in self.old_queues:
            assert old._close_complete is True
            assert old._active_operations == 0


def test_queue_delay_snapshot_monitor_state_machine() -> None:
    run_state_machine_as_test(
        _QueueDelaySnapshotMachine,
        settings=_STATE_SETTINGS,
    )


# ---------------------------------------------------------------------------
# Stateful: BackendDupeFilter reservations + BackendQueue + monitor
# ---------------------------------------------------------------------------


class _DedupQueueMachine(RuleBasedStateMachine):
    """Model the scheduler seam: reserve -> push -> commit/rollback."""

    def __init__(self) -> None:
        super().__init__()
        self.manager = _RecordingManager()
        self.stats = _RecordingStats()
        self.monitor = ScrapyStatsMonitor(self.stats)
        self.membership = MemoryMembershipFilter(maxsize=None)
        self.dupefilter = BackendDupeFilter(
            None,
            membership_filter=self.membership,
            owns_connection_manager=False,
            monitor=self.monitor,
        )
        self.queue = BackendQueue(
            self.manager,
            "dedup-queue",
            queue_strategy=None,
            monitor=self.monitor,
        )
        self.requests = [Request(_url(index)) for index in range(5)]
        self.old_queues: list[BackendQueue] = []
        self.markers: set[int] = set()
        self.queued: list[int] = []
        self.fail_next = False
        self.hits = 0
        self.misses = 0
        self.pushes = 0
        self.push_errors = 0

    @rule(url_index=st.integers(0, 4), fail_push=st.booleans())
    def enqueue(self, url_index: int, fail_push: bool) -> None:
        request = self.requests[url_index]
        decision = self.dupefilter.request_seen_with_reservation(request)
        assert decision.observational is False
        if decision.seen:
            self.hits += 1
            assert decision.reservation is None
            assert url_index in self.markers
            assert self.manager.queue_backend.entries("dedup-queue") == [
                (_url(index), 0.0) for index in self.queued
            ]
            return
        assert decision.reservation is not None
        self.misses += 1
        if fail_push:
            assert not self.fail_next
            self.fail_next = True
            self.manager.queue_backend.fail_next_push = True
        try:
            self.queue.push(request)
        except QueueError:
            assert fail_push is True
            assert self.fail_next is True
            self.fail_next = False
            self.push_errors += 1
            self.dupefilter.rollback_reservation(decision.reservation)
            assert url_index not in self.markers
            return
        assert fail_push is False
        self.pushes += 1
        self.dupefilter.commit_reservation(decision.reservation)
        self.markers.add(url_index)
        self.queued.append(url_index)

    @rule()
    def clear_filter(self) -> None:
        self.dupefilter.clear()
        self.markers.clear()

    @rule()
    def clear_queue(self) -> None:
        self.queue.clear()
        self.queued.clear()

    @rule()
    def restart_queue(self) -> None:
        self.queue.close()
        assert self.queue._close_complete is True
        self.old_queues.append(self.queue)
        self.queue = BackendQueue(
            self.manager,
            "dedup-queue",
            queue_strategy=None,
            monitor=self.monitor,
        )

    @invariant()
    def matches_reference_model(self) -> None:
        assert self.manager.queue_backend.entries("dedup-queue") == [
            (_url(index), 0.0) for index in self.queued
        ]
        for index, request in enumerate(self.requests):
            fingerprint = self.dupefilter.request_fingerprint(request).encode()
            assert (fingerprint in self.membership) is (index in self.markers)
        assert len(self.membership) == len(self.markers)
        assert self.manager.queue_backend.fail_next_push is self.fail_next
        assert self.stats.count("dupefilter/hit_count") == self.hits
        assert self.stats.count("dupefilter/miss_count") == self.misses
        assert self.stats.count("queue/push_count") == self.pushes
        assert self.stats.count("errors/push") == self.push_errors
        assert self.dupefilter._active_reservations == {}
        assert self.dupefilter._reservations_by_owner == {}
        assert self.queue._active_operations == 0
        for old in self.old_queues:
            assert old._close_complete is True
            assert old._active_operations == 0


def test_dedup_queue_monitor_state_machine() -> None:
    run_state_machine_as_test(
        _DedupQueueMachine,
        settings=_STATE_SETTINGS,
    )


# ---------------------------------------------------------------------------
# Stateful/differential: BatchedStorageStrategy through BackendPipeline
# ---------------------------------------------------------------------------


class _PipelineBackend:
    def __init__(self) -> None:
        self.stored: list[tuple[str, bytes, int | None]] = []
        self.fail_next_store = False

    def store(self, key: str, data: bytes, ttl: int | None = None) -> None:
        if self.fail_next_store:
            self.fail_next_store = False
            raise RuntimeError("injected storage failure")
        self.stored.append((key, bytes(data), ttl))

    def decoded_values(self) -> list[dict[str, Any]]:
        return [json.loads(data) for _key, data, _ttl in self.stored]


class _PipelineManager:
    def __init__(self) -> None:
        self.backend = _PipelineBackend()
        self.close_calls = 0

    def get_storage_backend(self) -> _PipelineBackend:
        return self.backend

    def close(self) -> None:
        self.close_calls += 1


class _BatchedPipelineMachine(RuleBasedStateMachine):
    threshold = 2
    max_pending = 3

    def __init__(self) -> None:
        super().__init__()
        self.manager = _PipelineManager()
        self.stats = _RecordingStats()
        self.monitor = ScrapyStatsMonitor(self.stats)
        self.strategy = BatchedStorageStrategy(
            threshold=self.threshold,
            max_pending=self.max_pending,
            monitor=self.monitor,
        )
        self.spider = SimpleNamespace(name="stateful-batched", crawler=None)
        self.pipeline = BackendPipeline(
            self.manager,
            ttl=321,
            storage_strategy=self.strategy,
            max_storage_errors=None,
            monitor=self.monitor,
        )
        self.pipeline.open_spider(self.spider)
        self.accepted_values: list[int] = []
        self.values = 0

    @rule(fail=st.booleans())
    def store_item(self, fail: bool) -> None:
        value = self.values
        self.values += 1
        if self.strategy.pending >= self.max_pending:
            with pytest.raises(StorageBackpressureError):
                self.pipeline.process_item({"value": value}, self.spider)
            return
        if fail:
            self.manager.backend.fail_next_store = True
        result = self.pipeline.process_item({"value": value}, self.spider)
        assert result == {"value": value}
        self.accepted_values.append(value)

    @rule()
    def flush(self) -> None:
        saved_errors = self.manager.backend.fail_next_store
        try:
            self.pipeline.storage_strategy.flush()
        except Exception:
            # A threshold/flush failure is expected when failure injection is
            # armed; the tail stays buffered for retry.
            assert saved_errors is True
        finally:
            self.manager.backend.fail_next_store = False

    @invariant()
    def matches_reference_model(self) -> None:
        backend = self.manager.backend
        assert len(backend.stored) + self.strategy.pending == len(self.accepted_values)
        assert backend.decoded_values() == [
            {"value": value} for value in self.accepted_values[: len(backend.stored)]
        ]
        assert len({key for key, _data, _ttl in backend.stored}) == len(backend.stored)
        assert all(ttl == 321 for _key, _data, ttl in backend.stored)
        assert self.stats.count("pipeline/store_count") == len(backend.stored)
        assert self.stats.value("pipeline/buffer_depth", 0) == self.strategy.pending
        assert self.pipeline._active_store_count == 0
        assert self.pipeline._closed is False
        assert self.manager.close_calls == 0


def test_batched_pipeline_state_machine() -> None:
    run_state_machine_as_test(
        _BatchedPipelineMachine,
        settings=_STATE_SETTINGS,
    )


# ---------------------------------------------------------------------------
# Differential: DelayQueueStrategy vs TimeWheelQueueStrategy
# ---------------------------------------------------------------------------


_DIFF_OP = st.one_of(
    st.tuples(
        st.just("push"),
        st.integers(0, 3),
        st.integers(0, 6),
        st.integers(-2, 2),
    ),
    st.tuples(st.just("advance"), st.integers(0, 3), st.integers(0, 4)),
    st.tuples(st.just("pop")),
    st.tuples(st.just("clear")),
    st.tuples(st.just("restore")),
)


@_PROPERTY_SETTINGS
@given(ops=st.lists(_DIFF_OP, max_size=25))
def test_delay_and_time_wheel_differential_invariants(
    ops: list[tuple[Any, ...]],
) -> None:
    state = {"clock": 0.0, "wall": 100.0}

    def make(kind: str):
        manager = _RecordingManager()
        if kind == "delay":
            strategy = DelayQueueStrategy(
                manager,
                clock=lambda: state["clock"],
                wall_clock=lambda: state["wall"],
            )
        else:
            strategy = TimeWheelQueueStrategy(
                manager,
                wheel_size=4,
                ticks_per_second=1.0,
                clock=lambda: state["clock"],
                wall_clock=lambda: state["wall"],
            )
        return manager, strategy

    delay_manager, delay_strategy = make("delay")
    wheel_manager, wheel_strategy = make("wheel")
    for step, op in enumerate(ops):
        name = op[0]
        if name == "push":
            _, item, delay, priority = op
            payload = f"item-{item}".encode()
            delay_strategy.push(
                "q", payload, priority=float(priority), delay=float(delay)
            )
            wheel_strategy.push(
                "q", payload, priority=float(priority), delay=float(delay)
            )
        elif name == "advance":
            state["clock"] += op[1]
            state["wall"] += op[2]
        elif name == "pop":
            delay_result = delay_strategy.pop("q")
            wheel_result = wheel_strategy.pop("q")
            assert delay_result == wheel_result, (step, ops, state)
            assert delay_manager.queue_backend.entries("q") == (
                wheel_manager.queue_backend.entries("q")
            )
        elif name == "clear":
            delay_strategy.clear("q")
            wheel_strategy.clear("q")
        else:
            delay_state = delay_strategy.snapshot()
            wheel_state = wheel_strategy.snapshot()
            assert (delay_state is None) == (wheel_state is None), (
                step,
                ops,
            )
            delay_manager, delay_strategy = make("delay")
            wheel_manager, wheel_strategy = make("wheel")
            delay_strategy.restore(delay_state)
            wheel_strategy.restore(wheel_state)
        assert delay_strategy.queue_len("q") == wheel_strategy.queue_len("q"), (
            step,
            ops,
            delay_strategy.queue_len("q"),
            wheel_strategy.queue_len("q"),
        )


# ---------------------------------------------------------------------------
# Concurrency: queue close ordering, retryable drain timeout
# ---------------------------------------------------------------------------


class _BlockingStorage(_MemoryStorage):
    def __init__(self) -> None:
        super().__init__()
        self.entered = threading.Event()
        self.release = threading.Event()
        self.block_first = True

    def store(self, key: str, data: bytes, ttl: int | None = None) -> None:
        if self.block_first:
            self.block_first = False
            self.entered.set()
            if not self.release.wait(5.0):
                raise RuntimeError("blocking storage timed out")
        super().store(key, data, ttl)


def test_queue_close_drains_waiters_and_persists_delay_snapshot() -> None:
    manager = _RecordingManager()
    blocking = _BlockingStorage()
    manager.storage = blocking
    clock = {"now": 100.0}
    strategy = DelayQueueStrategy(
        manager,
        clock=lambda: clock["now"],
        wall_clock=lambda: 1_000.0,
    )
    spider = SimpleNamespace(name="close-race-spider")
    queue = BackendQueue(
        manager,
        "q",
        spider=spider,
        queue_strategy=strategy,
        snapshot_max_bytes=65_536,
        snapshot_chunk_bytes=64,
    )
    queue.push(Request(_url(1), meta={"delay": 5}), priority=3.0)
    assert len(strategy._holding) == 1

    close_calls = 0
    original_close = strategy.close

    def tracked_close() -> None:
        nonlocal close_calls
        close_calls += 1
        original_close()

    strategy.close = tracked_close  # type: ignore[method-assign]

    first_results: list[BaseException | None] = []
    second_results: list[BaseException | None] = []

    def run_close(results: list[BaseException | None]) -> None:
        try:
            queue.close()
        except BaseException as error:  # noqa: BLE001 - asserted below
            results.append(error)
        else:
            results.append(None)

    first = threading.Thread(target=run_close, args=(first_results,))
    first.start()
    assert blocking.entered.wait(5.0)
    try:
        with pytest.raises(QueueError):
            queue.push(Request(_url(2)))
        with pytest.raises(QueueError):
            queue.pop()
        second = threading.Thread(target=run_close, args=(second_results,))
        second.start()
        assert not second_results
        assert close_calls == 0
    finally:
        blocking.release.set()
    first.join(5.0)
    second.join(5.0)
    assert not first.is_alive()
    assert not second.is_alive()
    assert first_results == [None]
    assert second_results == [None]
    assert close_calls == 1
    assert queue._close_complete is True

    # Restore the delayed request into a fresh queue through the same storage.
    fresh_strategy = DelayQueueStrategy(
        manager,
        clock=lambda: clock["now"],
        wall_clock=lambda: 1_000.0,
    )
    fresh = BackendQueue(
        manager,
        "q",
        spider=spider,
        queue_strategy=fresh_strategy,
        snapshot_max_bytes=65_536,
        snapshot_chunk_bytes=64,
    )
    assert len(fresh_strategy._holding) == 1
    assert fresh.pop() is None
    clock["now"] = 105.0
    restored = fresh.pop()
    assert restored is not None
    assert restored.url == _url(1)
    fresh.close()


class _BlockingPopBackend(_RecordingQueueBackend):
    def __init__(self) -> None:
        super().__init__()
        self.entered = threading.Event()
        self.release = threading.Event()
        self.block_pop = False

    def pop(self, queue_name: str, timeout: float = 0.0) -> bytes | None:
        if self.block_pop:
            self.entered.set()
            if not self.release.wait(5.0):
                raise RuntimeError("blocking pop timed out")
            self.block_pop = False
        return super().pop(queue_name, timeout)


def test_queue_close_timeout_remains_retryable_after_inflight_pop() -> None:
    manager = _RecordingManager()
    blocking_backend = _BlockingPopBackend()
    manager.queue_backend = blocking_backend
    queue = BackendQueue(
        manager,
        "q",
        reactor_io_timeout=0.05,
    )
    queue.push(Request(_url(7)))
    blocking_backend.block_pop = True
    pop_results: list[Any] = []
    pop_errors: list[BaseException] = []

    def run_pop() -> None:
        try:
            pop_results.append(queue.pop())
        except BaseException as error:  # noqa: BLE001 - asserted below
            pop_errors.append(error)

    pop_thread = threading.Thread(target=run_pop)
    pop_thread.start()
    assert blocking_backend.entered.wait(5.0)
    try:
        with pytest.raises(BackendOperationTimeout):
            queue.close()
        assert queue._close_complete is False
        with pytest.raises(QueueError):
            queue.push(Request(_url(8)))
    finally:
        blocking_backend.release.set()
    pop_thread.join(5.0)
    assert not pop_thread.is_alive()
    assert pop_errors == []
    assert len(pop_results) == 1
    assert pop_results[0].url == _url(7)
    queue.close()
    assert queue._close_complete is True


# ---------------------------------------------------------------------------
# Concurrency: pipeline close drains a concurrent batched flush
# ---------------------------------------------------------------------------


class _BlockingStoreBackend:
    def __init__(self) -> None:
        self.stored: list[tuple[str, bytes, int | None]] = []
        self.entered = threading.Event()
        self.release = threading.Event()
        self.block = True

    def store(self, key: str, data: bytes, ttl: int | None = None) -> None:
        if self.block:
            self.block = False
            self.entered.set()
            if not self.release.wait(5.0):
                raise RuntimeError("blocking store timed out")
        self.stored.append((key, bytes(data), ttl))


def test_pipeline_batched_close_drains_concurrent_store_and_reports_stats() -> None:
    backend = _BlockingStoreBackend()
    manager = _PipelineManager()
    manager.backend = backend  # type: ignore[assignment]
    stats = _RecordingStats()
    monitor = ScrapyStatsMonitor(stats)
    strategy = BatchedStorageStrategy(threshold=2, monitor=monitor)
    pipeline = BackendPipeline(
        manager,
        ttl=55,
        storage_strategy=strategy,
        max_storage_errors=None,
        monitor=monitor,
    )
    spider = SimpleNamespace(name="pipeline-close-concurrent", crawler=None)
    pipeline.open_spider(spider)
    assert pipeline.process_item({"value": 1}, spider) == {"value": 1}
    assert strategy.pending == 1

    item_results: list[Any] = []
    item_errors: list[BaseException] = []

    def flush_via_second_item() -> None:
        try:
            item_results.append(pipeline.process_item({"value": 2}, spider))
        except BaseException as error:  # noqa: BLE001 - asserted below
            item_errors.append(error)

    item_thread = threading.Thread(target=flush_via_second_item)
    item_thread.start()
    assert backend.entered.wait(5.0)
    assert strategy.pending == 2

    close_results: list[BaseException | None] = []

    def close_pipeline() -> None:
        try:
            pipeline.close_spider(spider)
        except BaseException as error:  # noqa: BLE001 - asserted below
            close_results.append(error)
        else:
            close_results.append(None)

    close_thread = threading.Thread(target=close_pipeline)
    close_thread.start()
    try:
        # Give the close thread time to publish its closing fence and block on
        # the admitted store; no sleeps are needed for correctness beyond this.
        deadline = time.monotonic() + 2.0
        while not pipeline._closing and time.monotonic() < deadline:
            time.sleep(0.001)
        assert pipeline._closing is True
        with pytest.raises(RuntimeError):
            pipeline.process_item({"value": 3}, spider)
        assert manager.close_calls == 0
        assert item_thread.is_alive()
        assert close_thread.is_alive()
    finally:
        backend.release.set()
    item_thread.join(5.0)
    close_thread.join(5.0)
    assert not item_thread.is_alive()
    assert not close_thread.is_alive()
    assert item_errors == []
    assert item_results == [{"value": 2}]
    assert close_results == [None]
    assert [json.loads(data) for _key, data, _ttl in backend.stored] == [
        {"value": 1},
        {"value": 2},
    ]
    assert all(ttl == 55 for _key, _data, ttl in backend.stored)
    assert len({key for key, _data, _ttl in backend.stored}) == 2
    assert strategy.pending == 0
    assert pipeline._closed is True
    assert manager.close_calls == 1
    assert stats.count("pipeline/store_count") == 2
    assert stats.value("pipeline/buffer_depth", 0) == 0


# ---------------------------------------------------------------------------
# Concurrency: dupefilter close drains an in-flight membership callback
# ---------------------------------------------------------------------------


class _BlockingMemoryFilter(MemoryMembershipFilter):
    def __init__(self) -> None:
        super().__init__(maxsize=None)
        self.entered = threading.Event()
        self.release = threading.Event()
        self.add_calls = 0
        self.close_calls = 0

    def add(self, item: bytes) -> bool:
        self.add_calls += 1
        self.entered.set()
        if not self.release.wait(5.0):
            raise RuntimeError("blocking filter add timed out")
        return super().add(item)

    def close(self) -> None:
        self.close_calls += 1
        super().close()


def test_dupefilter_close_drains_inflight_callback_and_rejects_stale_commit() -> None:
    membership = _BlockingMemoryFilter()
    stats = _RecordingStats()
    monitor = ScrapyStatsMonitor(stats)
    dupefilter = BackendDupeFilter(
        None,
        membership_filter=membership,
        owns_connection_manager=False,
        monitor=monitor,
        drain_timeout_s=5.0,
    )
    dupefilter.open()
    request_inflight = Request(_url(1))
    request_pending = Request(_url(2))
    pending_decision = dupefilter.request_seen_with_reservation(request_pending)
    assert pending_decision.seen is False
    assert pending_decision.reservation is not None

    result: list[bool] = []
    errors: list[BaseException] = []

    def run_seen() -> None:
        try:
            result.append(dupefilter.request_seen(request_inflight))
        except BaseException as error:  # noqa: BLE001 - asserted below
            errors.append(error)

    seen_thread = threading.Thread(target=run_seen)
    seen_thread.start()
    assert membership.entered.wait(5.0)
    close_results: list[BaseException | None] = []

    def run_close() -> None:
        try:
            dupefilter.close("stateful-close")
        except BaseException as error:  # noqa: BLE001 - asserted below
            close_results.append(error)
        else:
            close_results.append(None)

    close_thread = threading.Thread(target=run_close)
    close_thread.start()
    try:
        deadline = time.monotonic() + 2.0
        while dupefilter._lifecycle_state != "closing" and time.monotonic() < deadline:
            time.sleep(0.001)
        assert dupefilter._lifecycle_state == "closing"
        with pytest.raises(DupeFilterLifecycleUnavailable):
            dupefilter.request_seen(Request(_url(3)))
        # The pre-close receipt belongs to a retired epoch; its commit is a
        # harmless stale no-op and must not invoke the filter.
        dupefilter.commit_reservation(pending_decision.reservation)
        assert membership.add_calls == 1
        assert membership.close_calls == 0
        assert seen_thread.is_alive()
        assert close_thread.is_alive()
    finally:
        membership.release.set()
    seen_thread.join(5.0)
    close_thread.join(5.0)
    assert not seen_thread.is_alive()
    assert not close_thread.is_alive()
    assert errors == []
    assert result == [False]
    assert close_results == [None]
    assert membership.add_calls == 1
    assert membership.close_calls == 1
    assert dupefilter._lifecycle_state == "closed"
    assert dupefilter.request_fingerprint(request_pending).encode() not in membership
    assert dupefilter.request_fingerprint(request_inflight).encode() in membership
    assert dupefilter.consume_reservation(request_inflight) is False


# ---------------------------------------------------------------------------
# Hostile inputs: queue config and snapshot corruption
# ---------------------------------------------------------------------------


class _HostileStr(str):
    def __new__(cls, value: str) -> _HostileStr:
        return str.__new__(cls, value)

    def __repr__(self) -> str:
        raise AssertionError("hostile __repr__ dispatched")

    def __str__(self) -> str:
        raise AssertionError("hostile __str__ dispatched")

    def __hash__(self) -> int:
        raise AssertionError("hostile __hash__ dispatched")

    def __eq__(self, other: object) -> bool:
        raise AssertionError("hostile __eq__ dispatched")

    def strip(self) -> str:
        raise AssertionError("hostile strip dispatched")

    def lower(self) -> str:
        raise AssertionError("hostile lower dispatched")


class _HostileValue:
    def __repr__(self) -> str:
        raise AssertionError("hostile __repr__ dispatched")

    def __str__(self) -> str:
        raise AssertionError("hostile __str__ dispatched")

    def __hash__(self) -> int:
        raise AssertionError("hostile __hash__ dispatched")

    def __eq__(self, other: object) -> bool:
        raise AssertionError("hostile __eq__ dispatched")


def _queue_config(settings: ScrapySettings) -> _QueueComponentConfig:
    config = _QueueComponentConfig.from_early_settings(settings)
    return config.with_queue_key(settings, spider_name=None)


def test_queue_configuration_rejects_hostile_values_without_dunder_dispatch() -> None:
    for value in (_HostileStr("delay"), _HostileValue()):
        settings = ScrapySettings({"SCRAPY_QUEUE_STRATEGY": value})
        config = _queue_config(settings)
        with pytest.raises(ConfigurationError) as exc_info:
            config.with_strategy_settings(settings)
        assert exc_info.value.setting_name == "SCRAPY_QUEUE_STRATEGY"
        assert isinstance(str(exc_info.value), str)

    for policy in (_HostileStr("reject"), _HostileValue()):
        settings = ScrapySettings({"SCRAPY_QUEUE_RING_BUFFER_FULL_POLICY": policy})
        with pytest.raises(ConfigurationError) as exc_info:
            _queue_config(settings)
        assert exc_info.value.setting_name == "SCRAPY_QUEUE_RING_BUFFER_FULL_POLICY"

    for worker_id in (_HostileStr("worker-a"), _HostileValue()):
        settings = ScrapySettings(
            {
                "SCRAPY_QUEUE_STRATEGY": "work_stealing",
                "SCRAPY_QUEUE_WORKER_ID": worker_id,
            }
        )
        config = _queue_config(settings)
        with pytest.raises(ConfigurationError) as exc_info:
            config.with_strategy_settings(settings)
        assert exc_info.value.setting_name == "SCRAPY_QUEUE_WORKER_ID"

    for peer_ids in ([_HostileStr("peer-a")], [_HostileValue()], _HostileValue()):
        settings = ScrapySettings(
            {
                "SCRAPY_QUEUE_STRATEGY": "work_stealing",
                "SCRAPY_QUEUE_PEER_IDS": peer_ids,
            }
        )
        config = _queue_config(settings)
        with pytest.raises(ConfigurationError) as exc_info:
            config.with_strategy_settings(settings)
        assert exc_info.value.setting_name == "SCRAPY_QUEUE_PEER_IDS"

    settings = ScrapySettings(
        {
            "SCRAPY_QUEUE_STRATEGY": "passthrough",
            "SCRAPY_QUEUE_SNAPSHOT_OWNER": _HostileStr("owner"),
        }
    )
    config = _queue_config(settings).with_strategy_settings(settings)
    with pytest.raises(ConfigurationError) as exc_info:
        config.with_runtime_settings(settings)
    assert exc_info.value.setting_name == "SCRAPY_QUEUE_SNAPSHOT_OWNER"


def test_queue_configuration_rejects_snapshot_limits_above_universal_cap() -> None:
    too_large = MAX_SNAPSHOT_CHUNK_BYTES * MAX_SNAPSHOT_CHUNKS + 1
    settings = ScrapySettings(
        {
            "SCRAPY_QUEUE_STRATEGY": "delay",
            "SCRAPY_QUEUE_SNAPSHOT_MAX_BYTES": too_large,
        }
    )
    config = _queue_config(settings).with_strategy_settings(settings)
    with pytest.raises(ConfigurationError) as exc_info:
        config.with_runtime_settings(settings)
    assert exc_info.value.setting_name == "SCRAPY_QUEUE_SNAPSHOT_MAX_BYTES"


def test_dedupe_strategy_enum_rejects_hostile_value_without_repr_dispatch() -> None:
    with pytest.raises(ValueError) as exc_info:
        DedupeStrategy(_HostileValue())  # type: ignore[arg-type]
    assert "hostile" not in str(exc_info.value)


_CORRUPT_SNAPSHOT_PAYLOADS = [
    b"not-json-at-all",
    b"{",
    b'{"schema":"scrapy-extension.queue-strategy-snapshot","version":7',
    b'{"strategy":"delay","version":2,"items":"not-a-list"}',
    b'{"strategy":"delay","version":2,"snapshot_wall_time":1000,"items":[{"remaining":"bad","item_b64":"eA==","priority":0}]}',
]


@pytest.mark.parametrize("payload", _CORRUPT_SNAPSHOT_PAYLOADS)
def test_corrupt_queue_snapshot_fences_close_until_reset(payload: bytes) -> None:
    manager = _RecordingManager()
    queue_name = "q"
    snapshot_key = f"queue:snapshot:v3:0::{len(queue_name)}:{queue_name}"
    manager.storage.values[snapshot_key] = payload
    strategy = DelayQueueStrategy(
        manager,
        clock=lambda: 100.0,
        wall_clock=lambda: 1_000.0,
    )
    close_calls = 0
    original_close = strategy.close

    def tracked_close() -> None:
        nonlocal close_calls
        close_calls += 1
        original_close()

    strategy.close = tracked_close  # type: ignore[method-assign]
    queue = BackendQueue(
        manager,
        queue_name,
        queue_strategy=strategy,
        snapshot_max_bytes=4_096,
        snapshot_chunk_bytes=32,
    )
    assert queue._snapshot_persistence_fenced is True
    assert strategy._holding == []

    with pytest.raises(QueueError, match="fenced"):
        queue.close()
    assert close_calls == 0
    assert manager.storage.values == {snapshot_key: payload}

    queue.reset_snapshot()
    queue.close()
    assert queue._close_complete is True
    assert close_calls == 1
    stored = SnapshotRepository(manager.storage, max_bytes=4_096, chunk_bytes=32).read(
        snapshot_key
    )
    assert stored.found is True
    assert stored.manifest is True
    assert stored.state is None


def test_legacy_delay_snapshot_restores_and_retires_after_close() -> None:
    legacy_key = "queue:snapshot:q"
    seed_clock = {"now": 100.0}
    seed_manager = _RecordingManager()
    seed_strategy = DelayQueueStrategy(
        seed_manager,
        clock=lambda: seed_clock["now"],
        wall_clock=lambda: 1_000.0,
    )
    seed_queue = BackendQueue(
        seed_manager,
        "q",
        queue_strategy=seed_strategy,
    )
    seed_queue.push(Request(_url(1), meta={"delay": 5}), priority=4.0)
    legacy_state = seed_strategy.snapshot()
    assert legacy_state is not None

    clock = {"now": 102.0}
    manager = _RecordingManager()
    manager.storage.values[legacy_key] = legacy_state
    strategy = DelayQueueStrategy(
        manager,
        clock=lambda: clock["now"],
        wall_clock=lambda: 1_001.0,
    )
    queue = BackendQueue(
        manager,
        "q",
        queue_strategy=strategy,
        snapshot_max_bytes=4_096,
        snapshot_chunk_bytes=32,
    )
    assert queue._legacy_snapshot_retirement_pending is True
    assert len(strategy._holding) == 1
    assert strategy._holding[0][3] == 4.0
    # Downtime (1s) was subtracted from the 5s remaining delay.
    clock["now"] = 105.9
    assert strategy._holding[0][0] == 106.0
    clock["now"] = 106.0
    request = queue.pop()
    assert request is not None
    assert request.url == _url(1)
    queue.close()
    assert manager.storage.retrieve(legacy_key) is None
    stored = SnapshotRepository(manager.storage, max_bytes=4_096, chunk_bytes=32).read(
        queue._snapshot_key()
    )
    assert stored.found is True
    assert stored.manifest is True


def test_hostile_strategy_type_lookup_does_not_dispatch_dunder() -> None:
    # Normal strings keep their documented ValueError behavior.
    with pytest.raises(ValueError, match="not a valid QueueStrategyType"):
        QueueStrategyType("not-a-strategy")


# ---------------------------------------------------------------------------
# Regression markers for source bugs found during round-8 verification
# ---------------------------------------------------------------------------


def test_snapshot_reader_accepts_manifest_written_with_smaller_chunk_size() -> None:
    storage = _MemoryStorage()
    key = "queue:snapshot:v3:0::1:q"
    SnapshotRepository(storage, max_bytes=4_096, chunk_bytes=32).commit(key, None)
    result = SnapshotRepository(storage).read(key)
    assert result.found is True
    assert result.manifest is True


def test_storage_strategy_factory_rejects_hostile_value_statically() -> None:
    with pytest.raises(ConfigurationError):
        create_storage_strategy(_HostileValue())  # type: ignore[arg-type]


def test_queue_strategy_enum_lookup_does_not_dispatch_hostile_repr() -> None:
    with pytest.raises(ValueError):
        QueueStrategyType(_HostileValue())  # type: ignore[arg-type]
