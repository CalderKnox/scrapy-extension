"""Round-8 refinement tests for queue strategies and name helpers."""

from __future__ import annotations

import base64
import json
import logging
import sys
import threading
import time
from collections import OrderedDict, deque
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

import scrapy_extension.queue.strategies._names as names_module
import scrapy_extension.queue.strategies.ring_buffer as ring_buffer_module
import scrapy_extension.queue.strategies.round_robin as round_robin_module
from scrapy_extension.exceptions import ConfigurationError
from scrapy_extension.queue.strategies._names import (
    physical_strategy_queue_name,
    strategy_queue_name,
)
from scrapy_extension.queue.strategies.base import QueueStrategyRestoreError
from scrapy_extension.queue.strategies.factory import (
    QueueStrategyType,
    build_queue_strategy,
)
from scrapy_extension.queue.strategies.priority import PriorityQueueStrategy
from scrapy_extension.queue.strategies.ring_buffer import RingBufferQueueStrategy
from scrapy_extension.queue.strategies.round_robin import RoundRobinQueueStrategy
from scrapy_extension.queue.strategies.throttle import ThrottleQueueStrategy
from scrapy_extension.queue.strategies.work_stealing import WorkStealingQueueStrategy

_MARKER = "round8-hostile-marker-do-not-echo"


class _HostileRepr:
    def __repr__(self) -> str:
        raise RuntimeError(_MARKER)


class _ExplodingFloat(float):
    def __float__(self) -> float:
        raise RuntimeError(_MARKER)


class _ExplodingInt(int):
    def __float__(self) -> float:
        raise RuntimeError(_MARKER)

    def __rsub__(self, other: object) -> object:
        del other
        raise RuntimeError(_MARKER)


class _StringSubclass(str):
    pass


def _manager(*, backend_type: str | None = None) -> tuple[MagicMock, MagicMock]:
    manager = MagicMock(name="ConnectionManager")
    if backend_type is not None:
        manager.backend_type = backend_type
    backend = MagicMock(name="QueueBackend")
    backend.pop.return_value = None
    backend.pop_with_ack.return_value = (None, None)
    manager.get_queue_backend.return_value = backend
    return manager, backend


_UNSET = object()


def _ring_state(
    items: list[str],
    *,
    capacity: object = _UNSET,
    dropped: int = 0,
) -> bytes:
    payload: dict[str, object] = {
        "version": 1,
        "strategy": "ring_buffer",
        "items": items,
        "dropped": dropped,
    }
    if capacity is not _UNSET:
        payload["capacity"] = capacity
    return json.dumps(payload).encode("utf-8")


# ---------------------------------------------------------------------------
# Priority
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "levels_factory",
    [
        lambda: True,
        lambda: 1.5,
        lambda: 0,
        lambda: -1,
        lambda: 257,
        lambda: 10**10000,
    ],
    ids=["bool", "float", "zero", "negative", "too-many", "huge-int"],
)
def test_priority_levels_rejects_invalid_values_without_echoing(
    levels_factory,
) -> None:
    levels = levels_factory()
    manager, _backend = _manager()
    with pytest.raises(ValueError, match="levels must be an integer") as raised:
        PriorityQueueStrategy(manager, levels=levels)
    assert "got <" in str(raised.value)


@pytest.mark.parametrize(
    "priority_factory",
    [
        lambda: _ExplodingFloat(1.0),
        lambda: _ExplodingInt(5),
        lambda: 10**10000,
    ],
    ids=["exploding-float", "exploding-int", "huge-int"],
)
def test_priority_rejects_hostile_numeric_subclasses_and_huge_ints(
    priority_factory,
) -> None:
    priority = priority_factory()
    manager, backend = _manager(backend_type="redis")
    strategy = PriorityQueueStrategy(manager, levels=3)

    with pytest.raises(ValueError, match="priority must be finite") as raised:
        strategy.push("jobs", b"item", priority=priority)

    assert _MARKER not in str(raised.value)
    backend.push.assert_not_called()


def test_priority_rejects_non_string_queue_name_before_backend_access() -> None:
    manager, _backend = _manager(backend_type="redis")
    strategy = PriorityQueueStrategy(manager, levels=3)
    manager.reset_mock()

    with pytest.raises(ValueError, match="queue_name must be a string"):
        strategy.queue_len(["not", "a", "name"])  # type: ignore[arg-type]

    manager.get_queue_backend.assert_not_called()


# ---------------------------------------------------------------------------
# Work-stealing validation
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("peer_ids", [None, 42, 3.5, object()])
def test_work_stealing_rejects_non_iterable_peer_ids(
    peer_ids: object,
) -> None:
    manager, _backend = _manager(backend_type="redis")
    with pytest.raises(ValueError, match="peer_ids must be an iterable"):
        WorkStealingQueueStrategy(
            manager,
            worker_id="w1",
            peer_ids=peer_ids,  # type: ignore[arg-type]
        )


class _ExplodingIterable:
    def __iter__(self):  # type: ignore[no-untyped-def]
        raise RuntimeError(_MARKER)


def test_work_stealing_wraps_hostile_peer_iterable_failure() -> None:
    manager, _backend = _manager(backend_type="redis")
    with pytest.raises(ValueError, match="peer_ids must be an iterable") as raised:
        WorkStealingQueueStrategy(
            manager,
            worker_id="w1",
            peer_ids=_ExplodingIterable(),  # type: ignore[arg-type]
        )
    assert _MARKER not in str(raised.value)


def test_work_stealing_invalid_peer_and_timeout_do_not_echo_hostile_values() -> None:
    manager, _backend = _manager(backend_type="redis")
    with pytest.raises(ValueError, match="peer_ids") as peer_error:
        WorkStealingQueueStrategy(
            manager,
            worker_id="w1",
            peer_ids=(_HostileRepr(),),  # type: ignore[arg-type]
        )
    assert _MARKER not in str(peer_error.value)

    with pytest.raises(ValueError, match="steal_timeout") as timeout_error:
        WorkStealingQueueStrategy(
            manager,
            worker_id="w1",
            steal_timeout=_HostileRepr(),  # type: ignore[arg-type]
        )
    assert _MARKER not in str(timeout_error.value)

    with pytest.raises(ValueError, match="worker_id") as worker_error:
        WorkStealingQueueStrategy(
            manager,
            worker_id=f"{_MARKER}/bad",
        )
    assert _MARKER not in str(worker_error.value)

    with pytest.raises(ValueError, match="peer") as peer_name_error:
        WorkStealingQueueStrategy(
            manager,
            worker_id="w1",
            peer_ids=(f"{_MARKER}/bad",),
        )
    assert _MARKER not in str(peer_name_error.value)


def test_work_stealing_accepts_peer_generators_and_deduplicates() -> None:
    manager, _backend = _manager(backend_type="redis")
    strategy = WorkStealingQueueStrategy(
        manager,
        worker_id="w1",
        peer_ids=(peer for peer in ("w1", "w2", "w2", "w3")),  # type: ignore[arg-type]
    )
    assert strategy._peer_ids == ("w2", "w3")


def test_work_stealing_rejects_non_string_queue_name_before_backend_access() -> None:
    manager, backend = _manager(backend_type="redis")
    strategy = WorkStealingQueueStrategy(manager, worker_id="w1")

    with pytest.raises(ValueError, match="queue_name must be a string"):
        strategy.push(["not-a-name"], b"item")  # type: ignore[arg-type]

    manager.get_queue_backend.assert_not_called()
    backend.push.assert_not_called()


# ---------------------------------------------------------------------------
# Ring buffer
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "capacity_factory",
    [
        lambda: True,
        lambda: 1.5,
        lambda: 0,
        lambda: -1,
        lambda: 10**10000,
        lambda: sys.maxsize + 1,
    ],
    ids=["bool", "float", "zero", "negative", "huge-int", "above-maxsize"],
)
def test_ring_buffer_rejects_invalid_capacity_without_echoing(
    capacity_factory,
) -> None:
    capacity = capacity_factory()
    manager, _backend = _manager()
    with pytest.raises(ValueError, match="capacity must") as raised:
        RingBufferQueueStrategy(manager, capacity=capacity)
    assert "got <" in str(raised.value)


def test_ring_buffer_rejects_hostile_full_policy_without_echoing() -> None:
    manager, _backend = _manager()
    with pytest.raises(ValueError, match="full_policy must be one of") as raised:
        RingBufferQueueStrategy(
            manager,
            full_policy=_HostileRepr(),  # type: ignore[arg-type]
        )
    assert _MARKER not in str(raised.value)

    with pytest.raises(ValueError, match="full_policy must be one of"):
        RingBufferQueueStrategy(
            manager,
            full_policy=_StringSubclass("reject"),  # type: ignore[arg-type]
        )


def test_ring_buffer_rejects_non_string_queue_name_before_state_change() -> None:
    manager, _backend = _manager()
    strategy = RingBufferQueueStrategy(manager, capacity=2)

    with pytest.raises(ValueError, match="queue_name must be a string"):
        strategy.push(["not-a-name"], b"item")  # type: ignore[arg-type]

    assert strategy._bound_queue_name is None
    assert list(strategy._buffer) == []


@pytest.mark.parametrize(
    "capacity",
    [None, 0, -1, True, "3", 1.5, sys.maxsize + 1],
)
def test_ring_buffer_restore_rejects_malformed_capacity_atomically(
    capacity: object,
) -> None:
    manager, _backend = _manager()
    strategy = RingBufferQueueStrategy(manager, capacity=2)
    strategy.push("q", b"resident")
    before = strategy.snapshot()
    encoded = base64.b64encode(b"replacement").decode("ascii")
    blob = _ring_state([encoded], capacity=capacity)

    with pytest.raises(QueueStrategyRestoreError):
        strategy.restore(blob)

    assert strategy.snapshot() == before


def test_ring_buffer_restore_validates_truncated_prefix_items() -> None:
    manager, _backend = _manager()
    strategy = RingBufferQueueStrategy(manager, capacity=2)
    strategy.push("q", b"resident")
    before = strategy.snapshot()
    valid = base64.b64encode(b"item").decode("ascii")
    blob = _ring_state(["%%%"] + [valid] * 5000, capacity=2)

    with pytest.raises(QueueStrategyRestoreError):
        strategy.restore(blob)

    assert strategy.snapshot() == before


def test_ring_buffer_restore_decodes_over_capacity_snapshot_with_bounded_retention(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    capacity = 2

    class _TrackingDeque(deque):
        def __init__(self) -> None:
            super().__init__()
            self.peak = 0

        def append(self, value: bytes) -> None:
            super().append(value)
            self.peak = max(self.peak, len(self))

    created: list[_TrackingDeque] = []
    manager, _backend = _manager()
    strategy = RingBufferQueueStrategy(manager, capacity=capacity)
    monkeypatch.setattr(
        ring_buffer_module,
        "deque",
        lambda *args: created.append(_TrackingDeque()) or created[-1],
    )
    encoded = [base64.b64encode(f"{index}".encode()).decode() for index in range(1000)]

    strategy.restore(_ring_state(encoded, capacity=len(encoded)))

    assert created
    assert created[0].peak <= capacity
    assert strategy.pop("q") == b"998"
    assert strategy.pop("q") == b"999"


def test_ring_buffer_restore_warns_when_truncating_oldest(
    caplog: pytest.LogCaptureFixture,
) -> None:
    manager, _backend = _manager()
    source = RingBufferQueueStrategy(manager, capacity=5)
    for index in range(5):
        source.push("q", str(index).encode())
    state = source.snapshot()
    assert state is not None

    target = RingBufferQueueStrategy(manager, capacity=2)
    with caplog.at_level(logging.WARNING, logger=ring_buffer_module.__name__):
        target.restore(state)

    warnings = [
        record for record in caplog.records if "truncated" in record.getMessage()
    ]
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert "5 item(s)" in message
    assert "OLDEST 3 item(s)" in message
    assert target.pop("q") == b"3"
    assert target.pop("q") == b"4"


def test_ring_buffer_truncation_warning_failure_does_not_break_restore(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manager, _backend = _manager()
    source = RingBufferQueueStrategy(manager, capacity=4)
    for index in range(4):
        source.push("q", str(index).encode())
    state = source.snapshot()
    assert state is not None
    monkeypatch.setattr(
        ring_buffer_module.logger,
        "warning",
        MagicMock(side_effect=KeyboardInterrupt("diagnostic failure")),
    )

    target = RingBufferQueueStrategy(manager, capacity=1)
    target.restore(state)

    assert target.pop("q") == b"3"


class _PostSetInterruptRing(RingBufferQueueStrategy):
    armed = False

    def __setattr__(self, name: str, value: object) -> None:
        object.__setattr__(self, name, value)
        if name == "_buffer" and self.__dict__.get("armed"):
            object.__setattr__(self, "armed", False)
            raise KeyboardInterrupt("publication interrupted after store")


def test_ring_buffer_restore_rolls_back_interrupted_publication() -> None:
    manager, _backend = _manager()
    source = RingBufferQueueStrategy(manager, capacity=2)
    source.push("q", b"replacement")
    state = source.snapshot()
    assert state is not None

    target = _PostSetInterruptRing(manager, capacity=2)
    target.push("q", b"resident")
    target.armed = True

    with pytest.raises(KeyboardInterrupt, match="publication interrupted"):
        target.restore(state)

    assert target.pop("q") == b"resident"


def test_ring_buffer_restore_retries_interrupted_rollback() -> None:
    class _FailRollbackOnce(RingBufferQueueStrategy):
        def __setattr__(self, name: str, value: object) -> None:
            if name == "_dropped" and self.__dict__.get("fail_dropped"):
                object.__setattr__(self, "fail_dropped", False)
                object.__setattr__(self, "fail_rollback_buffer", True)
                raise KeyboardInterrupt("counter publication interrupted")
            if name == "_buffer" and self.__dict__.get("fail_rollback_buffer"):
                object.__setattr__(self, "fail_rollback_buffer", False)
                raise KeyboardInterrupt("rollback interrupted")
            object.__setattr__(self, name, value)

    manager, _backend = _manager()
    source = RingBufferQueueStrategy(manager, capacity=2)
    source.push("q", b"replacement")
    state = source.snapshot()
    assert state is not None

    target = _FailRollbackOnce(manager, capacity=2)
    target.push("q", b"resident")
    target.fail_dropped = True

    with pytest.raises(KeyboardInterrupt, match="counter publication interrupted"):
        target.restore(state)

    assert target.pop("q") == b"resident"


@settings(max_examples=50, deadline=None)
@given(
    items=st.lists(st.binary(min_size=1, max_size=4), max_size=20),
    capacity=st.integers(min_value=1, max_value=5),
)
def test_ring_buffer_over_capacity_restore_keeps_newest_items(
    items: list[bytes], capacity: int
) -> None:
    manager, _backend = _manager()
    source = RingBufferQueueStrategy(manager, capacity=max(len(items), 1))
    for item in items:
        source.push("q", item)

    target = RingBufferQueueStrategy(manager, capacity=capacity)
    target.restore(source.snapshot())

    popped: list[bytes] = []
    while True:
        item = target.pop("q")
        if item is None:
            break
        popped.append(item)
    assert popped == items[-capacity:]


# ---------------------------------------------------------------------------
# Round-robin
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "source_factory",
    [
        lambda: None,
        lambda: 7,
        lambda: b"bytes",
        lambda: ["A"],
        lambda: _StringSubclass("A"),
        lambda: _HostileRepr(),
    ],
    ids=["none", "int", "bytes", "list", "str-subclass", "hostile-repr"],
)
def test_round_robin_rejects_non_string_source_before_mutation(
    source_factory,
) -> None:
    source = source_factory()
    manager, _backend = _manager()
    strategy = RoundRobinQueueStrategy(manager)

    with pytest.raises(ValueError, match="source must be a string") as raised:
        strategy.push("q", b"item", source=source)

    assert _MARKER not in str(raised.value)
    assert strategy._bound_queue_name is None
    assert not strategy._sources


def test_round_robin_push_append_failure_does_not_leak_empty_source(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _FailingAppendDeque(deque):
        def append(self, value: bytes) -> None:
            del value
            raise MemoryError("append failed")

    monkeypatch.setattr(round_robin_module, "deque", lambda: _FailingAppendDeque())
    manager, _backend = _manager()
    strategy = RoundRobinQueueStrategy(manager)

    with pytest.raises(MemoryError, match="append failed"):
        strategy.push("q", b"item", source="A")

    assert "A" not in strategy._sources
    assert strategy.queue_len("q") == 0


def test_round_robin_push_publication_failure_rolls_back_new_source() -> None:
    class _StoreThenRaiseDict(OrderedDict):
        armed = False

        def __setitem__(self, key: object, value: object) -> None:
            super().__setitem__(key, value)
            if self.armed:
                self.armed = False
                raise KeyboardInterrupt("source publication interrupted")

    manager, _backend = _manager()
    strategy = RoundRobinQueueStrategy(manager)
    sources = _StoreThenRaiseDict()
    sources.armed = True
    strategy._sources = sources  # type: ignore[assignment]

    with pytest.raises(KeyboardInterrupt, match="source publication interrupted"):
        strategy.push("q", b"item", source="A")

    assert "A" not in strategy._sources
    assert strategy.queue_len("q") == 0


def test_round_robin_restore_validates_all_sources_before_decoding(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    valid = base64.b64encode(b"item").decode("ascii")
    state = json.dumps(
        {
            "version": 1,
            "strategy": "round_robin",
            "sources": [
                {"source": "A", "items": [valid]},
                {"source": "A", "items": [valid]},
            ],
        }
    ).encode()
    decode_calls: list[object] = []
    original_decode = base64.b64decode

    def recording_decode(data: object, **kwargs: object) -> bytes:
        decode_calls.append(data)
        return original_decode(data, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(round_robin_module.base64, "b64decode", recording_decode)
    strategy = RoundRobinQueueStrategy(_manager()[0])

    with pytest.raises(QueueStrategyRestoreError):
        strategy.restore(state)

    assert decode_calls == []


class _PostSetInterruptRoundRobin(RoundRobinQueueStrategy):
    armed = False

    def __setattr__(self, name: str, value: object) -> None:
        object.__setattr__(self, name, value)
        if name == "_sources" and self.__dict__.get("armed"):
            object.__setattr__(self, "armed", False)
            raise KeyboardInterrupt("round robin publication interrupted")


def test_round_robin_restore_rolls_back_interrupted_publication() -> None:
    manager, _backend = _manager()
    source = RoundRobinQueueStrategy(manager)
    source.push("q", b"replacement", source="new")
    state = source.snapshot()
    assert state is not None

    target = _PostSetInterruptRoundRobin(manager)
    target.push("q", b"resident", source="old")
    target.armed = True

    with pytest.raises(KeyboardInterrupt, match="round robin publication"):
        target.restore(state)

    assert target.pop("q") == b"resident"


def test_round_robin_rejects_non_string_queue_name_before_mutation() -> None:
    manager, _backend = _manager()
    strategy = RoundRobinQueueStrategy(manager)

    with pytest.raises(ValueError, match="queue_name must be a string"):
        strategy.push(123, b"item")  # type: ignore[arg-type]

    assert strategy._bound_queue_name is None
    assert not strategy._sources


# ---------------------------------------------------------------------------
# Throttle
# ---------------------------------------------------------------------------


def test_throttle_requires_callable_clock() -> None:
    manager, _backend = _manager()
    with pytest.raises(ValueError, match="clock must be callable"):
        ThrottleQueueStrategy(manager, clock=None)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "min_interval", [True, _ExplodingFloat(1.0), _StringSubclass("1.0")]
)
def test_throttle_rejects_hostile_min_interval_without_echoing(
    min_interval: object,
) -> None:
    manager, _backend = _manager()
    with pytest.raises(ValueError, match="min_interval must be finite") as raised:
        ThrottleQueueStrategy(
            manager,
            min_interval=min_interval,  # type: ignore[arg-type]
        )
    assert _MARKER not in str(raised.value)


@pytest.mark.parametrize(
    "clock_factory",
    [
        lambda: float("nan"),
        lambda: float("inf"),
        lambda: float("-inf"),
        lambda: "100",
        lambda: True,
        lambda: 10**10000,
        lambda: object(),
    ],
    ids=[
        "nan",
        "inf",
        "neg-inf",
        "text",
        "bool",
        "huge-int",
        "object",
    ],
)
def test_throttle_rejects_invalid_clock_before_backend_lookup(
    clock_factory,
) -> None:
    clock_value = clock_factory()
    manager, _backend = _manager()
    strategy = ThrottleQueueStrategy(
        manager,
        min_interval=1.0,
        clock=lambda: clock_value,
    )

    with pytest.raises(ValueError, match="clock must return a finite number"):
        strategy.pop("q")

    manager.get_queue_backend.assert_not_called()


def test_throttle_pop_with_ack_rejects_invalid_clock_before_delegation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manager, _backend = _manager()
    strategy = ThrottleQueueStrategy(
        manager, min_interval=1.0, clock=lambda: float("nan")
    )
    delegate = MagicMock(side_effect=AssertionError("backend delegation reached"))
    monkeypatch.setattr(strategy, "_pop_backend_with_ack", delegate)

    with pytest.raises(ValueError, match="clock must return a finite number"):
        strategy.pop_with_ack("q")

    delegate.assert_not_called()


@pytest.mark.parametrize("post_failure", ["raises", "nan"])
def test_throttle_post_pop_clock_failure_preserves_delivery(
    post_failure: str,
) -> None:
    manager, backend = _manager()
    backend.pop.return_value = b"item"
    calls = 0

    def clock() -> float:
        nonlocal calls
        calls += 1
        if calls == 1:
            return 100.0
        if calls == 2:
            if post_failure == "raises":
                raise RuntimeError(_MARKER)
            return float("nan")
        return 104.0

    strategy = ThrottleQueueStrategy(manager, min_interval=5.0, clock=clock)

    assert strategy.pop("q") == b"item"
    assert strategy._last_pop == 100.0
    assert strategy.pop("q") is None
    assert backend.pop.call_count == 1


def test_throttle_pop_with_ack_post_pop_clock_failure_preserves_item_and_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manager, _backend = _manager()
    calls = 0

    def clock() -> float:
        nonlocal calls
        calls += 1
        if calls == 1:
            return 100.0
        raise RuntimeError(_MARKER)

    strategy = ThrottleQueueStrategy(manager, min_interval=5.0, clock=clock)
    delegate = MagicMock(return_value=(b"item", "ack-token"))
    monkeypatch.setattr(strategy, "_pop_backend_with_ack", delegate)

    assert strategy.pop_with_ack("q") == (b"item", "ack-token")
    assert strategy._last_pop == 100.0
    delegate.assert_called_once_with("q", 0.0)


# ---------------------------------------------------------------------------
# Name helpers / factory
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "field", ["queue_name", "namespace", "discriminator", "legacy_name"]
)
def test_physical_name_rejects_hostile_non_string_fields(
    field: str,
) -> None:
    kwargs: dict[str, object] = {
        "queue_name": "jobs",
        "namespace": "worker",
        "discriminator": "w1",
        "legacy_name": "jobs:w1",
    }
    kwargs[field] = _HostileRepr()

    with pytest.raises(ValueError, match=field) as raised:
        physical_strategy_queue_name(
            SimpleNamespace(backend_type="redis"),
            **kwargs,  # type: ignore[arg-type]
        )
    assert _MARKER not in str(raised.value)


@pytest.mark.parametrize("field", ["queue_name", "namespace", "discriminator"])
def test_strategy_queue_name_rejects_non_string_fields(field: str) -> None:
    kwargs: dict[str, object] = {
        "queue_name": "jobs",
        "namespace": "worker",
        "discriminator": "w1",
    }
    kwargs[field] = _HostileRepr()

    with pytest.raises(ValueError, match=field) as raised:
        strategy_queue_name(**kwargs)  # type: ignore[arg-type]
    assert _MARKER not in str(raised.value)


def test_physical_name_rejects_string_subclass_generation() -> None:
    with pytest.raises(ValueError, match="name_generation"):
        physical_strategy_queue_name(
            SimpleNamespace(backend_type="redis"),
            queue_name="jobs",
            namespace="worker",
            discriminator="w1",
            legacy_name="jobs:w1",
            name_generation=_StringSubclass("v2"),
        )


def test_backend_type_name_normalizes_hostile_string_subclass() -> None:
    class _RaisingStr(str):
        def __str__(self) -> str:
            raise RuntimeError(_MARKER)

    manager = SimpleNamespace(
        backend_type=_RaisingStr("redis"),
        get_queue_backend=MagicMock(),
    )
    strategy = PriorityQueueStrategy(manager)  # type: ignore[arg-type]

    name = strategy._bucket_queue("jobs", 0)

    assert name.startswith("scrapyext-v2-priority-")


def test_legacy_noop_warning_is_emitted_once_across_threads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(names_module, "_legacy_generation_noop_warned", False)
    warning_calls: list[tuple[object, ...]] = []

    def warning(*args: object, **kwargs: object) -> None:
        del kwargs
        warning_calls.append(args)
        time.sleep(0.05)

    monkeypatch.setattr(names_module.logger, "warning", warning)
    barrier = threading.Barrier(8)
    errors: list[BaseException] = []

    def worker(index: int) -> None:
        try:
            barrier.wait(timeout=2.0)
            physical_strategy_queue_name(
                SimpleNamespace(backend_type="sqs"),
                queue_name=f"jobs-{index}",
                namespace="worker",
                discriminator="w1",
                legacy_name=f"jobs-{index}:w1",
                name_generation="legacy_v1",
            )
        except BaseException as error:
            errors.append(error)

    threads = [
        threading.Thread(target=worker, args=(index,), daemon=True)
        for index in range(8)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=2.0)

    assert all(not thread.is_alive() for thread in threads)
    assert errors == []
    assert len(warning_calls) == 1


def test_strategy_type_error_does_not_echo_untrusted_value() -> None:
    with pytest.raises(ValueError, match="not a valid QueueStrategyType") as raised:
        QueueStrategyType(f"secret-{_MARKER}")

    assert _MARKER not in str(raised.value)


def test_factory_unknown_strategy_error_does_not_invoke_hostile_repr() -> None:
    manager, _backend = _manager()
    with pytest.raises(ConfigurationError, match="Unknown queue strategy") as raised:
        build_queue_strategy(_HostileRepr(), manager)  # type: ignore[arg-type]

    assert _MARKER not in str(raised.value)
    assert "<_HostileRepr>" in str(raised.value)
