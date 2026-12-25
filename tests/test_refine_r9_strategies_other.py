"""Round-9 refinement tests for queue strategies in scope.

Covers timeout-budget bounds under gate/steal lock contention, throttle
token-only rate accounting, bounded hostile peer iterables, priority prepare
validation and level mapping, round-robin append rollback, and hostile
backend-type metadata handling.
"""

from __future__ import annotations

import threading
import time
from collections import deque
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from scrapy_extension.queue.strategies._names import physical_strategy_queue_name
from scrapy_extension.queue.strategies.base import _BoundQueueAckToken
from scrapy_extension.queue.strategies.priority import PriorityQueueStrategy
from scrapy_extension.queue.strategies.round_robin import RoundRobinQueueStrategy
from scrapy_extension.queue.strategies.throttle import ThrottleQueueStrategy
from scrapy_extension.queue.strategies.work_stealing import WorkStealingQueueStrategy


def _manager(*, backend_type: str = "redis") -> tuple[MagicMock, MagicMock]:
    manager = MagicMock(name="ConnectionManager")
    manager.backend_type = backend_type
    backend = MagicMock(name="QueueBackend")
    backend.pop.return_value = None
    backend.pop_with_ack.return_value = (None, None)
    manager.get_queue_backend.return_value = backend
    return manager, backend


# ---------------------------------------------------------------------------
# Throttle
# ---------------------------------------------------------------------------


def test_throttle_pop_with_ack_token_only_starts_rate_interval() -> None:
    """An empty-payload broker delivery still consumes one throttled slot."""
    manager, backend = _manager()
    now = [100.0]
    strategy = ThrottleQueueStrategy(
        manager,
        min_interval=5.0,
        clock=lambda: now[0],
    )
    backend.pop_with_ack.return_value = (None, "tombstone-token")

    assert strategy.pop_with_ack("q") == (None, "tombstone-token")
    assert strategy._last_pop == 100.0

    now[0] = 103.0
    assert strategy.pop_with_ack("q") == (None, None)
    assert backend.pop_with_ack.call_count == 1

    now[0] = 105.0
    backend.pop_with_ack.return_value = (b"next", "next-token")
    assert strategy.pop_with_ack("q") == (b"next", "next-token")
    assert backend.pop_with_ack.call_count == 2


def test_throttle_timed_pop_bounds_gate_contention() -> None:
    """A timed pop must not wait past its deadline on another pop's gate."""
    manager, backend = _manager()
    first_entered = threading.Event()
    release_first = threading.Event()
    calls: list[float] = []
    calls_lock = threading.Lock()

    def controlled_pop(_queue_name: str, timeout: float) -> bytes:
        with calls_lock:
            calls.append(timeout)
            call_number = len(calls)
        if call_number == 1:
            first_entered.set()
            if not release_first.wait(timeout=1.5):
                raise AssertionError("first pop was not released")
            return b"first"
        return b"second"

    backend.pop.side_effect = controlled_pop
    strategy = ThrottleQueueStrategy(
        manager,
        min_interval=5.0,
        clock=lambda: 100.0,
    )
    first_results: list[bytes | None] = []
    first_errors: list[BaseException] = []

    def first_pop() -> None:
        try:
            first_results.append(strategy.pop("q", timeout=2.0))
        except BaseException as error:  # pragma: no cover - failure diagnostic
            first_errors.append(error)

    first = threading.Thread(target=first_pop, daemon=True)
    first.start()
    try:
        assert first_entered.wait(timeout=1.5)

        started = time.monotonic()
        try:
            second_result = strategy.pop("q", timeout=0.05)
        finally:
            release_first.set()
            first.join(timeout=2.0)
        elapsed = time.monotonic() - started
    finally:
        release_first.set()
        first.join(timeout=2.0)

    assert not first.is_alive()
    assert first_errors == []
    assert first_results == [b"first"]
    assert second_result is None
    assert elapsed < 2.0
    with calls_lock:
        assert len(calls) == 1
    assert strategy._gate_lock.locked() is False


def test_throttle_nonblocking_pop_returns_immediately_when_gate_held() -> None:
    """timeout=0 must stay non-blocking even while another pop holds the gate."""
    manager, backend = _manager()
    strategy = ThrottleQueueStrategy(
        manager,
        min_interval=5.0,
        clock=lambda: 100.0,
    )
    assert strategy._gate_lock.acquire(timeout=1.0)
    try:
        started = time.monotonic()
        assert strategy.pop("q", timeout=0.0) is None
        assert strategy.pop_with_ack("q", timeout=0.0) == (None, None)
        elapsed = time.monotonic() - started
    finally:
        strategy._gate_lock.release()

    assert elapsed < 2.0
    backend.pop.assert_not_called()


def test_throttle_expired_deadline_still_probes_nonblocking(monkeypatch) -> None:
    """An already-expired deadline must not skip the backend probe entirely."""
    from scrapy_extension.queue.strategies import throttle

    manager, backend = _manager()
    wall = MagicMock()
    wall.monotonic.return_value = 100.0
    monkeypatch.setattr(throttle, "time", wall)

    def rate_clock():
        wall.monotonic.return_value = 106.0
        return 100.0

    strategy = ThrottleQueueStrategy(manager, min_interval=5.0, clock=rate_clock)
    backend.pop.return_value = b"ready"
    assert strategy.pop("q", timeout=5.0) == b"ready"
    backend.pop.assert_called_once_with("q", 0.0)
    assert not strategy._gate_lock.locked()


# ---------------------------------------------------------------------------
# Work stealing
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("method_name", ["pop", "pop_with_ack"])
def test_work_stealing_timed_pop_bounds_steal_lock_contention(
    method_name: str,
) -> None:
    """A timed pop waits at most its budget on another thread's steal scan."""
    manager, backend = _manager()
    strategy = WorkStealingQueueStrategy(
        manager,
        worker_id="w1",
        peer_ids=("w2",),
        steal_timeout=1.0,
    )
    own_queue = strategy._own_queue("q")
    peer_queue = strategy._worker_queue("q", "w2")
    first_peer_entered = threading.Event()
    release_first_peer = threading.Event()
    peer_calls = 0
    state_lock = threading.Lock()

    def peer_entry(
        queue_name: str, _timeout: float
    ) -> tuple[bytes | None, object | None]:
        nonlocal peer_calls
        if queue_name == own_queue:
            return (None, None)
        assert queue_name == peer_queue
        with state_lock:
            peer_calls += 1
            current = peer_calls
        if current == 1:
            first_peer_entered.set()
            if not release_first_peer.wait(timeout=1.5):
                raise AssertionError("first peer probe was not released")
        return (None, None)

    backend.pop.side_effect = lambda queue, timeout: peer_entry(queue, timeout)[0]
    backend.pop_with_ack.side_effect = peer_entry
    first_results: list[Any] = []
    first_errors: list[BaseException] = []

    def first_pop() -> None:
        try:
            if method_name == "pop":
                first_results.append(strategy.pop("q", timeout=2.0))
            else:
                first_results.append(strategy.pop_with_ack("q", timeout=2.0))
        except BaseException as error:  # pragma: no cover - failure diagnostic
            first_errors.append(error)

    first = threading.Thread(target=first_pop, daemon=True)
    first.start()
    try:
        assert first_peer_entered.wait(timeout=1.5)

        started = time.monotonic()
        try:
            if method_name == "pop":
                second_result: Any = strategy.pop("q", timeout=0.05)
            else:
                second_result = strategy.pop_with_ack("q", timeout=0.05)
            with state_lock:
                peer_calls_after_second = peer_calls
        finally:
            release_first_peer.set()
            first.join(timeout=2.0)
        elapsed = time.monotonic() - started
    finally:
        release_first_peer.set()
        first.join(timeout=2.0)

    assert not first.is_alive()
    assert first_errors == []
    assert first_results == ([None] if method_name == "pop" else [(None, None)])
    assert second_result == (None if method_name == "pop" else (None, None))
    assert elapsed < 2.0
    assert peer_calls_after_second == 1
    assert strategy._steal_lock.locked() is False


def test_work_stealing_releases_steal_lock_when_peer_probe_raises() -> None:
    manager, backend = _manager()
    strategy = WorkStealingQueueStrategy(
        manager,
        worker_id="w1",
        peer_ids=("w2",),
        steal_timeout=0.0,
    )
    backend.pop.side_effect = [None, RuntimeError("peer probe failed")]

    with pytest.raises(RuntimeError, match="peer probe failed"):
        strategy.pop("q")

    assert strategy._steal_lock.locked() is False
    backend.pop.side_effect = [None, b"recovered"]
    assert strategy.pop("q") == b"recovered"


def test_work_stealing_bounds_endless_duplicate_peer_stream() -> None:
    manager, _backend = _manager()

    def endless_duplicates():
        while True:
            yield "w2"

    with pytest.raises(ValueError, match="at most 256 peers"):
        WorkStealingQueueStrategy(
            manager,
            worker_id="w1",
            peer_ids=endless_duplicates(),  # type: ignore[arg-type]
        )


# ---------------------------------------------------------------------------
# Priority
# ---------------------------------------------------------------------------


def test_priority_prepare_rejects_non_string_queue_name() -> None:
    manager, _backend = _manager()
    strategy = PriorityQueueStrategy(manager, levels=2)
    manager.reset_mock()

    with pytest.raises(ValueError, match="queue_name must be a string"):
        strategy._prepare_push(["not", "a", "name"])  # type: ignore[arg-type]

    manager.get_queue_backend.assert_not_called()


@settings(max_examples=100, deadline=None)
@given(
    levels=st.integers(min_value=1, max_value=256),
    low=st.integers(min_value=-300, max_value=300),
    high=st.integers(min_value=-300, max_value=300),
    fractional=st.floats(
        allow_nan=False,
        allow_infinity=False,
        width=64,
    ),
)
def test_priority_level_mapping_is_bounded_and_monotonic(
    levels: int,
    low: int,
    high: int,
    fractional: float,
) -> None:
    manager = SimpleNamespace(backend_type="redis")
    strategy = PriorityQueueStrategy(manager, levels=levels)  # type: ignore[arg-type]

    assert 0 <= strategy._level_for(fractional) < levels
    assert 0 <= strategy._level_for(low) < levels
    assert 0 <= strategy._level_for(high) < levels
    if low <= high:
        assert strategy._level_for(low) >= strategy._level_for(high)


# ---------------------------------------------------------------------------
# Round robin
# ---------------------------------------------------------------------------


def test_round_robin_existing_source_append_interrupt_rolls_back() -> None:
    class _AppendThenInterruptDeque(deque):
        armed = True

        def append(self, value: bytes) -> None:
            super().append(value)
            if self.armed:
                self.armed = False
                raise KeyboardInterrupt("append interrupted")

    strategy = RoundRobinQueueStrategy(object())
    strategy.push("q", b"first", source="A")
    strategy._sources["A"] = _AppendThenInterruptDeque(strategy._sources["A"])

    with pytest.raises(KeyboardInterrupt, match="append interrupted"):
        strategy.push("q", b"second", source="A")

    assert strategy.queue_len("q") == 1
    assert strategy.pop("q") == b"first"
    assert strategy.pop("q") is None


# ---------------------------------------------------------------------------
# Name helpers
# ---------------------------------------------------------------------------


def test_physical_name_ignores_hostile_backend_type_metadata() -> None:
    class _RaisingManager:
        @property
        def backend_type(self) -> str:
            raise RuntimeError("hostile backend metadata")

    name = physical_strategy_queue_name(
        _RaisingManager(),  # type: ignore[arg-type]
        queue_name="jobs",
        namespace="worker",
        discriminator="w1",
        legacy_name="jobs:w1",
        name_generation="v2",
    )
    assert name.startswith("scrapyext-v2-worker-")

    class _RaisingValue:
        @property
        def value(self) -> str:
            raise RuntimeError("hostile enum metadata")

    manager = SimpleNamespace(backend_type=_RaisingValue())
    name = physical_strategy_queue_name(
        manager,  # type: ignore[arg-type]
        queue_name="jobs",
        namespace="worker",
        discriminator="w1",
        legacy_name="jobs:w1",
        name_generation="v2",
    )
    assert name.startswith("scrapyext-v2-worker-")


def test_priority_name_resolution_survives_hostile_backend_metadata() -> None:
    class _RaisingManager:
        @property
        def backend_type(self) -> str:
            raise RuntimeError("hostile backend metadata")

        def get_queue_backend(self) -> MagicMock:
            raise AssertionError("backend must not be consulted")

    strategy = PriorityQueueStrategy(_RaisingManager(), levels=2)  # type: ignore[arg-type]
    name = strategy._bucket_queue("jobs", 0)
    assert name.startswith("scrapyext-v2-priority-")


# ---------------------------------------------------------------------------
# Bound ack token
# ---------------------------------------------------------------------------


def test_bound_ack_token_publishes_terminal_state_despite_interruption() -> None:
    class _InterruptingToken(_BoundQueueAckToken):
        armed = False

        def __setattr__(self, name: str, value: object) -> None:
            if name == "_state" and self.__dict__.get("armed"):
                object.__setattr__(self, "armed", False)
                raise KeyboardInterrupt("terminal publication interrupted")
            object.__setattr__(self, name, value)

    backend = MagicMock(name="QueueBackend")
    raw_token = object()
    token = _InterruptingToken(backend, "q", raw_token)
    token.armed = True

    with pytest.raises(KeyboardInterrupt, match="terminal publication interrupted"):
        token.ack()

    assert token.state == "acked"
    assert token._settlement_in_progress is False  # noqa: SLF001
    backend.ack.assert_called_once_with("q", token=raw_token)
    token.ack()
    backend.ack.assert_called_once_with("q", token=raw_token)


def test_bound_ack_token_failed_settlement_allows_retry() -> None:
    backend = MagicMock(name="QueueBackend")
    backend.ack.side_effect = [RuntimeError("broker down"), None]
    raw_token = object()
    token = _BoundQueueAckToken(backend, "q", raw_token)

    with pytest.raises(RuntimeError, match="broker down"):
        token.ack()
    assert token.state == "pending"
    assert token._settlement_in_progress is False  # noqa: SLF001

    token.ack()
    assert token.state == "acked"
    assert backend.ack.call_count == 2
    token.nack()
    assert token.state == "acked"
    backend.nack.assert_not_called()


def test_bound_ack_token_clears_reservation_despite_interruption() -> None:
    class _ClearInterruptToken(_BoundQueueAckToken):
        armed = False

        def __setattr__(self, name: str, value: object) -> None:
            if (
                name == "_settlement_in_progress"
                and value is False
                and self.__dict__.get("armed")
            ):
                object.__setattr__(self, "armed", False)
                raise KeyboardInterrupt("reservation clear interrupted")
            object.__setattr__(self, name, value)

    backend = MagicMock(name="QueueBackend")
    backend.ack.side_effect = RuntimeError("broker down")
    token = _ClearInterruptToken(backend, "q", object())
    token.armed = True

    with pytest.raises(RuntimeError, match="broker down"):
        token.ack()

    assert token.state == "pending"
    assert token._settlement_in_progress is False  # noqa: SLF001
