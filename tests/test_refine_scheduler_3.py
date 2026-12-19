"""Round-3 scheduler refinement regressions."""

from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock

import pytest
from scrapy.http import Request
from twisted.internet.defer import Deferred

import scrapy_extension.schedule.scheduler as scheduler_module
from scrapy_extension.exceptions import QueueError
from scrapy_extension.schedule.scheduler import BackendScheduler


class _RejectingDeferred(Deferred[Any]):
    """A provider Deferred whose first observer registrations can be rejected."""

    def __init__(self, *methods: str, reject_count: int = 1) -> None:
        super().__init__()
        self._rejected_methods = set(methods)
        self._remaining = reject_count

    def _maybe_reject(self, method: str) -> None:
        if method in self._rejected_methods and self._remaining:
            self._remaining -= 1
            raise RuntimeError(f"{method} registration rejected")

    def addCallbacks(self, *args: Any, **kwargs: Any) -> Deferred[Any]:
        self._maybe_reject("addCallbacks")
        return super().addCallbacks(*args, **kwargs)

    def addBoth(self, *args: Any, **kwargs: Any) -> Deferred[Any]:
        self._maybe_reject("addBoth")
        return super().addBoth(*args, **kwargs)


class _ReplacementAdapter:
    """Explicit ordered-settlement adapter returning prepared worker Deferreds."""

    def __init__(self, operation: Deferred[Any]) -> None:
        self.operation = operation
        self.bounded: Deferred[Any] = Deferred()
        self.calls: list[tuple[Any, dict[str, Any]]] = []

    def __call__(
        self, function: Any, *args: Any, **kwargs: Any
    ) -> tuple[Deferred[Any], Deferred[Any]]:
        call_kwargs = dict(kwargs)
        call_kwargs.pop("timeout", None)
        call_kwargs.pop("operation", None)
        self.calls.append((function, call_kwargs))
        return self.operation, self.bounded

    def run_worker(self) -> None:
        function, kwargs = self.calls[-1]
        function(*(), **kwargs)


def test_group_settlement_retries_rejected_observer_registration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One rejected addCallbacks registration is retried without losing authority."""
    operation = _RejectingDeferred("addCallbacks", reject_count=1)
    adapter = _ReplacementAdapter(operation)
    monkeypatch.setattr(scheduler_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(scheduler_module, "defer_to_thread_ordered", adapter)
    scheduler = BackendScheduler(MagicMock(name="ConnectionManager"))
    queue = MagicMock(name="queue")
    scheduler._queue = queue
    group = scheduler_module._DeferredReplacementAckGroup(scheduler, "source")
    child = group.new_child()
    assert child is not None
    group.seal()

    child.ack()

    assert len(adapter.calls) == 1
    adapter.run_worker()
    queue.ack.assert_called_once_with(token="source")
    operation.callback(None)
    assert group._terminal is True
    assert group._pending == set()
    assert scheduler._pending_settlements == set()


def test_group_settlement_retires_after_double_observer_rejection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A provider that rejects every observer retires the group safely."""
    operation = _RejectingDeferred("addCallbacks", reject_count=2)
    adapter = _ReplacementAdapter(operation)
    monkeypatch.setattr(scheduler_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(scheduler_module, "defer_to_thread_ordered", adapter)
    stats = MagicMock(name="stats")
    scheduler = BackendScheduler(
        MagicMock(name="ConnectionManager"),
        stats=stats,
    )
    queue = MagicMock(name="queue")
    scheduler._queue = queue
    group = scheduler_module._DeferredReplacementAckGroup(scheduler, "source")
    child = group.new_child()
    assert child is not None
    group.seal()

    # The rejected observer must not escape as an exception from the commit
    # boundary, and the unobservable source must never be settled twice.
    child.ack()

    assert len(adapter.calls) == 1
    assert group._terminal is True
    assert group._pending == set()
    assert group._settlement_in_progress is False
    assert group._settlement_operation is None
    stats.inc_value.assert_called_once_with("scheduler/ack_error")
    queue.ack.assert_not_called()
    queue.nack.assert_not_called()

    # A later abort cannot issue a second broker transition for the same source.
    group.abort()
    queue.nack.assert_not_called()


def test_group_abort_retires_after_double_observer_rejection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The negative settlement path follows the same provider-rejection policy."""
    operation = _RejectingDeferred("addCallbacks", reject_count=2)
    adapter = _ReplacementAdapter(operation)
    monkeypatch.setattr(scheduler_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(scheduler_module, "defer_to_thread_ordered", adapter)
    stats = MagicMock(name="stats")
    scheduler = BackendScheduler(
        MagicMock(name="ConnectionManager"),
        stats=stats,
    )
    queue = MagicMock(name="queue")
    scheduler._queue = queue
    group = scheduler_module._DeferredReplacementAckGroup(scheduler, "source")

    group.abort()

    assert len(adapter.calls) == 1
    assert group._terminal is True
    assert group._settlement_in_progress is False
    assert group._settlement_operation is None
    stats.inc_value.assert_called_once_with("scheduler/nack_error")
    queue.ack.assert_not_called()
    queue.nack.assert_not_called()


def test_close_discards_settled_operation_left_in_pending_settlements() -> None:
    """A finished worker whose completion observer was rejected cannot wedge close."""
    manager = MagicMock(name="ConnectionManager")
    scheduler = BackendScheduler(manager)
    queue = MagicMock(name="queue")
    scheduler._queue = queue
    operation = _RejectingDeferred("addBoth", reject_count=2)
    scheduler._track_authoritative_settlement(operation)
    assert operation in scheduler._pending_settlements

    operation.callback(None)
    # No completion observer was attached, so the registry still holds the
    # already-settled operation until the barrier harvests it.
    assert operation in scheduler._pending_settlements

    scheduler.close("finished")

    assert scheduler._lifecycle_state == "closed"
    assert scheduler._pending_settlements == set()
    queue.close.assert_called_once_with()
    manager.close.assert_called_once_with()


def test_close_waits_for_an_unsettled_pending_settlement() -> None:
    """The settled-operation harvest must not drop an in-flight settlement."""
    manager = MagicMock(name="ConnectionManager")
    scheduler = BackendScheduler(manager)
    queue = MagicMock(name="queue")
    scheduler._queue = queue
    operation: Deferred[Any] = Deferred()
    scheduler._track_authoritative_settlement(operation)

    closing = scheduler.close("finished")

    assert isinstance(closing, Deferred)
    assert not closing.called
    queue.close.assert_not_called()
    manager.close.assert_not_called()

    operation.callback(None)
    assert closing.called
    assert scheduler._lifecycle_state == "closed"
    queue.close.assert_called_once_with()
    manager.close.assert_called_once_with()


class _LegacyHandoffFailureDupeFilter:
    """Legacy add-on-check filter whose reservation handoff raises QueueError."""

    def __init__(self) -> None:
        self.forgotten: list[Request] = []

    def request_seen(self, request: Request) -> bool:
        del request
        return False

    def consume_reservation(self, request: Request) -> bool:
        del request
        raise QueueError("dedup handoff unavailable", operation="get")

    def forget(self, request: Request) -> None:
        self.forgotten.append(request)

    def log(self, request: Request, spider: Any) -> None:
        del request, spider


@pytest.mark.parametrize("fallback_fails", [False, True])
def test_legacy_dedup_handoff_failure_rolls_back_before_fallback_push(
    fallback_fails: bool,
) -> None:
    """A recorded legacy fingerprint is compensated if consume_reservation faults."""
    manager = MagicMock(name="ConnectionManager")
    dupefilter = _LegacyHandoffFailureDupeFilter()
    scheduler = BackendScheduler(
        connection_manager=manager,
        dupefilter=dupefilter,
    )
    queue = MagicMock(name="queue")
    if fallback_fails:
        queue.push.side_effect = QueueError("queue unavailable", operation="push")
    scheduler._queue = queue
    request = Request("https://example.com/legacy-handoff-failure")

    if fallback_fails:
        with pytest.raises(QueueError, match="not dropped"):
            scheduler.enqueue_request(request)
    else:
        assert scheduler.enqueue_request(request) is True

    assert dupefilter.forgotten == [request]
    queue.push.assert_called_once_with(request, priority=0)
