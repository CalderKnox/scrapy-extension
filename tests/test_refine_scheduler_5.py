"""Round-5 scheduler refinement regressions."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest
from twisted.internet.defer import Deferred

import scrapy_extension.schedule.scheduler as scheduler_module
import scrapy_extension.utils.reactor as reactor_module
from scrapy_extension.queue.queue import BACKEND_ACK_TOKEN_META_KEY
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

    def addErrback(self, *args: Any, **kwargs: Any) -> Deferred[Any]:
        self._maybe_reject("addErrback")
        return super().addErrback(*args, **kwargs)


class _FakeDelayedCall:
    def __init__(self, callback: Any) -> None:
        self._callback = callback
        self.cancelled = False

    def active(self) -> bool:
        return not self.cancelled

    def cancel(self) -> None:
        self.cancelled = True


class _FakeReactor:
    running = True

    def __init__(self) -> None:
        self.calls: list[_FakeDelayedCall] = []

    def callLater(self, _delay: float, callback: Any) -> _FakeDelayedCall:
        call = _FakeDelayedCall(callback)
        self.calls.append(call)
        return call


class _TimerFailingReactor(_FakeReactor):
    def callLater(self, _delay: float, callback: Any) -> _FakeDelayedCall:
        del callback
        raise RuntimeError("timer submission failed")


class _Workers:
    def __init__(self) -> None:
        self.calls: list[tuple[Any, tuple[Any, ...], dict[str, Any]]] = []
        self.deferreds: list[Deferred[Any]] = []
        self.preset: list[Deferred[Any]] = []

    def submit(self, function: Any, *args: Any, **kwargs: Any) -> Deferred[Any]:
        worker = self.preset.pop(0) if self.preset else Deferred()
        self.calls.append((function, args, kwargs))
        self.deferreds.append(worker)
        return worker

    def complete(self, index: int) -> None:
        function, args, kwargs = self.calls[index]
        result = function(*args, **kwargs)
        self.deferreds[index].callback(result)


def test_authoritative_ack_success_completes_token_after_public_timer_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed public timer view must not strand the authoritative settlement."""
    worker: Deferred[Any] = Deferred()
    monkeypatch.setattr(reactor_module, "_reactor", lambda: _TimerFailingReactor())
    monkeypatch.setattr(reactor_module, "deferToThread", lambda *_a, **_k: worker)
    monkeypatch.setattr(scheduler_module, "reactor_is_running", lambda: True)
    stats = MagicMock(name="stats")
    scheduler = BackendScheduler(MagicMock(name="ConnectionManager"), stats=stats)
    scheduler._queue = MagicMock(name="BackendQueue")
    token = object()
    request = SimpleNamespace(meta={BACKEND_ACK_TOKEN_META_KEY: token})

    result = scheduler._ack_request_token(request, log_message="ack failed")

    assert isinstance(result, Deferred)
    assert result.called
    worker.callback(None)

    assert BACKEND_ACK_TOKEN_META_KEY not in request.meta
    assert token not in scheduler._settlement_claims
    stats.inc_value.assert_called_once_with("scheduler/ack_error")


def test_public_cancellation_does_not_prevent_authoritative_token_removal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancelling the diagnostic view cannot erase a confirmed broker ack."""
    worker: Deferred[Any] = Deferred()
    monkeypatch.setattr(reactor_module, "_reactor", lambda: _FakeReactor())
    monkeypatch.setattr(reactor_module, "deferToThread", lambda *_a, **_k: worker)
    monkeypatch.setattr(scheduler_module, "reactor_is_running", lambda: True)
    scheduler = BackendScheduler(MagicMock(name="ConnectionManager"))
    scheduler._queue = MagicMock(name="BackendQueue")
    token = object()
    request = SimpleNamespace(meta={BACKEND_ACK_TOKEN_META_KEY: token})

    result = scheduler._ack_request_token(request, log_message="ack failed")

    assert isinstance(result, Deferred)
    result.cancel()
    assert result.called
    worker.callback(None)

    assert BACKEND_ACK_TOKEN_META_KEY not in request.meta
    assert token not in scheduler._settlement_claims


def test_close_queue_observer_fallback_tolerates_rejected_errback_consumer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A rejected fallback addErrback must not escape close or lose the queue."""
    workers = _Workers()
    queue_worker = _RejectingDeferred(
        "addCallbacks",
        "addErrback",
        reject_count=3,
    )
    workers.preset.append(queue_worker)
    monkeypatch.setattr(scheduler_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(scheduler_module, "_submit_thread", workers.submit)
    monkeypatch.setattr(
        scheduler_module,
        "bounded_deferred",
        lambda source, **_kwargs: source,
    )
    manager = MagicMock(name="manager")
    queue = MagicMock(name="queue")
    scheduler = BackendScheduler(manager)
    scheduler._queue = queue

    closing = scheduler.close("finished")

    assert isinstance(closing, Deferred)
    failures: list[BaseException] = []
    closing.addErrback(lambda failure: failures.append(failure.value))
    assert [str(failure) for failure in failures] == [
        "addCallbacks registration rejected"
    ]
    assert scheduler._queue is queue
    assert scheduler._lifecycle_state == "closing"
    assert queue.close.call_count == 0

    second = scheduler.close("retry")
    assert isinstance(second, Deferred)
    assert len(workers.calls) == 2
    workers.deferreds[1].callback(None)
    assert len(workers.calls) == 3
    workers.deferreds[2].callback(None)
    assert scheduler._lifecycle_state == "closed"
    assert scheduler._queue is None


def test_open_warmup_fallback_tolerates_rejected_errback_consumer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A rejected open fallback addErrback keeps the lifecycle retryable."""
    warmup = _RejectingDeferred(
        "addCallbacks",
        "addErrback",
        reject_count=3,
    )
    monkeypatch.setattr(reactor_module, "_reactor", lambda: _FakeReactor())
    monkeypatch.setattr(scheduler_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(
        scheduler_module,
        "_submit_thread",
        lambda *_args, **_kwargs: warmup,
    )
    scheduler = BackendScheduler(MagicMock(name="ConnectionManager"))
    spider = SimpleNamespace(name="open-reject", crawler=None)

    opening = scheduler.open(spider)

    assert isinstance(opening, Deferred)
    failures: list[BaseException] = []
    opening.addErrback(lambda failure: failures.append(failure.value))
    assert [str(failure) for failure in failures] == [
        "addCallbacks registration rejected"
    ]
    assert scheduler._lifecycle_state == "opening"
    assert scheduler._opening_settled is False
    assert scheduler._opening_operation is warmup
    assert scheduler._close_attempt_owner is None


def test_close_discards_in_flight_settlement_after_barrier_completes() -> None:
    """A rejected completion observer is reclaimed once the barrier proves done."""
    manager = MagicMock(name="ConnectionManager")
    scheduler = BackendScheduler(manager)
    queue = MagicMock(name="queue")
    scheduler._queue = queue
    operation = _RejectingDeferred("addBoth", reject_count=2)
    scheduler._track_authoritative_settlement(operation)
    assert operation in scheduler._pending_settlements

    closing = scheduler.close("finished")
    assert isinstance(closing, Deferred)
    assert operation in scheduler._pending_settlements

    operation.callback(None)
    assert closing.called
    assert scheduler._pending_settlements == set()
    assert scheduler._lifecycle_state == "closed"
    queue.close.assert_called_once_with()
    manager.close.assert_called_once_with()
