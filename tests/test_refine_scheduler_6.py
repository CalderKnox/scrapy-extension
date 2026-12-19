"""Round-6 scheduler refinement regressions."""

from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock

import pytest
from scrapy.http import Request
from scrapy.settings import Settings
from twisted.internet.defer import Deferred

import scrapy_extension.schedule.scheduler as scheduler_module
from scrapy_extension.backends.connectors import ConnectionManager
from scrapy_extension.exceptions import BackendError
from scrapy_extension.queue.queue import BACKEND_ACK_TOKEN_META_KEY
from scrapy_extension.schedule.scheduler import BackendScheduler


class _Workers:
    def __init__(self) -> None:
        self.calls: list[tuple[Any, tuple[Any, ...], dict[str, Any]]] = []
        self.deferreds: list[Deferred[Any]] = []

    def submit(self, function: Any, *args: Any, **kwargs: Any) -> Deferred[Any]:
        worker: Deferred[Any] = Deferred()
        self.calls.append((function, args, kwargs))
        self.deferreds.append(worker)
        return worker

    def complete(self, index: int) -> None:
        function, args, kwargs = self.calls[index]
        result = function(*args, **kwargs)
        self.deferreds[index].callback(result)


def test_factory_acquired_queue_lease_released_when_ownership_disabled(
    mocker: Any,
) -> None:
    """A scheduler factory-acquired manager lease is owned regardless of flag."""
    manager = MagicMock(name="acquired-manager")
    lease = MagicMock(name="acquired-lease")
    lease.manager = manager
    mocker.patch.object(ConnectionManager, "acquire_lease", return_value=lease)

    scheduler = BackendScheduler.from_settings(
        Settings(
            {
                "SCRAPY_QUEUE_BACKEND_TYPE": "redis",
                "SCRAPY_QUEUE_STRATEGY": "passthrough",
            }
        ),
        owns_connection_manager=False,
    )

    assert scheduler._owns_connection_manager is True
    scheduler.close("test-finished")

    lease.release.assert_called_once_with()
    manager.close.assert_not_called()
    assert scheduler._lifecycle_state == "closed"


def test_authoritative_settlement_success_clears_claim_after_public_backend_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A public backend error cannot block cleanup of a confirmed settlement."""
    worker: Deferred[Any] = Deferred()
    bounded: Deferred[Any] = Deferred()
    monkeypatch.setattr(scheduler_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(
        scheduler_module,
        "defer_to_thread_ordered",
        lambda *_args, **_kwargs: (worker, bounded),
    )
    stats = MagicMock(name="stats")
    scheduler = BackendScheduler(MagicMock(name="manager"), stats=stats)
    scheduler._queue = MagicMock(name="queue")
    token = object()
    request = Request(
        "https://settlement.example",
        meta={BACKEND_ACK_TOKEN_META_KEY: token},
    )

    result = scheduler._ack_request_token(request, log_message="ack failed")
    assert isinstance(result, Deferred)
    bounded.errback(BackendError("public view failed"))
    assert request.meta[BACKEND_ACK_TOKEN_META_KEY] is token
    assert token in scheduler._settlement_claims

    worker.callback(None)

    assert BACKEND_ACK_TOKEN_META_KEY not in request.meta
    assert token not in scheduler._settlement_claims
    assert scheduler._pending_settlements == set()
    stats.inc_value.assert_called_once_with("scheduler/ack_error")


def test_close_drains_settlement_accepted_during_off_reactor_queue_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A late signal settlement finishes before managers are released."""
    workers = _Workers()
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
    assert len(workers.calls) == 1
    assert workers.calls[0][0] == queue.close

    ack_worker: Deferred[Any] = Deferred()
    ack_public: Deferred[Any] = Deferred()
    monkeypatch.setattr(
        scheduler_module,
        "defer_to_thread_ordered",
        lambda *_args, **_kwargs: (ack_worker, ack_public),
    )
    token = object()
    request = Request(
        "https://late-settlement.example",
        meta={BACKEND_ACK_TOKEN_META_KEY: token},
    )
    ack_result = scheduler._ack_request_token(request, log_message="ack failed")
    assert isinstance(ack_result, Deferred)
    assert ack_worker in scheduler._pending_settlements

    # Queue close completes while the late settlement is still authoritative.
    workers.complete(0)
    ack_public.callback(True)
    assert queue.close.call_count == 1
    assert len(workers.calls) == 1
    assert manager.close.call_count == 0
    assert scheduler._lifecycle_state == "closing"

    ack_worker.callback(None)
    assert BACKEND_ACK_TOKEN_META_KEY not in request.meta
    assert len(workers.calls) == 2
    assert workers.calls[1][0] == scheduler._release_managers
    assert manager.close.call_count == 0

    workers.complete(1)
    assert manager.close.call_count == 1
    assert scheduler._lifecycle_state == "closed"
    assert closing.called
