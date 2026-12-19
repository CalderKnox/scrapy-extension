"""Round-4 scheduler refinement regressions."""

from __future__ import annotations

import logging
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest
from scrapy.http import Request
from twisted.internet.defer import Deferred

import scrapy_extension.schedule.scheduler as scheduler_module
from scrapy_extension.queue.queue import BACKEND_ACK_TOKEN_META_KEY
from scrapy_extension.queue.strategies.passthrough import PassthroughQueueStrategy
from scrapy_extension.schedule._lifecycle import (
    _chain_lifecycle_result,
    _DeferredLifecycleResult,
    _lifecycle_operation,
)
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


def _scheduler_with_queue() -> tuple[BackendScheduler, MagicMock]:
    scheduler = BackendScheduler(MagicMock(name="ConnectionManager"))
    queue = MagicMock(name="BackendQueue")
    scheduler._queue = queue
    return scheduler, queue


def test_download_failure_errback_retries_rejected_deferred_observer() -> None:
    """One rejected addCallbacks attachment is retried without losing settlement."""
    scheduler, queue = _scheduler_with_queue()
    request = Request(
        "https://example.com/failed",
        meta={BACKEND_ACK_TOKEN_META_KEY: "source-token"},
    )
    deferred = _RejectingDeferred("addCallbacks", reject_count=1)
    wrapper = scheduler_module._BackendDownloadFailureErrback(
        scheduler,
        lambda _failure: deferred,
    )

    result = wrapper(SimpleNamespace(request=request))

    assert result is deferred
    assert deferred._remaining == 0
    deferred.callback("handled")
    queue.ack.assert_called_once_with(token="source-token")
    assert BACKEND_ACK_TOKEN_META_KEY not in request.meta


def test_download_failure_errback_nacks_source_when_deferred_observer_rejected() -> (
    None
):
    """A doubly-rejected result observer must not escape with the token retained."""
    scheduler, queue = _scheduler_with_queue()
    request = Request(
        "https://example.com/failed",
        meta={BACKEND_ACK_TOKEN_META_KEY: "source-token"},
    )
    failure = SimpleNamespace(request=request)
    deferred = _RejectingDeferred("addCallbacks", reject_count=2)
    wrapper = scheduler_module._BackendDownloadFailureErrback(
        scheduler,
        lambda _failure: deferred,
    )

    result = wrapper(failure)

    assert result is deferred
    queue.nack.assert_called_once_with(token="source-token")
    assert BACKEND_ACK_TOKEN_META_KEY not in request.meta


def test_chain_lifecycle_retries_rejected_operation_observer() -> None:
    source: Deferred[Any] = Deferred()
    operation = _RejectingDeferred("addCallbacks", reject_count=1)
    chained = _chain_lifecycle_result(source, lambda _value: operation)
    values: list[Any] = []
    chained.addCallback(values.append)

    source.callback(None)
    assert operation._remaining == 0
    operation.callback("done")

    assert values == ["done"]


def test_chain_lifecycle_settles_failure_when_operation_observer_rejected() -> None:
    """A doubly-rejected operation observer settles the destination instead of hanging."""
    source: Deferred[Any] = Deferred()
    operation = _RejectingDeferred("addCallbacks", reject_count=2)
    chained = _chain_lifecycle_result(source, lambda _value: operation)
    failures: list[Any] = []
    chained.addErrback(lambda failure: failures.append(failure) or None)

    source.callback(None)

    assert len(failures) == 1
    assert isinstance(failures[0].value, RuntimeError)
    assert "addCallbacks registration rejected" in str(failures[0].value)


def test_chain_lifecycle_settles_failure_when_source_observer_rejected() -> None:
    """A source that rejects addBoth twice still resolves the close destination."""
    source = _RejectingDeferred("addBoth", reject_count=2)
    chained = _chain_lifecycle_result(source, lambda _value: None)
    failures: list[Any] = []
    chained.addErrback(lambda failure: failures.append(failure) or None)

    assert len(failures) == 1
    assert isinstance(failures[0].value, RuntimeError)
    assert "addBoth registration rejected" in str(failures[0].value)


def test_lifecycle_operation_ignores_rejected_nested_view_observer() -> None:
    """Consuming a nested timeout view must not abort the lifecycle flatten."""
    operation: Deferred[Any] = Deferred()
    bounded = _RejectingDeferred("addErrback", reject_count=2)

    assert _lifecycle_operation(_DeferredLifecycleResult(operation, bounded)) is (
        operation
    )


def test_mq_ack_bypass_warning_honors_inherited_pop_with_ack_override(
    mocker: Any,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A subclass inheriting a backend-threading override is not misdiagnosed."""

    class _InheritedBackendStrategy(PassthroughQueueStrategy):
        pass

    loader = mocker.patch(
        "scrapy_extension.backends.connectors._plugin_contract._load_descriptor_object",
        side_effect=AssertionError("capabilities should not be consulted"),
    )
    with caplog.at_level(
        logging.WARNING,
        logger="scrapy_extension.schedule.scheduler",
    ):
        BackendScheduler._warn_strategy_mq_ack_bypass(
            _InheritedBackendStrategy(MagicMock(name="ConnectionManager")),
            "kafka",
        )

    loader.assert_not_called()
    assert not any("pop_with_ack" in record.message for record in caplog.records)


def test_tracking_settlement_reclaims_settled_operation_without_observer() -> None:
    """A settled unobservable worker stays retained only until the next track."""
    scheduler = BackendScheduler(MagicMock(name="ConnectionManager"))
    stale = _RejectingDeferred("addBoth", reject_count=2)
    scheduler._track_authoritative_settlement(stale)
    assert stale in scheduler._pending_settlements

    stale.callback(None)
    assert stale in scheduler._pending_settlements

    fresh: Deferred[Any] = Deferred()
    scheduler._track_authoritative_settlement(fresh)

    assert stale not in scheduler._pending_settlements
    assert fresh in scheduler._pending_settlements
    fresh.callback(None)
    assert scheduler._pending_settlements == set()


def test_tracking_settlement_keeps_paused_operation_until_resumed() -> None:
    """An operation paused on a chained result is not yet truly settled."""
    scheduler = BackendScheduler(MagicMock(name="ConnectionManager"))
    paused = _RejectingDeferred("addBoth", reject_count=2)
    paused.pause()
    scheduler._track_authoritative_settlement(paused)
    paused.callback(None)

    first: Deferred[Any] = Deferred()
    scheduler._track_authoritative_settlement(first)
    assert paused in scheduler._pending_settlements

    paused.unpause()
    second: Deferred[Any] = Deferred()
    scheduler._track_authoritative_settlement(second)
    assert paused not in scheduler._pending_settlements
