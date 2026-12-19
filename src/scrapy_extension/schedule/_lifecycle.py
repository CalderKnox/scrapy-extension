"""Scheduler lifecycle helpers: deferred lifecycle results, attempt tokens,
and signal receiver leases.

Extracted from ``scheduler.py`` (pure move). This module must not log:
caplog/logger tests pin the ``scrapy_extension.schedule.scheduler``
logger name; if logging is ever needed here, reuse that historical name."""

from __future__ import annotations

import sys
import threading
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from twisted.internet.defer import Deferred
from twisted.python.failure import Failure as TwistedFailure

if TYPE_CHECKING:
    from twisted.internet.defer import Deferred


@dataclass(frozen=True)
class _DeferredLifecycleResult:
    """Authoritative lifecycle completion plus its caller-facing timeout view."""

    operation: Deferred[Any]
    bounded: Deferred[Any]


_LifecycleContinuation = _DeferredLifecycleResult | Deferred[Any] | None


def _lifecycle_operation(result: _LifecycleContinuation) -> Deferred[Any] | None:
    """Return the authoritative Deferred hidden by one lifecycle result."""
    if isinstance(result, _DeferredLifecycleResult):
        if result.bounded is not result.operation:
            # The outer lifecycle owns the public timeout view. Consume the
            # nested view we flatten so a late nested failure cannot be reported
            # as an unhandled Deferred after the outer view has settled. A
            # provider Deferred may reject the observer; that diagnostic is
            # best-effort and must not abort the lifecycle flatten below.
            def consume_nested(_failure: Any) -> None:
                return None

            try:
                result.bounded.addErrback(consume_nested)
            except BaseException:
                try:
                    result.bounded.addErrback(consume_nested)
                except BaseException:
                    pass
        return result.operation
    if isinstance(result, Deferred):
        return result
    return None


def _chain_lifecycle_result(
    source: Deferred[Any],
    continuation: Callable[[Any], _LifecycleContinuation],
    *,
    preserve_failure: Any | Callable[[], Any | None] | None = None,
) -> Deferred[Any]:
    """Flatten one lifecycle continuation without leaking its result wrapper.

    Twisted chains a Deferred returned from a callback, but it treats the
    package's ``(_operation, _bounded)`` pair as an ordinary value. Returning
    that value from a close callback therefore publishes completion too early.
    This helper also creates a separate destination Deferred: a close
    continuation may be attached to its own opening Deferred without forming a
    self-chain when that opening Deferred is also the lifecycle source.
    """
    chained: Deferred[Any] = Deferred()
    flatten_done = False

    def settle_success(value: Any) -> Any:
        if not chained.called:
            chained.callback(value)
        return value

    def settle_failure(failure: Any) -> None:
        if not chained.called:
            chained.errback(failure)
        return None

    def flatten(value: Any) -> None:
        nonlocal flatten_done
        if flatten_done:
            # An effect-then-raise ``addBoth`` retry registers the observer a
            # second time. Run teardown exactly once for the completion event.
            return None
        flatten_done = True
        source_failure = value if isinstance(value, TwistedFailure) else None
        try:
            if callable(preserve_failure):
                failure = preserve_failure()
            else:
                failure = preserve_failure
        except BaseException as exc:
            # Preserving the source failure has precedence when one is already
            # authoritative. Otherwise retain the provider's preservation
            # failure while still running the continuation so teardown is not
            # skipped merely because the failure snapshot hook raised.
            failure = (
                source_failure if source_failure is not None else TwistedFailure(exc)
            )
        if failure is None:
            failure = source_failure
        try:
            result = continuation(value)
        except BaseException as exc:
            settle_failure(failure if failure is not None else TwistedFailure(exc))
            return None
        operation = _lifecycle_operation(result)
        if operation is None:
            if failure is not None:
                settle_failure(failure)
            else:
                settle_success(result)
            return None

        operation_done = False

        def operation_success(result_value: Any) -> Any:
            nonlocal operation_done
            if operation_done:
                return result_value
            operation_done = True
            if isinstance(result_value, TwistedFailure):
                settle_failure(failure if failure is not None else result_value)
            elif failure is not None:
                settle_failure(failure)
            else:
                settle_success(result_value)
            return result_value

        def operation_failure(operation_failure_value: Any) -> Any:
            nonlocal operation_done
            if operation_done:
                return operation_failure_value
            operation_done = True
            settle_failure(failure if failure is not None else operation_failure_value)
            # The destination observed the operation's failure; consume this
            # branch so a public timeout cannot leave a second unhandled Failure.
            return None

        try:
            operation.addCallbacks(operation_success, operation_failure)
        except BaseException as exc:
            try:
                operation.addCallbacks(operation_success, operation_failure)
            except BaseException:
                # Every observer registration was rejected. The operation's
                # outcome is unobservable; settle the destination instead of
                # leaving close callers waiting on a Deferred that can never
                # publish.
                settle_failure(failure if failure is not None else TwistedFailure(exc))
        return None

    # Close teardown must also run when an opening stage fails (including a
    # cancellation requested by close); the continuation decides which failure,
    # if any, remains authoritative. Returning None consumes the source branch;
    # ``chained`` retains the public result independently.
    try:
        source.addBoth(flatten)
    except BaseException:
        try:
            source.addBoth(flatten)
        except BaseException as retry_exc:
            # The source cannot even report completion. Surface the observer
            # rejection on the destination so shutdown remains bounded.
            settle_failure(TwistedFailure(retry_exc))
    return chained


class _SchedulerAttemptToken:
    """Frame-scoped lifecycle ownership reclaimable after its call unwinds."""

    __slots__ = ("pending", "thread_id")

    def __init__(self) -> None:
        self.thread_id = threading.get_ident()
        # A Deferred lifecycle callback outlives the call frame. Keep the close
        # reservation authoritative until that callback settles it; otherwise a
        # concurrent close could reclaim the same resources while the hook is
        # still running.
        self.pending = False

    @property
    def active(self) -> bool:
        """Whether the owning close attempt still holds this token."""
        if self.pending:
            return True
        try:
            frame = sys._current_frames().get(self.thread_id)  # noqa: SLF001
        except Exception:  # noqa: BLE001 - stale ownership must be reclaimable
            return False
        while frame is not None:
            try:
                if frame.f_locals.get("owner_token") is self:
                    return True
            except Exception:  # noqa: BLE001 - fail toward bounded reclamation
                return False
            frame = frame.f_back
        return False


class _SignalReceiver:
    """Invocation-unique, weak-referenceable signal receiver proxy."""

    __slots__ = ("__weakref__", "handler")

    def __init__(self, handler: Callable[..., Any]) -> None:
        self.handler = handler


class _ResponseSignalReceiver(_SignalReceiver):
    def __call__(self, response: Any, request: Any, spider: Any) -> Any:
        return self.handler(response, request, spider)


class _SpiderErrorSignalReceiver(_SignalReceiver):
    def __call__(self, failure: Any, response: Any, spider: Any) -> Any:
        return self.handler(failure, response, spider)


@dataclass(frozen=True, slots=True)
class _SignalLease:
    """One exact Scrapy/PyDispatcher registration owned by the scheduler."""

    manager: Any
    signal: Any
    receiver: _SignalReceiver
