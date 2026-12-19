"""Bounded adapters for synchronous backend SDK calls.

The bundled backend ABCs are intentionally synchronous.  Scrapy lifecycle,
item-pipeline, and signal hooks can return Deferreds, so those calls are moved
off the reactor thread here.  The worker operation is never force-killed on a
wait timeout: the ordered Deferred remains authoritative until it settles,
while the caller-facing Deferred fails fast with a typed timeout.

Scrapy's ``Scheduler.enqueue_request``, ``next_request`` and
``has_pending_requests`` methods cannot return Deferreds.  They do not use this
module; their synchronous latency contract is documented and their manager
retry sleeps are bounded separately.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from types import (
    BuiltinFunctionType,
    ClassMethodDescriptorType,
    GetSetDescriptorType,
    MemberDescriptorType,
    MethodDescriptorType,
    WrapperDescriptorType,
)
from typing import Any, TypeVar, cast

from twisted.internet.defer import Deferred
from twisted.internet.threads import deferToThread
from twisted.python.failure import Failure

from scrapy_extension.exceptions import BackendOperationTimeout

_T = TypeVar("_T")

_SAFE_EXCEPTION_NEW_TYPES = (
    BuiltinFunctionType,
    ClassMethodDescriptorType,
    MethodDescriptorType,
    WrapperDescriptorType,
)
_EXCEPTION_DESCRIPTOR_TYPES = (MemberDescriptorType, GetSetDescriptorType)
_BASE_EXCEPTION_INTERNAL_ATTRS = frozenset(
    {
        "args",
        "__traceback__",
        "__cause__",
        "__context__",
        "__suppress_context__",
        "__notes__",
        "__dict__",
        "__weakref__",
    }
)
_SCRUB_EXCEPTION_FIELDS = (
    ("__traceback__", None),
    ("__cause__", None),
    ("__context__", None),
    ("__suppress_context__", True),
)
_BASE_EXCEPTION_ARGS: Any = BaseException.__dict__["args"]
_UNSET = object()


def _submit_thread_with(
    submit: Callable[..., Deferred[Any]],
    function: Callable[..., Any],
    *args: Any,
    **kwargs: Any,
) -> Deferred[Any]:
    """Return a settled Deferred when thread submission is rejected synchronously.

    ``submit`` is supplied by the caller so each component keeps its module-level
    thread-submission seam.
    """
    try:
        return submit(function, *args, **kwargs)
    except BaseException as exc:
        failed: Deferred[Any] = Deferred()
        failed._reactor_submission_failure = "thread"  # type: ignore[attr-defined]
        failed.errback(exc)
        return failed


def _has_custom_exception_new(error_type: type[BaseException]) -> bool:
    """Return whether an exception class defines a non-builtin ``__new__``.

    Only C-level builtin/slot-descriptor ``__new__`` implementations are
    trusted to run without side effects. Python functions, callable objects,
    and unknown descriptors all count as custom.
    """
    for base in cast("Any", type.__getattribute__(error_type, "__mro__")):
        if base is BaseException:
            break
        candidate = cast("Any", type.__getattribute__(base, "__dict__")).get("__new__")
        if candidate is None:
            continue
        if type(candidate) in (staticmethod, classmethod):
            target = candidate.__func__
        else:
            target = candidate
        if type(target) not in _SAFE_EXCEPTION_NEW_TYPES:
            return True
    return False


def _exception_attribute_descriptors(
    error_type: type[BaseException],
) -> Iterator[Any]:
    """Yield C-level data descriptors that carry builtin/slot exception state."""
    for base in cast("Any", type.__getattribute__(error_type, "__mro__")):
        if base is BaseException:
            break
        namespace = cast("Any", type.__getattribute__(base, "__dict__"))
        for name, descriptor in namespace.items():
            if name in _BASE_EXCEPTION_INTERNAL_ATTRS:
                continue
            if type(descriptor) in _EXCEPTION_DESCRIPTOR_TYPES:
                yield descriptor


def _clone_exception(error: BaseException) -> BaseException | None:
    """Return a detached copy of a provider exception for one Deferred view.

    Provider exceptions are untrusted objects.  Preserve the public type,
    arguments, notes, C-level exception attributes (for example
    ``OSError.filename``, ``UnicodeDecodeError.object``, parser positions),
    Python ``__slots__`` state, and simple instance metadata without invoking
    a custom Python ``__new__`` or ``__init__`` and without sharing the
    original traceback graph.
    """
    try:
        error_type = type(error)
        if _has_custom_exception_new(error_type):
            return None
        args = _BASE_EXCEPTION_ARGS.__get__(error, error_type)
        if type(args) is not tuple:
            return None
        new = cast("Any", type.__getattribute__(error_type, "__new__"))
        copied = new(error_type, *args)
        if type(copied) is not error_type:
            return None
        BaseException.__init__(copied, *args)
        state = object.__getattribute__(error, "__dict__")
        if type(state) is dict:
            copied_state = object.__getattribute__(copied, "__dict__")
            if type(copied_state) is dict:
                for key, value in state.items():
                    if type(key) is str and key != "__notes__":
                        copied_state[key] = value
                notes = state.get("__notes__")
                if type(notes) is list:
                    copied_state["__notes__"] = [
                        note for note in notes if type(note) is str
                    ]
        for descriptor in _exception_attribute_descriptors(error_type):
            try:
                value = descriptor.__get__(error, error_type)
            except BaseException:
                readable = False
                value = None
            else:
                readable = True
            if not readable:
                continue
            try:
                current = descriptor.__get__(copied, error_type)
            except BaseException:
                current = _UNSET
            if current is value:
                # In particular ``OSError.filename2 is None`` is not
                # equivalent to assigning ``None`` to the slot: the latter
                # turns on the multi-file "a -> None" rendering.
                continue
            try:
                descriptor.__set__(copied, value)
            except BaseException:
                pass
        return copied
    except BaseException:
        return None


def _scrub_exception(error: BaseException) -> None:
    """Drop the provider traceback graph when an independent copy is impossible."""
    namespace = BaseException.__dict__
    for name, value in _SCRUB_EXCEPTION_FIELDS:
        try:
            cast("Any", namespace[name]).__set__(error, value)
        except BaseException:
            pass


def _independent_exception_pair(
    error: BaseException,
) -> tuple[BaseException, BaseException]:
    """Return two isolated exception objects for the ordered and public views."""
    first = _clone_exception(error)
    second = _clone_exception(error)
    _scrub_exception(error)
    return (
        first if first is not None else error,
        second if second is not None else error,
    )


def _isolated_failure(failure: Any) -> Any:
    """Return a distinct Twisted ``Failure`` with an independent exception copy."""
    try:
        if not isinstance(failure, Failure):
            return failure
        value = failure.value
        copied = _clone_exception(value) if isinstance(value, BaseException) else None
        if copied is None:
            if isinstance(value, BaseException):
                # A custom exception could not be cloned; scrub its traceback in
                # place so the bounded Failure cannot retain worker frame locals.
                _scrub_exception(value)
            isolated_value = value
        else:
            isolated_value = copied
        # Never reuse ``failure.tb``: Twisted also adopts ``value.__traceback__``
        # when an explicit ``tb`` is omitted, so both references must be clear.
        return Failure(isolated_value, failure.type, None)
    except BaseException:
        try:
            if isinstance(failure, Failure):
                if isinstance(failure.value, BaseException):
                    _scrub_exception(failure.value)
                failure.tb = None
        except BaseException:
            pass
        return failure


def _safe_errback(deferred: Deferred[Any], error: Any) -> None:
    """Settle an internal public view without letting user callbacks escape."""
    if deferred.called:
        return
    try:
        deferred.errback(error)
    except BaseException:
        # A caller callback is not lifecycle authority. It may reject the
        # notification (or a test double may deliberately raise); the Deferred
        # is nevertheless called and the accepted worker remains independent.
        pass


def _safe_callback(deferred: Deferred[Any], value: Any) -> None:
    """Notify a public view while isolating callback failures from its worker."""
    if deferred.called:
        return
    try:
        deferred.callback(value)
    except BaseException:
        pass


def _mark_deferred(deferred: Any, name: str, value: Any) -> None:
    """Attach an internal diagnostic marker without letting provider state fail."""
    try:
        setattr(deferred, name, value)
    except BaseException:
        pass


def _cancel_timer(timeout_call: Any | None) -> None:
    """Best-effort cancellation for an adapter-owned reactor timer."""
    if timeout_call is None:
        return
    try:
        if not timeout_call.active():
            return
    except BaseException:
        # A hostile timer handle cannot prove it is inactive; attempt cancel.
        pass
    try:
        timeout_call.cancel()
    except BaseException:
        pass


DEFAULT_REACTOR_IO_TIMEOUT_S = 5.0
MAX_REACTOR_IO_TIMEOUT_S = 60.0


def _reactor() -> Any:
    """Resolve Twisted's installed reactor lazily.

    Importing ``twisted.internet.reactor`` at package import time would install
    SelectReactor before Scrapy can honor ``TWISTED_REACTOR``.
    """
    from twisted.internet import reactor

    return reactor


def reactor_is_running() -> bool:
    """Return whether a Twisted reactor is currently dispatching callbacks."""
    return bool(getattr(_reactor(), "running", False))


def current_thread_is_reactor_thread() -> bool:
    """Return whether the caller itself is running on the reactor thread.

    The detector both reactor libraries and this package standardize on:
    ``twisted.python.threadable.isInIOThread`` is thread-local truth set by a
    running reactor, and the ``running`` pre-check keeps non-reactor contexts
    (scripts, tests, plain sync tools) from consulting Twisted thread state
    at all.
    """
    if not reactor_is_running():
        return False
    from twisted.python.threadable import isInIOThread

    # Twisted ships ``threadable`` without inline types; the shim keeps the
    # strict no-untyped-call boundary inside this one expression.
    return cast("Callable[[], bool]", isInIOThread)()


def defer_to_thread_ordered(
    function: Callable[..., _T],
    *args: Any,
    timeout: float,
    operation: str,
    **kwargs: Any,
) -> tuple[Deferred[_T], Deferred[_T]]:
    """Run one synchronous call in the thread pool and expose a bounded waiter.

    Returns ``(operation, bounded)``.  ``operation`` settles only when the SDK
    call really finishes and is suitable for an ordering chain.  ``bounded``
    mirrors its result unless the configured wait budget expires first.  A timed
    out SDK call is not cancelled because Python cannot safely stop a running
    thread; retaining the operation Deferred is what prevents later writes or
    lifecycle release from overtaking it.
    """
    # Allocate both views before submitting work.  The thread adapter and the
    # reactor timer are provider boundaries and may reject submission
    # synchronously (for example while the reactor is shutting down).  A failed
    # submission must still leave callers with settled Deferreds rather than an
    # opening/closing attempt that owns resources forever.
    operation_deferred: Deferred[_T] = Deferred()
    bounded: Deferred[_T] = Deferred()
    timed_out = False
    settled = False

    def finish_success(value: _T) -> _T:
        nonlocal settled
        settled = True
        if not timed_out and not bounded.called:
            _safe_callback(bounded, value)
        return value

    def finish_failure(failure: Any) -> Any:
        nonlocal settled
        settled = True
        if not timed_out and not bounded.called:
            _safe_errback(bounded, _isolated_failure(failure))
        # Keep the operation's original failure available to an ordering chain.
        return failure

    try:
        submitted = deferToThread(function, *args, **kwargs)
    except BaseException as exc:
        operation_error, bounded_error = _independent_exception_pair(exc)
        _mark_deferred(operation_deferred, "_reactor_submission_failure", "thread")
        _safe_errback(operation_deferred, operation_error)
        _safe_errback(bounded, bounded_error)
        return operation_deferred, bounded

    # The real worker Deferred is authoritative.  It is deliberately not
    # replaced with a wrapper: a running Python thread cannot be cancelled, so
    # ownership must remain tied to the worker's actual completion.
    operation_deferred = submitted
    try:
        operation_deferred.addCallbacks(finish_success, finish_failure)
    except BaseException as exc:
        # The worker was accepted even though this adapter could not attach its
        # mirror callbacks. Fail the caller-facing view now, but return the
        # worker Deferred unchanged so lifecycle owners can still fence its real
        # completion and never release its manager early.
        _mark_deferred(operation_deferred, "_reactor_callback_failure", True)
        timed_out = True
        _safe_errback(bounded, exc)
        return operation_deferred, bounded

    timeout_call: Any | None = None

    def expire() -> None:
        nonlocal timed_out, settled
        if settled or bounded.called:
            return
        timed_out = True
        _safe_errback(bounded, BackendOperationTimeout(operation, timeout))

    try:
        call_later: Any = _reactor().callLater
        timeout_call = call_later(timeout, expire)
    except BaseException as exc:
        _mark_deferred(operation_deferred, "_reactor_submission_failure", "timer")
        # The worker was accepted, so do not pretend it stopped: its Deferred
        # remains authoritative and all lifecycle owners continue to wait for it.
        # Only the caller-visible adapter setup failed synchronously.
        timed_out = True
        _safe_errback(bounded, exc)
        return operation_deferred, bounded

    def cancel_timeout(result: Any) -> Any:
        _cancel_timer(timeout_call)
        return result

    try:
        bounded.addBoth(cancel_timeout)
    except BaseException as exc:
        # Callback installation is another provider boundary. The timer and
        # worker remain authoritative; cancel the orphaned timer and settle the
        # public view instead of returning a Deferred that can wait forever.
        timed_out = True
        _cancel_timer(timeout_call)
        _safe_errback(bounded, exc)
    return operation_deferred, bounded


def bounded_deferred(
    source: Deferred[_T],
    *,
    timeout: float,
    operation: str,
) -> Deferred[_T]:
    """Apply a caller-visible timeout without cancelling ``source``."""
    bounded: Deferred[_T] = Deferred()
    timed_out = False
    settled = False

    def success(value: _T) -> _T:
        nonlocal settled
        settled = True
        if not timed_out and not bounded.called:
            _safe_callback(bounded, value)
        return value

    def failure(failure_value: Any) -> Any:
        nonlocal settled
        settled = True
        if not timed_out and not bounded.called:
            _safe_errback(bounded, _isolated_failure(failure_value))
        return failure_value

    try:
        source.addCallbacks(success, failure)
    except BaseException as exc:
        # ``source`` is owned by the caller and may already be executing. A
        # callback-attachment failure must not cancel or replace it, but the
        # bounded public view must still settle deterministically.
        timed_out = True
        _safe_errback(bounded, exc)
        return bounded

    timeout_call: Any | None = None

    def expire() -> None:
        nonlocal timed_out, settled
        if settled or bounded.called:
            return
        timed_out = True
        _safe_errback(bounded, BackendOperationTimeout(operation, timeout))

    try:
        call_later: Any = _reactor().callLater
        timeout_call = call_later(timeout, expire)
    except BaseException as exc:
        # ``source`` remains owned by its caller.  The bounded view reports the
        # adapter submission failure immediately without cancelling a source that
        # may already be executing.
        timed_out = True
        _safe_errback(bounded, exc)
        return bounded

    def cancel_timeout(result: Any) -> Any:
        _cancel_timer(timeout_call)
        return result

    try:
        bounded.addBoth(cancel_timeout)
    except BaseException as exc:
        timed_out = True
        _cancel_timer(timeout_call)
        _safe_errback(bounded, exc)
    return bounded


def defer_to_thread_bounded(
    function: Callable[..., _T],
    *args: Any,
    timeout: float,
    operation: str,
    **kwargs: Any,
) -> Deferred[_T]:
    """Run a synchronous call off-reactor and return its bounded Deferred."""
    operation_deferred, bounded = defer_to_thread_ordered(
        function,
        *args,
        timeout=timeout,
        operation=operation,
        **kwargs,
    )
    # ``bounded`` is the public result, but its authoritative worker can outlive
    # a timeout.  Observe that dropped operation independently; this must not be
    # attached to the public view or an in-time worker failure would be masked.
    try:
        operation_deferred.addErrback(lambda _failure: None)
    except BaseException:
        # The public view is already independent of this observer.  A broken
        # observer must not turn a settled caller result into a synchronous
        # lifecycle failure or cancel the accepted worker.
        pass
    return bounded


__all__ = [
    "DEFAULT_REACTOR_IO_TIMEOUT_S",
    "MAX_REACTOR_IO_TIMEOUT_S",
    "defer_to_thread_bounded",
    "defer_to_thread_ordered",
    "reactor_is_running",
]
