"""Round-9 coverage regressions for lifecycle guards and fallback boundaries."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest
from scrapy.http import Request
from twisted.internet.defer import Deferred
from twisted.python.failure import Failure as TwistedFailure

import scrapy_extension.core.types as core_types_module
import scrapy_extension.pipeline.pipeline as pipeline_module
import scrapy_extension.schedule.scheduler as scheduler_module
import scrapy_extension.utils.reactor as reactor_module
from scrapy_extension.dupefilter.dupefilter import BackendDupeFilter
from scrapy_extension.dupefilter.filters.memory_filter import MemoryMembershipFilter
from scrapy_extension.exceptions import QueueError
from scrapy_extension.pipeline.pipeline import BackendPipeline
from scrapy_extension.schedule._dupefilter_compat import _call_dupefilter_open
from scrapy_extension.schedule._lifecycle import _chain_lifecycle_result
from scrapy_extension.schedule.scheduler import (
    BackendScheduler,
    _BackendDownloadFailureErrback,
)


class _EffectThenRaiseOnceDeferred(Deferred[Any]):
    """Register an observer, raise once, then accept the retry attachment."""

    def __init__(self, *methods: str) -> None:
        super().__init__()
        self._methods = set(methods)
        self._raised = False

    def _maybe_raise(self, method: str) -> None:
        if method in self._methods and not self._raised:
            self._raised = True
            raise RuntimeError(f"{method} effect then raise")

    def addCallbacks(self, *args: Any, **kwargs: Any) -> Deferred[Any]:
        result = super().addCallbacks(*args, **kwargs)
        self._maybe_raise("addCallbacks")
        return result

    def addBoth(self, *args: Any, **kwargs: Any) -> Deferred[Any]:
        result = super().addBoth(*args, **kwargs)
        self._maybe_raise("addBoth")
        return result

    def addCallback(self, *args: Any, **kwargs: Any) -> Deferred[Any]:
        result = super().addCallback(*args, **kwargs)
        self._maybe_raise("addCallback")
        return result

    def addErrback(self, *args: Any, **kwargs: Any) -> Deferred[Any]:
        result = super().addErrback(*args, **kwargs)
        self._maybe_raise("addErrback")
        return result


class _RejectingDeferred(Deferred[Any]):
    """Reject selected observer registrations before they take effect."""

    def __init__(
        self,
        methods: tuple[str, ...] = ("addCallbacks",),
        reject_count: int = 2,
        *,
        on_reject: Any = None,
        on_add_callbacks: Any = None,
    ) -> None:
        super().__init__()
        self._methods = set(methods)
        self._remaining = reject_count
        self._on_reject = on_reject
        self._on_add_callbacks = on_add_callbacks
        self._add_callbacks_seen = False

    def _maybe_reject(self, method: str) -> None:
        if method in self._methods and self._remaining:
            self._remaining -= 1
            if self._on_reject is not None:
                self._on_reject(method)
            raise RuntimeError(f"{method} registration rejected")

    def addCallbacks(self, *args: Any, **kwargs: Any) -> Deferred[Any]:
        if self._on_add_callbacks is not None and not self._add_callbacks_seen:
            self._add_callbacks_seen = True
            self._on_add_callbacks()
        self._maybe_reject("addCallbacks")
        return super().addCallbacks(*args, **kwargs)

    def addCallback(self, *args: Any, **kwargs: Any) -> Deferred[Any]:
        self._maybe_reject("addCallback")
        return super().addCallback(*args, **kwargs)

    def addErrback(self, *args: Any, **kwargs: Any) -> Deferred[Any]:
        self._maybe_reject("addErrback")
        return super().addErrback(*args, **kwargs)

    def addBoth(self, *args: Any, **kwargs: Any) -> Deferred[Any]:
        self._maybe_reject("addBoth")
        return super().addBoth(*args, **kwargs)


class _RejectingBothDeferred(Deferred[Any]):
    def __init__(self, *, on_add_both: Any = None) -> None:
        super().__init__()
        self._on_add_both = on_add_both

    def addBoth(self, *args: Any, **kwargs: Any) -> Deferred[Any]:
        del args, kwargs
        if self._on_add_both is not None:
            self._on_add_both()
        raise RuntimeError("addBoth rejected")


class _RejectingErrbackDeferred(Deferred[Any]):
    def addErrback(self, *args: Any, **kwargs: Any) -> Deferred[Any]:
        del args, kwargs
        raise RuntimeError("errback rejected")


class _ErrbackRaisingDeferred(Deferred[Any]):
    def errback(self, *args: Any, **kwargs: Any) -> Deferred[Any]:
        del args, kwargs
        raise RuntimeError("errback rejected")


class _EffectThenRejectBothDeferred(Deferred[Any]):
    def addBoth(self, callback: Any, *args: Any, **kwargs: Any) -> Any:
        result = super().addBoth(callback, *args, **kwargs)
        raise RuntimeError("tail addBoth rejected")


class _ImmediateTail:
    def addBoth(self, callback: Any, *args: Any, **kwargs: Any) -> Any:
        del args, kwargs
        return callback(None)


class _CapturingCallbacksDeferred(Deferred[Any]):
    def __init__(self) -> None:
        super().__init__()
        self.pairs: list[tuple[Any, Any]] = []

    def addCallbacks(self, *args: Any, **kwargs: Any) -> Deferred[Any]:
        del kwargs
        callback = args[0] if len(args) > 0 else None
        errback = args[1] if len(args) > 1 else None
        self.pairs.append((callback, errback))
        return self


class _Stats:
    def __init__(self) -> None:
        self.counts: dict[str, int] = {}

    def inc_value(self, key: str, **kwargs: object) -> None:
        del kwargs
        self.counts[key] = self.counts.get(key, 0) + 1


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


def _errors(deferred: Deferred[Any]) -> list[BaseException]:
    errors: list[BaseException] = []
    deferred.addErrback(lambda failure: errors.append(failure.value))
    return errors


def _mirror_bounded(source: Deferred[Any], **_kwargs: Any) -> Deferred[Any]:
    view: Deferred[Any] = Deferred()
    source.addCallbacks(
        lambda value: view.callback(value) if not view.called else value,
        lambda failure: view.errback(failure) if not view.called else None,
    )
    return view


def _pipeline() -> BackendPipeline:
    return BackendPipeline(MagicMock(name="manager"), max_storage_errors=None)


# ---------------------------------------------------------------------------
# Pipeline safety helpers and serialization
# ---------------------------------------------------------------------------


def test_safe_name_helpers_fall_back_for_hostile_inputs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert pipeline_module._safe_class_name(object()) == "object"

    class _UnavailableType:
        def __call__(self, value: Any) -> type:
            del value
            raise RuntimeError("type dispatch unavailable")

    monkeypatch.setattr(core_types_module, "type", _UnavailableType(), raising=False)
    assert pipeline_module._safe_type_name(object()) == "object"


def test_serialize_item_treats_probe_failure_as_unsupported(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _raise(_item: Any) -> bool:
        raise RuntimeError("item probe unavailable")

    monkeypatch.setattr(pipeline_module, "is_item", _raise)
    pipeline = _pipeline()

    with pytest.raises(TypeError, match="Unsupported pipeline item type"):
        pipeline._serialize_item(object())


# ---------------------------------------------------------------------------
# Pipeline close/open fallback and observer rejection paths
# ---------------------------------------------------------------------------


def test_async_close_waiting_for_open_records_open_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(pipeline_module, "reactor_is_running", lambda: True)
    opening: Deferred[Any] = Deferred()
    recursive: Deferred[Any] = Deferred()
    recursive.callback(None)
    pipeline = _pipeline()
    spider = SimpleNamespace(name="open-failure", crawler=None)
    pipeline._opening = True
    pipeline._opening_generation = 1
    pipeline._opening_operation = opening
    calls: list[Any] = []
    original = pipeline._close_spider_async

    def close_spider_async(spider_arg: Any) -> Deferred[Any]:
        calls.append(spider_arg)
        if len(calls) == 1:
            return original(spider_arg)
        return recursive

    monkeypatch.setattr(pipeline, "_close_spider_async", close_spider_async)
    closing = close_spider_async(spider)
    assert isinstance(closing, Deferred)
    errors = _errors(closing)

    opening.errback(RuntimeError("open failed"))

    assert len(calls) == 2
    assert errors
    assert str(errors[0]) == "open failed"
    assert pipeline._opening is False
    assert pipeline._opening_failure is not None


def test_async_close_waiting_for_open_preserves_external_open_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(pipeline_module, "reactor_is_running", lambda: True)
    opening: Deferred[Any] = Deferred()
    recursive: Deferred[Any] = Deferred()
    recursive.callback(None)
    pipeline = _pipeline()
    spider = SimpleNamespace(name="external-open-failure", crawler=None)
    pipeline._opening = True
    pipeline._opening_generation = 1
    pipeline._opening_operation = opening
    calls: list[Any] = []
    original = pipeline._close_spider_async

    def close_spider_async(spider_arg: Any) -> Deferred[Any]:
        calls.append(spider_arg)
        if len(calls) == 1:
            return original(spider_arg)
        return recursive

    monkeypatch.setattr(pipeline, "_close_spider_async", close_spider_async)
    closing = close_spider_async(spider)
    errors = _errors(closing)

    pipeline._opening = False
    opening.errback(RuntimeError("late open failure"))

    assert len(calls) == 2
    assert errors
    assert str(errors[0]) == "late open failure"
    assert pipeline._opening_failure is None


def test_async_close_preserves_open_failure_when_teardown_observer_rejected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(pipeline_module, "reactor_is_running", lambda: True)
    opening: Deferred[Any] = Deferred()
    rejecting = _RejectingBothDeferred()
    pipeline = _pipeline()
    spider = SimpleNamespace(name="teardown-rejected", crawler=None)
    pipeline._opening = True
    pipeline._opening_generation = 1
    pipeline._opening_operation = opening
    calls: list[Any] = []
    original = pipeline._close_spider_async

    def close_spider_async(spider_arg: Any) -> Deferred[Any]:
        calls.append(spider_arg)
        if len(calls) == 1:
            return original(spider_arg)
        return rejecting

    monkeypatch.setattr(pipeline, "_close_spider_async", close_spider_async)
    closing = close_spider_async(spider)
    errors = _errors(closing)

    opening.errback(RuntimeError("open failed before teardown"))

    assert len(calls) == 2
    assert errors
    assert str(errors[0]) == "open failed before teardown"


def test_async_close_open_attach_failure_uses_failed_open_result() -> None:
    opening = _RejectingBothDeferred()
    opening.errback(RuntimeError("open failed in worker"))
    pipeline = _pipeline()
    spider = SimpleNamespace(name="attach-failure", crawler=None)
    pipeline._opening = True
    pipeline._opening_generation = 1
    pipeline._opening_operation = opening

    closing = pipeline._close_spider_async(spider)
    errors = _errors(closing)

    assert errors
    assert "addBoth rejected" in str(errors[0])
    assert pipeline._opening is False
    assert pipeline._opening_operation is None
    assert pipeline._opening_failure is not None
    assert str(pipeline._opening_failure.value) == "open failed in worker"


def test_async_close_open_attach_failure_skips_replaced_operation() -> None:
    pipeline = _pipeline()
    spider = SimpleNamespace(name="attach-replaced", crawler=None)
    sentinel = object()

    def replace_operation() -> None:
        pipeline._opening_operation = sentinel

    opening = _RejectingBothDeferred(on_add_both=replace_operation)
    pipeline._opening = True
    pipeline._opening_generation = 1
    pipeline._opening_operation = opening

    closing = pipeline._close_spider_async(spider)
    errors = _errors(closing)

    assert errors
    assert "addBoth rejected" in str(errors[0])
    assert pipeline._opening is True
    assert pipeline._opening_operation is sentinel


def test_async_close_open_attach_failure_tolerates_result_errback_rejection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(pipeline_module, "Deferred", _ErrbackRaisingDeferred)
    opening = _RejectingBothDeferred()
    pipeline = _pipeline()
    spider = SimpleNamespace(name="attach-result-rejected", crawler=None)
    pipeline._opening = True
    pipeline._opening_generation = 1
    pipeline._opening_operation = opening

    closing = pipeline._close_spider_async(spider)

    assert isinstance(closing, Deferred)
    assert closing.called is False
    assert pipeline._opening is True
    assert pipeline._opening_operation is opening


def test_async_close_tail_bind_failure_settles_public_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(pipeline_module, "reactor_is_running", lambda: True)
    operation: Deferred[Any] = Deferred()
    bounded: Deferred[Any] = Deferred()
    monkeypatch.setattr(
        pipeline_module,
        "defer_to_thread_ordered",
        lambda *_args, **_kwargs: (operation, bounded),
    )
    pipeline = _pipeline()
    spider = SimpleNamespace(name="tail-bind-failure", crawler=None)
    tail = _EffectThenRejectBothDeferred()
    tail.callback(None)
    pipeline._async_tail = tail

    closing = pipeline._close_spider_async(spider)
    errors = _errors(closing)

    assert errors
    assert "tail addBoth rejected" in str(errors[0])
    assert pipeline._closing is True
    assert pipeline._close_async_pending is True


def test_async_close_tail_bind_failure_tolerates_public_errback_rejection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(pipeline_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(pipeline_module, "Deferred", _ErrbackRaisingDeferred)
    operation: Deferred[Any] = Deferred()
    bounded: Deferred[Any] = Deferred()
    monkeypatch.setattr(
        pipeline_module,
        "defer_to_thread_ordered",
        lambda *_args, **_kwargs: (operation, bounded),
    )
    pipeline = _pipeline()
    spider = SimpleNamespace(name="tail-public-errback-rejected", crawler=None)
    tail = _EffectThenRejectBothDeferred()
    tail.callback(None)
    pipeline._async_tail = tail

    closing = pipeline._close_spider_async(spider)

    assert isinstance(closing, Deferred)
    assert closing.called is False


def test_async_close_tail_bind_failure_skips_already_settled_public_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(pipeline_module, "reactor_is_running", lambda: True)
    operation: Deferred[Any] = Deferred()
    bounded: Deferred[Any] = Deferred()
    bounded.callback(None)
    monkeypatch.setattr(
        pipeline_module,
        "defer_to_thread_ordered",
        lambda *_args, **_kwargs: (operation, bounded),
    )
    pipeline = _pipeline()
    spider = SimpleNamespace(name="tail-already-settled", crawler=None)
    tail = _EffectThenRejectBothDeferred()
    tail.callback(None)
    pipeline._async_tail = tail

    closing = pipeline._close_spider_async(spider)

    assert isinstance(closing, Deferred)
    assert closing.called is True
    assert closing.result is None


def test_async_close_submission_failure_tolerates_errback_rejection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(pipeline_module, "reactor_is_running", lambda: True)
    operation = _RejectingErrbackDeferred()
    operation._reactor_submission_failure = "thread"  # type: ignore[attr-defined]
    bounded: Deferred[Any] = Deferred()
    monkeypatch.setattr(
        pipeline_module,
        "defer_to_thread_ordered",
        lambda *_args, **_kwargs: (operation, bounded),
    )
    pipeline = _pipeline()
    spider = SimpleNamespace(name="submission-failure", crawler=None)
    pipeline._async_tail = _ImmediateTail()

    closing = pipeline._close_spider_async(spider)

    assert isinstance(closing, Deferred)
    assert closing.called is False
    assert pipeline._closing is False
    assert pipeline._close_async_pending is False


def test_item_async_tail_attachment_rejection_when_start_already_ran(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    operation: Deferred[Any] = Deferred()
    operation.callback(None)
    bounded: Deferred[Any] = Deferred()
    bounded.callback(None)
    monkeypatch.setattr(
        pipeline_module,
        "defer_to_thread_ordered",
        lambda *_args, **_kwargs: (operation, bounded),
    )
    pipeline = _pipeline()
    spider = SimpleNamespace(name="item-tail-rejected", crawler=None)
    pipeline._opened = True
    pipeline._opened_spider = spider
    tail = _EffectThenRejectBothDeferred()
    tail.callback(None)
    pipeline._async_tail = tail

    with pytest.raises(RuntimeError, match="tail addBoth rejected"):
        pipeline._process_item_async({"value": 1}, spider)

    assert pipeline._pending_item_admissions == set()


# ---------------------------------------------------------------------------
# Lifecycle flatten duplicate operation callbacks
# ---------------------------------------------------------------------------


def test_lifecycle_operation_success_duplicate_returns_value() -> None:
    source: Deferred[Any] = Deferred()
    operation = _CapturingCallbacksDeferred()
    chained = _chain_lifecycle_result(source, lambda _value: operation)
    source.callback("opened")
    assert operation.pairs
    success, _failure = operation.pairs[-1]

    assert success("first") == "first"
    assert success("second") == "second"
    assert chained.called
    assert chained.result == "first"


def test_lifecycle_operation_failure_duplicate_returns_failure() -> None:
    source: Deferred[Any] = Deferred()
    operation = _CapturingCallbacksDeferred()
    chained = _chain_lifecycle_result(source, lambda _value: operation)
    chained.addErrback(lambda _failure: None)
    source.callback("opened")
    assert operation.pairs
    _success, failure = operation.pairs[-1]
    first = TwistedFailure(RuntimeError("operation failed"))
    second = TwistedFailure(RuntimeError("duplicate failure"))

    assert failure(first) is None
    assert failure(second) is second
    assert chained.called


# ---------------------------------------------------------------------------
# Dupefilter open signature fallback
# ---------------------------------------------------------------------------


def test_dupefilter_open_signature_failure_uses_spider_call() -> None:
    class _NoSignatureOpen:
        def __init__(self) -> None:
            self.calls: list[Any] = []

        @property
        def __signature__(self) -> Any:
            raise ValueError("signature unavailable")

        def __call__(self, spider: Any) -> str:
            self.calls.append(spider)
            return "opened"

    class _NoSignatureDupeFilter(BackendDupeFilter):
        def __init__(self) -> None:
            super().__init__(None, membership_filter=MemoryMembershipFilter())
            self.open = _NoSignatureOpen()

    dupefilter = _NoSignatureDupeFilter()
    spider = SimpleNamespace(name="spider")
    assert _call_dupefilter_open(dupefilter, spider) == "opened"
    assert dupefilter.open.calls == [spider]


# ---------------------------------------------------------------------------
# Reactor failure isolation fallback branches
# ---------------------------------------------------------------------------


def test_isolated_failure_scrubs_uncloneable_exception() -> None:
    class _CallableNew:
        def __call__(self, cls: type[BaseException], *args: object) -> Any:
            return Exception.__new__(cls, *args)

    class _UncloneableError(Exception):
        __new__ = _CallableNew()  # type: ignore[assignment]

    error = _UncloneableError("failed")
    try:
        raise error
    except _UncloneableError:
        pass
    failure = TwistedFailure(error)

    isolated = reactor_module._isolated_failure(failure)

    assert isinstance(isolated, TwistedFailure)
    assert isolated is not failure
    assert isolated.value is error
    assert isolated.tb is None
    assert error.__traceback__ is None


def test_isolated_failure_preserves_non_exception_value() -> None:
    failure = TwistedFailure(ValueError, "not-an-instance", None)

    isolated = reactor_module._isolated_failure(failure)

    assert isinstance(isolated, TwistedFailure)
    assert isolated is not failure
    assert isolated.value is failure.value
    assert isolated.type == failure.type


def test_isolated_failure_scrubs_when_clone_and_construction_fail(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    error = RuntimeError("worker failed")
    failure = TwistedFailure(error)
    failure.tb = object()  # type: ignore[assignment]

    def _fail_clone(_error: BaseException) -> BaseException | None:
        raise RuntimeError("clone failed")

    monkeypatch.setattr(reactor_module, "_clone_exception", _fail_clone)

    isolated = reactor_module._isolated_failure(failure)

    assert isolated is failure
    assert failure.tb is None
    assert error.__traceback__ is None


def test_isolated_failure_tolerates_scrub_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    failure = TwistedFailure(RuntimeError("worker failed"))

    def _fail_clone(_error: BaseException) -> BaseException | None:
        raise RuntimeError("clone failed")

    def _fail_scrub(_error: BaseException) -> None:
        raise RuntimeError("scrub failed")

    monkeypatch.setattr(reactor_module, "_clone_exception", _fail_clone)
    monkeypatch.setattr(reactor_module, "_scrub_exception", _fail_scrub)

    assert reactor_module._isolated_failure(failure) is failure


def test_isolated_failure_skips_scrub_for_non_exception_value_after_error() -> None:
    class _RaisingValueFailure(TwistedFailure):
        def __init__(self) -> None:
            object.__setattr__(self, "_armed", False)
            super().__init__(RuntimeError("worker failed"))
            object.__setattr__(self, "_reads", 0)
            object.__setattr__(self, "_armed", True)

        def __getattribute__(self, name: str) -> Any:
            if name == "value" and object.__getattribute__(self, "_armed"):
                reads = object.__getattribute__(self, "_reads")
                object.__setattr__(self, "_reads", reads + 1)
                if reads == 0:
                    raise RuntimeError("value read failed")
                return "not-an-exception"
            return super().__getattribute__(name)

    failure = _RaisingValueFailure()

    assert reactor_module._isolated_failure(failure) is failure
    assert failure.tb is None


def test_isolated_failure_returns_non_failure_masquerade() -> None:
    class _SpoofedFailure:
        def __init__(self) -> None:
            self._class_reads = 0

        @property
        def __class__(self) -> type:
            self._class_reads += 1
            return TwistedFailure if self._class_reads == 1 else object

        @property
        def value(self) -> Any:
            raise RuntimeError("value unavailable")

    failure = _SpoofedFailure()

    assert reactor_module._isolated_failure(failure) is failure
    assert failure._class_reads == 2


# ---------------------------------------------------------------------------
# Download-failure errback settlement rejection
# ---------------------------------------------------------------------------


def test_download_failure_errback_preserves_user_failure_when_nack_raises() -> None:
    scheduler = MagicMock(name="scheduler")
    scheduler._nack_request_token.side_effect = RuntimeError("nack failed")
    request = Request("https://example.com/failure")
    failure = SimpleNamespace(request=request)

    def original(_failure: Any) -> Any:
        raise KeyboardInterrupt("user errback failed")

    wrapper = _BackendDownloadFailureErrback(scheduler, original)
    with pytest.raises(KeyboardInterrupt, match="user errback failed"):
        wrapper(failure)

    scheduler._nack_request_token.assert_called_once_with(
        request,
        log_message="Failed to nack message after download failure",
    )


def test_download_failure_errback_tolerates_settlement_rejection() -> None:
    scheduler = MagicMock(name="scheduler")
    scheduler._nack_request_token.side_effect = RuntimeError("nack failed")
    request = Request("https://example.com/failure")
    failure = SimpleNamespace(request=request)
    result = _RejectingDeferred(("addCallbacks",), reject_count=2)

    wrapper = _BackendDownloadFailureErrback(scheduler, lambda _failure: result)
    assert wrapper(failure) is result
    scheduler._nack_request_token.assert_called_once_with(
        request,
        log_message="Failed to nack message after download failure",
    )


# ---------------------------------------------------------------------------
# Scheduler settlement duplicate guards
# ---------------------------------------------------------------------------


def test_settle_token_ordered_duplicate_failure_returns_outcome(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    worker: Deferred[Any] = Deferred()
    bounded = _CapturingCallbacksDeferred()
    monkeypatch.setattr(
        scheduler_module,
        "defer_to_thread_ordered",
        lambda *_args, **_kwargs: (worker, bounded),
    )
    stats = _Stats()
    scheduler = BackendScheduler(
        MagicMock(name="manager"),
        stats=stats,  # type: ignore[arg-type]
        owns_connection_manager=False,
    )
    scheduler._queue = MagicMock(name="queue")

    ordered = scheduler._settle_token_async_ordered(
        "token",
        negative=True,
        log_message="nack failed",
    )
    assert ordered is not None
    operation, public = ordered
    assert public is bounded
    failure = bounded.pairs[-1][1]
    first = TwistedFailure(QueueError("broker down", operation="nack"))
    second = TwistedFailure(RuntimeError("duplicate failure"))

    assert failure(first) is False
    assert failure(second) is False
    assert stats.counts.get("scheduler/nack_error") == 1
    operation.callback(None)


def test_settle_token_async_duplicate_authoritative_success_runs_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    worker = _EffectThenRaiseOnceDeferred("addCallback")
    bounded: Deferred[Any] = Deferred()
    monkeypatch.setattr(
        scheduler_module,
        "defer_to_thread_ordered",
        lambda *_args, **_kwargs: (worker, bounded),
    )
    scheduler = BackendScheduler(
        MagicMock(name="manager"),
        owns_connection_manager=False,
    )
    scheduler._queue = MagicMock(name="queue")
    calls: list[int] = []

    public = scheduler._settle_token_async(
        "token",
        negative=False,
        log_message="ack failed",
        on_authoritative_success=lambda: calls.append(1),
    )

    assert public is bounded
    worker.callback(None)
    assert calls == [1]


# ---------------------------------------------------------------------------
# Scheduler open duplicate guards and attachment fallbacks
# ---------------------------------------------------------------------------


def test_open_publish_success_duplicate_returns_value(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workers = _Workers()
    workers.preset.append(Deferred())
    worker_one = _EffectThenRaiseOnceDeferred("addCallbacks")
    workers.preset.append(worker_one)
    monkeypatch.setattr(scheduler_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(scheduler_module, "_submit_thread", workers.submit)
    monkeypatch.setattr(scheduler_module, "bounded_deferred", _mirror_bounded)
    queue = MagicMock(name="queue")
    monkeypatch.setattr(
        scheduler_module,
        "BackendQueue",
        lambda **_kwargs: queue,
    )
    scheduler = BackendScheduler(
        MagicMock(name="manager"),
        owns_connection_manager=False,
    )
    spider = SimpleNamespace(name="publish-success-duplicate", crawler=None)

    opening = scheduler.open(spider)
    assert isinstance(opening, Deferred)
    workers.complete(0)
    assert len(workers.calls) == 2
    workers.complete(1)

    assert opening.called
    assert scheduler._queue is queue
    assert scheduler._lifecycle_state == "open"


def test_open_publish_failure_duplicate_returns_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workers = _Workers()
    workers.preset.append(Deferred())
    workers.preset.append(_EffectThenRaiseOnceDeferred("addCallbacks"))
    monkeypatch.setattr(scheduler_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(scheduler_module, "_submit_thread", workers.submit)
    monkeypatch.setattr(scheduler_module, "bounded_deferred", _mirror_bounded)
    scheduler = BackendScheduler(
        MagicMock(name="manager"),
        owns_connection_manager=False,
    )
    scheduler._cleanup_after_open_failure = lambda _reason: None  # type: ignore[method-assign]
    spider = SimpleNamespace(name="publish-failure-duplicate", crawler=None)

    opening = scheduler.open(spider)
    assert isinstance(opening, Deferred)
    errors = _errors(opening)
    workers.complete(0)
    worker_one = workers.deferreds[1]
    worker_one.addErrback(lambda _failure: None)
    worker_one.errback(RuntimeError("queue construction failed"))

    assert errors
    assert str(errors[0]) == "queue construction failed"
    assert scheduler._opening_failure is not None


def test_open_warmup_failure_duplicate_returns_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workers = _Workers()
    warmup = _EffectThenRaiseOnceDeferred("addCallbacks")
    workers.preset.append(warmup)
    monkeypatch.setattr(scheduler_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(scheduler_module, "_submit_thread", workers.submit)
    monkeypatch.setattr(scheduler_module, "bounded_deferred", _mirror_bounded)
    scheduler = BackendScheduler(
        MagicMock(name="manager"),
        owns_connection_manager=False,
    )
    scheduler._cleanup_after_open_failure = lambda _reason: None  # type: ignore[method-assign]
    spider = SimpleNamespace(name="warmup-failure-duplicate", crawler=None)

    opening = scheduler.open(spider)
    assert isinstance(opening, Deferred)
    errors = _errors(opening)
    workers.deferreds[0].errback(RuntimeError("warmup failed"))

    assert errors
    assert str(errors[0]) == "warmup failed"
    assert scheduler._opening_failure is not None


def test_generic_open_failure_duplicate_returns_failure() -> None:
    open_result = _EffectThenRaiseOnceDeferred("addCallbacks")
    dupefilter = SimpleNamespace(
        open=MagicMock(return_value=open_result),
        close=MagicMock(),
    )
    scheduler = BackendScheduler(
        MagicMock(name="manager"),
        dupefilter=dupefilter,
        owns_connection_manager=False,
    )
    scheduler._cleanup_after_open_failure = lambda _reason: None  # type: ignore[method-assign]
    spider = SimpleNamespace(name="generic-failure-duplicate", crawler=None)

    opening = scheduler.open(spider)
    assert isinstance(opening, Deferred)
    errors = _errors(opening)
    open_result.errback(RuntimeError("dupefilter open failed"))

    assert errors
    assert str(errors[0]) == "dupefilter open failed"
    assert scheduler._opening_failure is not None


def test_generic_open_observer_rejection_fences_provider_deferred() -> None:
    open_result = _RejectingDeferred(("addCallbacks",), reject_count=2)
    dupefilter = SimpleNamespace(
        open=MagicMock(return_value=open_result),
        close=MagicMock(),
    )
    scheduler = BackendScheduler(
        MagicMock(name="manager"),
        dupefilter=dupefilter,
        owns_connection_manager=False,
    )
    spider = SimpleNamespace(name="generic-observer-rejected", crawler=None)

    opening = scheduler.open(spider)

    assert isinstance(opening, Deferred)
    errors = _errors(opening)
    assert errors
    assert "addCallbacks registration rejected" in str(errors[0])
    assert scheduler._opening_operation is open_result


def test_generic_open_observer_rejection_keeps_external_operation() -> None:
    scheduler_holder: list[BackendScheduler] = []
    sentinel = object()

    def replace_operation() -> None:
        scheduler_holder[0]._opening_operation = sentinel

    open_result = _RejectingDeferred(
        ("addCallbacks",),
        reject_count=2,
        on_reject=lambda _method: replace_operation(),
    )
    dupefilter = SimpleNamespace(
        open=MagicMock(return_value=open_result),
        close=MagicMock(),
    )
    scheduler = BackendScheduler(
        MagicMock(name="manager"),
        dupefilter=dupefilter,
        owns_connection_manager=False,
    )
    scheduler_holder.append(scheduler)
    spider = SimpleNamespace(name="generic-external-operation", crawler=None)

    opening = scheduler.open(spider)

    assert isinstance(opening, Deferred)
    errors = _errors(opening)
    assert errors
    assert scheduler._opening_operation is sentinel


def _generic_bridge_rejected_scheduler(
    *,
    on_add_callbacks: Any = None,
) -> tuple[BackendScheduler, _RejectingDeferred, SimpleNamespace]:
    open_result = _RejectingDeferred(
        ("addBoth",),
        reject_count=2,
        on_add_callbacks=on_add_callbacks,
    )
    dupefilter = SimpleNamespace(
        open=MagicMock(return_value=open_result),
        close=MagicMock(),
    )
    scheduler = BackendScheduler(
        MagicMock(name="manager"),
        dupefilter=dupefilter,
        owns_connection_manager=False,
    )
    spider = SimpleNamespace(name="generic-bridge-rejected", crawler=None)
    return scheduler, open_result, spider


def test_generic_open_authority_bridge_failure_restores_authority(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(scheduler_module, "reactor_is_running", lambda: False)
    scheduler, open_result, spider = _generic_bridge_rejected_scheduler()

    returned = scheduler.open(spider)

    assert returned is open_result
    assert isinstance(returned, Deferred)
    assert isinstance(scheduler._opening_operation, Deferred)
    assert scheduler._opening_operation is open_result


def test_generic_open_authority_bridge_failure_skips_external_operation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(scheduler_module, "reactor_is_running", lambda: False)
    sentinel = object()
    holder: list[BackendScheduler] = []

    def replace_operation() -> None:
        holder[0]._opening_operation = sentinel

    scheduler, open_result, spider = _generic_bridge_rejected_scheduler(
        on_add_callbacks=replace_operation
    )
    holder.append(scheduler)

    returned = scheduler.open(spider)

    assert returned is open_result
    assert scheduler._opening_operation is sentinel


def test_generic_open_authority_bridge_failure_keeps_settled_gate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(scheduler_module, "reactor_is_running", lambda: False)
    holder: list[BackendScheduler] = []
    gates: list[Deferred[Any]] = []

    def settle_gate() -> None:
        opening = holder[0]._opening_operation
        if isinstance(opening, Deferred) and not opening.called:
            gates.append(opening)
            opening.callback(None)

    scheduler, open_result, spider = _generic_bridge_rejected_scheduler(
        on_add_callbacks=settle_gate
    )
    holder.append(scheduler)

    returned = scheduler.open(spider)

    assert returned is open_result
    assert gates
    assert gates[0].called is True
    assert scheduler._opening_operation is open_result


# ---------------------------------------------------------------------------
# Scheduler close duplicate guards and opening replacement
# ---------------------------------------------------------------------------


def test_close_opening_operation_replaced_skips_opening_barrier(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(scheduler_module, "reactor_is_running", lambda: False)
    scheduler = BackendScheduler(
        MagicMock(name="manager"),
        owns_connection_manager=False,
    )
    opening: Deferred[Any] = Deferred()
    scheduler._lifecycle_state = scheduler_module._LIFECYCLE_OPENING
    scheduler._opening_settled = False
    scheduler._opening_operation = opening

    closing = scheduler.close("finished")
    assert isinstance(closing, Deferred)
    scheduler._opening_operation = None
    opening.callback(None)

    assert closing.called
    assert scheduler._lifecycle_state == scheduler_module._LIFECYCLE_CLOSED


def test_close_queue_worker_duplicate_failure_returns_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workers = _Workers()
    worker = _EffectThenRaiseOnceDeferred("addCallbacks")
    workers.preset.append(worker)
    monkeypatch.setattr(scheduler_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(scheduler_module, "_submit_thread", workers.submit)
    monkeypatch.setattr(scheduler_module, "bounded_deferred", _mirror_bounded)
    scheduler = BackendScheduler(
        MagicMock(name="manager"),
        owns_connection_manager=False,
    )
    scheduler._queue = MagicMock(name="queue")

    closing = scheduler.close("finished")
    assert isinstance(closing, Deferred)
    errors = _errors(closing)
    workers.deferreds[0].errback(QueueError("queue close failed"))

    assert errors
    assert str(errors[0]) == "queue close failed"
    assert scheduler._lifecycle_state == "closing"


def _backend_dupefilter(reason_result: Deferred[Any] | None = None) -> Any:
    class _LifecycleDupeFilter(BackendDupeFilter):
        def __init__(self) -> None:
            super().__init__(None, membership_filter=MemoryMembershipFilter())

        def close(self, reason: str) -> Any:
            del reason
            return reason_result

    return _LifecycleDupeFilter()


def test_close_backend_dupefilter_duplicate_callback_guard(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workers = _Workers()
    workers.preset.append(Deferred())
    operation = _EffectThenRaiseOnceDeferred("addCallback")
    dupefilter = BackendDupeFilter(
        None,
        membership_filter=MemoryMembershipFilter(),
    )
    dupefilter._release_authoritative_async = MagicMock(  # type: ignore[method-assign]
        return_value=(operation, operation)
    )
    monkeypatch.setattr(scheduler_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(scheduler_module, "_submit_thread", workers.submit)
    monkeypatch.setattr(scheduler_module, "bounded_deferred", _mirror_bounded)
    scheduler = BackendScheduler(
        MagicMock(name="manager"),
        dupefilter=dupefilter,
        owns_connection_manager=False,
    )

    closing = scheduler.close("finished")
    assert isinstance(closing, Deferred)
    errors = _errors(closing)
    operation.callback(None)
    assert len(workers.calls) == 1
    workers.complete(0)

    assert not errors
    assert closing.called
    assert scheduler._lifecycle_state == scheduler_module._LIFECYCLE_CLOSED
    assert scheduler._dupefilter_released is True
    dupefilter._release_authoritative_async.assert_called_once()


def test_close_fallback_dupefilter_duplicate_callback_guard(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workers = _Workers()
    operation = _EffectThenRaiseOnceDeferred("addCallback")
    workers.preset.append(operation)
    workers.preset.append(Deferred())
    dupefilter = BackendDupeFilter(
        None,
        membership_filter=MemoryMembershipFilter(),
    )
    dupefilter._release_authoritative_async = None  # type: ignore[assignment]
    monkeypatch.setattr(scheduler_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(scheduler_module, "_submit_thread", workers.submit)
    monkeypatch.setattr(scheduler_module, "bounded_deferred", _mirror_bounded)
    scheduler = BackendScheduler(
        MagicMock(name="manager"),
        dupefilter=dupefilter,
        owns_connection_manager=False,
    )

    closing = scheduler.close("finished")
    assert isinstance(closing, Deferred)
    errors = _errors(closing)
    operation.callback(None)
    assert len(workers.calls) == 2
    workers.complete(1)

    assert not errors
    assert closing.called
    assert scheduler._lifecycle_state == scheduler_module._LIFECYCLE_CLOSED
    assert scheduler._dupefilter_released is True


def test_close_direct_dupefilter_duplicate_callback_guard(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    close_result = _EffectThenRaiseOnceDeferred("addCallback")
    dupefilter = _backend_dupefilter(close_result)
    monkeypatch.setattr(scheduler_module, "reactor_is_running", lambda: False)
    scheduler = BackendScheduler(
        MagicMock(name="manager"),
        dupefilter=dupefilter,
        owns_connection_manager=False,
    )

    closing = scheduler.close("finished")
    assert isinstance(closing, Deferred)
    errors = _errors(closing)
    close_result.callback(None)

    assert not errors
    assert closing.called
    assert scheduler._lifecycle_state == scheduler_module._LIFECYCLE_CLOSED
    assert scheduler._dupefilter_released is True
    assert scheduler._dupefilter_open is False
