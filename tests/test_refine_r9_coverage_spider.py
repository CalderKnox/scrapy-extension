"""Round-9 coverage refinements for spider mixin observer and close edges."""

from __future__ import annotations

import logging
import threading
from types import SimpleNamespace
from typing import Any

import pytest
from scrapy import Spider
from twisted.internet.defer import Deferred
from twisted.python.failure import Failure as TwistedFailure

import scrapy_extension.spider.spider_mixin as spider_module
from scrapy_extension.backends.base import BackendType
from scrapy_extension.backends.connectors import ConnectionManager
from scrapy_extension.dupefilter.dupefilter import BackendDupeFilter
from scrapy_extension.spider.spider_mixin import BackendSpiderMixin


class _RedisSpider(BackendSpiderMixin, Spider):
    name = "round-nine-coverage-spider"
    backend_type = BackendType.REDIS


class _EffectThenRaiseOnceBothDeferred(Deferred[Any]):
    """Register the observer, raise once, then accept the retry attachment."""

    def __init__(self) -> None:
        super().__init__()
        self.attach_count = 0

    def addBoth(self, callback: Any, *args: Any, **kwargs: Any) -> Any:
        self.attach_count += 1
        result = super().addBoth(callback, *args, **kwargs)
        if self.attach_count == 1:
            raise RuntimeError("effect then raise")
        return result


class _EffectThenRaiseOnceCallbacksOperation:
    """Record callbacks, raise once, then accept the retry attachment."""

    def __init__(self) -> None:
        self.pairs: list[tuple[Any, Any]] = []

    def addCallbacks(self, success: Any, failure: Any) -> None:
        self.pairs.append((success, failure))
        if len(self.pairs) == 1:
            raise RuntimeError("effect then raise")


class _RejectingSelectorOperation:
    __slots__ = ()

    def addCallback(self, *_args: Any, **_kwargs: Any) -> Any:
        raise RuntimeError("selector rejected")


class _RaisingOwner:
    @property
    def _close_completion_deferred(self) -> Any:
        raise RuntimeError("owner attribute rejected")


class _RaisingAttrOperation:
    def __getattr__(self, name: str) -> Any:
        raise RuntimeError(f"{name} rejected")


class _CapturingDeferred(Deferred[Any]):
    """A real Deferred that captures observers without settling itself."""

    def __init__(self) -> None:
        super().__init__()
        self.both_callbacks: list[Any] = []

    def addBoth(self, callback: Any, *args: Any, **kwargs: Any) -> Any:
        del args, kwargs
        self.both_callbacks.append(callback)
        return self


class _RejectingBothDeferred(Deferred[Any]):
    def __init__(self, error: BaseException | None = None) -> None:
        super().__init__()
        self.error = error if error is not None else RuntimeError("addBoth rejected")
        self.add_both_calls = 0

    def addBoth(self, *_args: Any, **_kwargs: Any) -> Any:
        self.add_both_calls += 1
        raise self.error


class _RejectingErrbackDeferred(Deferred[Any]):
    def __init__(self, error: BaseException | None = None) -> None:
        super().__init__()
        self.error = error if error is not None else RuntimeError("errback rejected")
        self.add_errback_calls = 0

    def addErrback(self, *_args: Any, **_kwargs: Any) -> Any:
        self.add_errback_calls += 1
        raise self.error


class _RejectingCallbacksDeferred(Deferred[Any]):
    def __init__(self) -> None:
        super().__init__()
        self.add_callbacks_calls = 0

    def addCallbacks(self, *_args: Any, **_kwargs: Any) -> Any:
        self.add_callbacks_calls += 1
        raise RuntimeError("addCallbacks rejected")


class _AcceptOnceThenRejectBothDeferred(Deferred[Any]):
    def __init__(self) -> None:
        super().__init__()
        self.add_both_calls = 0

    def addBoth(self, callback: Any, *args: Any, **kwargs: Any) -> Any:
        self.add_both_calls += 1
        if self.add_both_calls == 1:
            return super().addBoth(callback, *args, **kwargs)
        raise RuntimeError("subsequent addBoth rejected")


class _CalledThenRejectBothDeferred(Deferred[Any]):
    """Resolve first, register the first observer synchronously, then raise."""

    def __init__(self) -> None:
        super().__init__()
        self.add_both_calls = 0
        self.callback(None)

    def addBoth(self, callback: Any, *args: Any, **kwargs: Any) -> Any:
        self.add_both_calls += 1
        if self.add_both_calls == 1:
            super().addBoth(callback, *args, **kwargs)
            raise RuntimeError("addBoth effect then raise")
        raise RuntimeError("addBoth rejected")


class _HybridFailureDeferred(Deferred[Any], TwistedFailure):
    """A Deferred-shaped failure with no exception value."""

    def __init__(self, *, reject_add_both: bool) -> None:
        Deferred.__init__(self)
        TwistedFailure.__init__(self, RuntimeError("placeholder"))
        self.value = None
        self.type = None
        self.tb = None
        self.count = 0
        self.captureVars = False
        self.reject_add_both = reject_add_both
        self.add_both_calls = 0

    def addBoth(self, callback: Any, *args: Any, **kwargs: Any) -> Any:
        self.add_both_calls += 1
        if self.reject_add_both:
            raise RuntimeError("hybrid addBoth rejected")
        return Deferred.addBoth(self, callback, *args, **kwargs)


class _FailingCloseComponent:
    def __init__(self, error: BaseException) -> None:
        self.error = error
        self.calls: list[str] = []

    def close(self, reason: str) -> Any:
        self.calls.append(reason)
        raise self.error


class _QueueStub:
    def __init__(self, result: Any) -> None:
        self.result = result
        self.close_calls = 0

    def close(self) -> Any:
        self.close_calls += 1
        return self.result


class _SchedulerStub:
    def __init__(
        self,
        result: Any = None,
        authoritative: Any = None,
        error: BaseException | None = None,
    ) -> None:
        self.result = result
        self._close_completion_deferred = authoritative
        self._reactor_io_timeout = 1.0
        self.dupefilter = None
        self._queue = None
        self.error = error
        self.close_calls = 0

    def close(self, reason: str) -> Any:
        del reason
        self.close_calls += 1
        if self.error is not None:
            raise self.error
        return self.result


def _errors(deferred: Deferred[Any]) -> list[BaseException]:
    errors: list[BaseException] = []
    deferred.addErrback(lambda failure: errors.append(failure.value))
    return errors


def _spider_with_manager(mocker: Any) -> tuple[_RedisSpider, Any]:
    spider = _RedisSpider()
    manager = mocker.MagicMock(spec=ConnectionManager)
    spider._connection_manager = manager
    return spider, manager


def _observer_for(
    callback: Any,
    *,
    selector_missing: bool = True,
) -> tuple[Any, _CapturingDeferred]:
    operation = (
        SimpleNamespace(**{spider_module._SELECTOR_UNWRAP_MISSING: True})
        if selector_missing
        else SimpleNamespace()
    )
    authority = _CapturingDeferred()
    observer = spider_module._observe_owner_result(
        SimpleNamespace(),
        operation,
        callback,
    )
    return observer, authority


def _raising_logger_error(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    messages: list[str] = []

    def error(message: str, *args: Any, **_kwargs: Any) -> None:
        messages.append(message % args if args else message)
        raise RuntimeError("logger failed")

    monkeypatch.setattr(spider_module.logger, "error", error)
    return messages


# Observer helpers ---------------------------------------------------------


def test_observe_both_duplicate_registration_uses_one_shot_guard() -> None:
    operation = _EffectThenRaiseOnceBothDeferred()
    seen: list[Any] = []

    assert spider_module._observe_both(operation, seen.append) is None
    assert operation.attach_count == 2

    operation.callback("value")

    assert seen == ["value"]


def test_attach_callbacks_retrying_guards_success_and_failure_outcomes() -> None:
    success_operation = _EffectThenRaiseOnceCallbacksOperation()
    success_seen: list[Any] = []

    def success(value: Any) -> str:
        success_seen.append(value)
        return f"success:{value}"

    def failure(error: Any) -> str:
        return f"failure:{error}"

    assert (
        spider_module._attach_callbacks_retrying(
            success_operation,
            success,
            failure,
        )
        is None
    )
    assert len(success_operation.pairs) == 2
    on_success, _on_failure = success_operation.pairs[0]
    assert on_success("one") == "success:one"
    assert on_success("two") == "two"
    assert success_seen == ["one"]

    failure_operation = _EffectThenRaiseOnceCallbacksOperation()
    failure_seen: list[Any] = []

    def success_only(value: Any) -> str:
        return f"success:{value}"

    def failure_seen_cb(error: Any) -> str:
        failure_seen.append(error)
        return f"failure:{error}"

    assert (
        spider_module._attach_callbacks_retrying(
            failure_operation,
            success_only,
            failure_seen_cb,
        )
        is None
    )
    _, on_failure = failure_operation.pairs[0]
    assert on_failure("first") == "failure:first"
    assert on_failure("second") == "second"
    assert failure_seen == ["first"]


def test_attach_selector_setattr_failure_returns_false() -> None:
    operation = _RejectingSelectorOperation()

    assert spider_module._attach_selector(operation, lambda value: value) is False


def test_component_cleanup_authority_handles_sync_and_raising_owner() -> None:
    assert spider_module._component_cleanup_authority(object(), "sync") == "sync"

    public: Deferred[Any] = Deferred()
    assert spider_module._component_cleanup_authority(_RaisingOwner(), public) is public


def test_observe_owner_result_attr_failure_and_non_deferred_authority() -> None:
    seen: list[Any] = []

    def callback(outcome: Any) -> str:
        seen.append(outcome)
        return "callback-result"

    operation = _RaisingAttrOperation()
    observer = spider_module._observe_owner_result(
        SimpleNamespace(),
        operation,
        callback,
    )
    assert observer("plain") == "callback-result"
    assert seen == ["plain"]

    tuple_observer = spider_module._observe_owner_result(
        SimpleNamespace(),
        SimpleNamespace(**{spider_module._SELECTOR_UNWRAP_MISSING: True}),
        callback,
    )
    assert tuple_observer((True, "sync-authority")) == "callback-result"
    assert seen[-1] == "sync-authority"


def test_observe_owner_result_relay_callback_failure_errors_gate() -> None:
    error = RuntimeError("relay callback failed")

    def callback(_outcome: Any) -> Any:
        raise error

    observer, authority = _observer_for(callback)
    gate = observer((True, authority))
    assert isinstance(gate, Deferred)
    errors = _errors(gate)

    authority.both_callbacks[0](None)

    assert errors == [error]


def test_observe_owner_result_relay_callback_failure_after_gate_settled() -> None:
    holder: dict[str, Any] = {}

    def callback(_outcome: Any) -> Any:
        holder["gate"].callback("early")
        raise RuntimeError("late failure")

    observer, authority = _observer_for(callback)
    gate = observer((True, authority))
    holder["gate"] = gate

    authority.both_callbacks[0](None)

    assert gate.called
    assert gate.result == "early"


def test_observe_owner_result_relay_non_deferred_result_settles_gate() -> None:
    observer, authority = _observer_for(lambda _outcome: "plain")
    gate = observer((True, authority))

    authority.both_callbacks[0](None)

    assert gate.called
    assert gate.result == "plain"

    holder: dict[str, Any] = {}

    def settled_callback(_outcome: Any) -> str:
        holder["gate"].callback("pre-settled")
        return "late-plain"

    settled_observer, settled_authority = _observer_for(settled_callback)
    settled_gate = settled_observer((True, settled_authority))
    holder["gate"] = settled_gate

    settled_authority.both_callbacks[0](None)

    assert settled_gate.result == "pre-settled"


def test_observe_owner_result_relay_forward_success_settles_gate() -> None:
    next_result = _CapturingDeferred()
    observer, authority = _observer_for(lambda _outcome: next_result)
    gate = observer((True, authority))
    assert isinstance(gate, Deferred)

    authority.both_callbacks[0](None)
    assert len(next_result.both_callbacks) == 1

    next_result.both_callbacks[0]("deferred-result")

    assert gate.called
    assert gate.result == "deferred-result"


def test_observe_owner_result_relay_forward_failure_errors_gate() -> None:
    next_result = _CapturingDeferred()
    error = RuntimeError("inner failed")
    observer, authority = _observer_for(lambda _outcome: next_result)
    gate = observer((True, authority))
    assert isinstance(gate, Deferred)
    errors = _errors(gate)

    authority.both_callbacks[0](None)
    next_result.both_callbacks[0](TwistedFailure(error))

    assert errors == [error]


def test_observe_owner_result_relay_forward_skips_already_settled_gate() -> None:
    success_holder: dict[str, Any] = {}
    success_result = _CapturingDeferred()

    def success_callback(_outcome: Any) -> Any:
        success_holder["gate"].callback("pre-settled")
        return success_result

    success_observer, success_authority = _observer_for(success_callback)
    success_gate = success_observer((True, success_authority))
    success_holder["gate"] = success_gate
    success_authority.both_callbacks[0](None)
    success_result.both_callbacks[0]("late-success")
    assert success_gate.result == "pre-settled"

    failure_holder: dict[str, Any] = {}
    failure_result = _CapturingDeferred()

    def failure_callback(_outcome: Any) -> Any:
        failure_holder["gate"].callback("pre-settled")
        return failure_result

    failure_observer, failure_authority = _observer_for(failure_callback)
    failure_gate = failure_observer((True, failure_authority))
    failure_holder["gate"] = failure_gate
    failure_authority.both_callbacks[0](None)
    failure_result.both_callbacks[0](TwistedFailure(RuntimeError("late-state")))
    assert failure_gate.result == "pre-settled"


def test_observe_owner_result_relay_forward_duplicate_returns_value() -> None:
    next_result = _CapturingDeferred()
    observer, authority = _observer_for(lambda _outcome: next_result)
    gate = observer((True, authority))
    assert isinstance(gate, Deferred)

    authority.both_callbacks[0](None)
    wrapper = next_result.both_callbacks[0]
    forward = next(
        cell.cell_contents
        for name, cell in zip(
            wrapper.__code__.co_freevars,
            wrapper.__closure__ or (),
            strict=True,
        )
        if name == "callback"
    )

    forward("first")
    assert gate.result == "first"
    assert forward("second") == "second"


def test_observe_owner_result_relay_forward_attach_failure_errors_gate() -> None:
    error = RuntimeError("next addBoth rejected")
    next_result = _RejectingBothDeferred(error)
    observer, authority = _observer_for(lambda _outcome: next_result)
    gate = observer((True, authority))
    assert isinstance(gate, Deferred)
    errors = _errors(gate)

    authority.both_callbacks[0](None)

    assert next_result.add_both_calls == 2
    assert errors == [error]


def test_observe_owner_result_relay_swallows_gate_settlement_errors() -> None:
    def reject_settlement(*_args: Any, **_kwargs: Any) -> Any:
        raise KeyboardInterrupt("gate settlement rejected")

    # callback raises while gate.errback itself raises
    observer, authority = _observer_for(
        lambda _outcome: (_ for _ in ()).throw(RuntimeError("callback failed"))
    )
    gate = observer((True, authority))
    assert isinstance(gate, Deferred)
    gate.errback = reject_settlement  # type: ignore[method-assign]
    authority.both_callbacks[0](None)
    assert not gate.called

    # forward receives a Failure while gate.errback raises
    next_result = _CapturingDeferred()
    observer, authority = _observer_for(lambda _outcome: next_result)
    gate = observer((True, authority))
    assert isinstance(gate, Deferred)
    authority.both_callbacks[0](None)
    gate.errback = reject_settlement  # type: ignore[method-assign]
    assert (
        next_result.both_callbacks[0](TwistedFailure(RuntimeError("inner failed")))
        is not None
    )

    # forward receives success while gate.callback raises
    next_result = _CapturingDeferred()
    observer, authority = _observer_for(lambda _outcome: next_result)
    gate = observer((True, authority))
    assert isinstance(gate, Deferred)
    authority.both_callbacks[0](None)
    gate.callback = reject_settlement  # type: ignore[method-assign]
    assert next_result.both_callbacks[0]("late") == "late"

    # forward attachment fails while gate.errback raises
    next_result_reject = _RejectingBothDeferred(RuntimeError("next rejected"))
    observer, authority = _observer_for(lambda _outcome: next_result_reject)
    gate = observer((True, authority))
    assert isinstance(gate, Deferred)
    gate.errback = reject_settlement  # type: ignore[method-assign]
    authority.both_callbacks[0](None)
    assert not gate.called

    # non-Deferred result settlement raises
    observer, authority = _observer_for(lambda _outcome: "plain")
    gate = observer((True, authority))
    assert isinstance(gate, Deferred)
    gate.callback = reject_settlement  # type: ignore[method-assign]
    authority.both_callbacks[0](None)
    assert not gate.called


def test_observe_owner_result_relay_attach_failure_returns_callback_result() -> None:
    error = RuntimeError("relay attach rejected")
    authority = _RejectingBothDeferred(error)
    seen: list[Any] = []

    def callback(outcome: Any) -> str:
        seen.append(outcome)
        return "relayed"

    operation = SimpleNamespace(**{spider_module._SELECTOR_UNWRAP_MISSING: True})
    observer = spider_module._observe_owner_result(
        SimpleNamespace(),
        operation,
        callback,
    )

    assert observer((True, authority)) == "relayed"
    assert authority.add_both_calls == 2
    assert len(seen) == 1
    assert isinstance(seen[0], TwistedFailure)
    assert seen[0].value is error


# Construction and dupefilter close edges ---------------------------------


def test_get_dupefilter_dispose_failure_releases_construction_reservation(
    mocker: Any,
) -> None:
    spider, manager = _spider_with_manager(mocker)
    candidate = SimpleNamespace(connection_manager=None)
    mocker.patch(
        "scrapy_extension.dupefilter.dupefilter.BackendDupeFilter.from_settings",
        return_value=candidate,
    )
    mocker.patch.object(
        spider,
        "_construction_is_current_locked",
        side_effect=RuntimeError("validation failed"),
    )
    dispose = mocker.patch.object(
        spider,
        "_dispose_invalidated_candidate",
        side_effect=KeyboardInterrupt("dispose interrupted"),
    )

    with pytest.raises(RuntimeError, match="validation failed"):
        spider.get_dupefilter()

    assert dispose.call_args.args == (
        "dupefilter",
        candidate,
        "mixin-dupefilter-factory-failed",
    )
    assert "dupefilter" not in spider._component_constructions
    manager.close.assert_not_called()


def _run_construction_wait(
    monkeypatch: pytest.MonkeyPatch,
    spider: _RedisSpider,
    close_backend: Any,
) -> Deferred[Any]:
    operation: Deferred[Any] = Deferred()
    wait_worker: Deferred[Any] = Deferred()
    wait_worker.callback(None)
    monkeypatch.setattr(spider_module, "_submit_thread", lambda _fn: wait_worker)
    monkeypatch.setattr(
        spider_module,
        "bounded_deferred",
        lambda source, **_kwargs: source,
    )
    monkeypatch.setattr(spider, "close_backend", close_backend)
    public = spider._close_after_construction_wait(
        (),
        (operation,),
        threading.get_ident(),
    )
    operation.callback(None)
    return public


def test_close_after_construction_wait_releases_state_when_close_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spider = _RedisSpider()
    close_error = RuntimeError("recursive close failed")

    def close_backend() -> Any:
        raise close_error

    public = _run_construction_wait(monkeypatch, spider, close_backend)

    assert public.called
    assert spider._close_wait_finishing is False
    assert spider._close_in_progress is False
    assert spider._close_owner_thread_id is None
    assert spider._close_deferred is None


def test_close_after_construction_wait_preserves_narrower_close_view_on_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spider = _RedisSpider()
    narrower: Deferred[Any] = Deferred()

    def close_backend() -> Any:
        spider._close_deferred = narrower
        raise RuntimeError("recursive close failed")

    public = _run_construction_wait(monkeypatch, spider, close_backend)

    assert public.called
    assert spider._close_deferred is narrower
    assert spider._close_in_progress is False
    assert spider._close_owner_thread_id is None


def test_close_after_construction_wait_recovers_from_callback_rejection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spider = _RedisSpider()
    inner = _RejectingCallbacksDeferred()

    def close_backend() -> Any:
        return inner

    public = _run_construction_wait(monkeypatch, spider, close_backend)

    assert public.called
    assert inner.add_callbacks_calls == 2
    assert spider._close_wait_finishing is False
    assert spider._close_in_progress is False
    assert spider._close_owner_thread_id is None
    assert spider._close_deferred is None


def test_close_after_construction_wait_preserves_narrower_view_after_rejection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spider = _RedisSpider()
    narrower: Deferred[Any] = Deferred()
    inner = _RejectingCallbacksDeferred()

    def close_backend() -> Any:
        spider._close_deferred = narrower
        spider._close_in_progress = False
        return inner

    public = _run_construction_wait(monkeypatch, spider, close_backend)

    assert public.called
    assert inner.add_callbacks_calls == 2
    assert spider._close_deferred is narrower
    assert spider._close_in_progress is False
    assert spider._close_owner_thread_id is None


# Async dupefilter close edges ---------------------------------------------


def test_close_backend_async_dupefilter_bounded_errback_rejection_logs(
    mocker: Any,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(
        spider_module,
        "bounded_deferred",
        lambda source, **_kwargs: source,
    )
    spider = _RedisSpider()
    manager = mocker.MagicMock(spec=ConnectionManager)
    spider._connection_manager = manager
    dupefilter = BackendDupeFilter(mocker.MagicMock())
    operation: Deferred[Any] = Deferred()
    bounded_close = _RejectingErrbackDeferred(RuntimeError("bounded errback rejected"))
    dupefilter._close_authoritative_async = mocker.MagicMock(  # type: ignore[method-assign]
        return_value=(operation, bounded_close)
    )
    spider._dupefilter = dupefilter

    with caplog.at_level(logging.ERROR, logger=spider_module.logger.name):
        returned = spider.close_backend()

    assert returned is operation
    assert bounded_close.add_errback_calls == 2
    assert "Failed to observe bounded backend close result" in caplog.text

    operation.callback(None)
    assert spider._dupefilter is None
    manager.close.assert_called_once_with()


def test_close_backend_async_dupefilter_observer_rejection_runs_failure_path(
    mocker: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(
        spider_module,
        "bounded_deferred",
        lambda source, **_kwargs: source,
    )
    spider = _RedisSpider()
    manager = mocker.MagicMock(spec=ConnectionManager)
    spider._connection_manager = manager
    dupefilter = BackendDupeFilter(mocker.MagicMock())
    worker = _RejectingBothDeferred(RuntimeError("dupefilter attach rejected"))
    dupefilter._close_authoritative_async = mocker.MagicMock(  # type: ignore[method-assign]
        return_value=(worker, worker)
    )
    spider._dupefilter = dupefilter

    returned = spider.close_backend()
    assert isinstance(returned, Deferred)
    errors = _errors(returned)

    assert errors
    assert str(errors[0]) == "dupefilter attach rejected"
    assert worker.add_both_calls == 2
    assert spider._dupefilter is dupefilter
    manager.close.assert_not_called()


# Queue attach failure and release edges --------------------------------


def test_close_backend_queue_attach_failure_preserves_prior_error(
    mocker: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: False)
    spider, manager = _spider_with_manager(mocker)
    spider._scheduler = _SchedulerStub(error=RuntimeError("scheduler failed"))
    queue = mocker.MagicMock(name="queue")
    spider._queue = queue
    worker = _RejectingBothDeferred(KeyboardInterrupt("queue attach interrupted"))
    mocker.patch.object(
        spider,
        "_start_component_close",
        return_value=(worker, None, False),
    )

    with pytest.raises(RuntimeError, match="scheduler failed"):
        spider.close_backend()

    assert worker.add_both_calls == 2
    assert spider._queue is queue
    assert spider._scheduler is not None
    manager.close.assert_not_called()


# Snapshot and queue lease release edges -----------------------------------


def test_close_backend_snapshot_release_observer_rejection_logs(
    mocker: Any,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: False)
    spider, manager = _spider_with_manager(mocker)
    lease = mocker.MagicMock(name="snapshot-lease")
    spider._snapshot_connection_lease = lease
    worker = _RejectingBothDeferred(RuntimeError("snapshot attach rejected"))
    mocker.patch.object(
        spider,
        "_start_release_operation",
        return_value=(worker, None, False),
    )

    with (
        caplog.at_level(logging.ERROR, logger=spider_module.logger.name),
        pytest.raises(RuntimeError, match="snapshot attach rejected"),
    ):
        spider.close_backend()

    assert worker.add_both_calls == 2
    assert "Failed to release snapshot connection lease" in caplog.text
    assert spider._snapshot_connection_lease is lease
    manager.close.assert_not_called()


def test_close_backend_snapshot_release_baseexception_preserves_prior_error(
    mocker: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: False)
    spider, manager = _spider_with_manager(mocker)
    spider._dupefilter = _FailingCloseComponent(RuntimeError("dupe failed"))
    lease = mocker.MagicMock(name="snapshot-lease")
    spider._snapshot_connection_lease = lease
    worker = _RejectingBothDeferred(KeyboardInterrupt("snapshot interrupted"))
    mocker.patch.object(
        spider,
        "_start_release_operation",
        return_value=(worker, None, False),
    )

    with pytest.raises(RuntimeError, match="dupe failed"):
        spider.close_backend()

    assert worker.add_both_calls == 2
    assert spider._snapshot_connection_lease is lease
    manager.close.assert_not_called()


def test_close_backend_snapshot_release_settled_operation_returns_directly(
    mocker: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: False)
    spider = _RedisSpider()
    lease = mocker.MagicMock(name="snapshot-lease")
    snapshot_manager = mocker.MagicMock(name="snapshot-manager")
    spider._snapshot_connection_lease = lease
    spider._snapshot_connection_manager = snapshot_manager
    settled: Deferred[Any] = Deferred()
    settled.callback(None)
    mocker.patch.object(
        spider,
        "_start_release_operation",
        return_value=(settled, None, False),
    )

    returned = spider.close_backend()

    assert returned is settled
    assert spider._snapshot_connection_lease is None
    assert spider._snapshot_connection_manager is None


def test_close_backend_queue_lease_observer_rejection_logs(
    mocker: Any,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: False)
    spider, manager = _spider_with_manager(mocker)
    lease = mocker.MagicMock(name="queue-lease")
    spider._queue_connection_lease = lease
    worker = _RejectingBothDeferred(RuntimeError("queue lease attach rejected"))
    mocker.patch.object(
        spider,
        "_start_release_operation",
        return_value=(worker, None, False),
    )

    with (
        caplog.at_level(logging.ERROR, logger=spider_module.logger.name),
        pytest.raises(RuntimeError, match="queue lease attach rejected"),
    ):
        spider.close_backend()

    assert worker.add_both_calls == 2
    assert "Failed to release queue connection lease" in caplog.text
    assert spider._queue_connection_lease is lease
    manager.close.assert_not_called()


def test_close_backend_queue_lease_baseexception_preserves_prior_error(
    mocker: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: False)
    spider, manager = _spider_with_manager(mocker)
    spider._dupefilter = _FailingCloseComponent(RuntimeError("dupe failed"))
    lease = mocker.MagicMock(name="queue-lease")
    spider._queue_connection_lease = lease
    worker = _RejectingBothDeferred(KeyboardInterrupt("queue lease interrupted"))
    mocker.patch.object(
        spider,
        "_start_release_operation",
        return_value=(worker, None, False),
    )

    with pytest.raises(RuntimeError, match="dupe failed"):
        spider.close_backend()

    assert worker.add_both_calls == 2
    assert spider._queue_connection_lease is lease
    manager.close.assert_not_called()


def test_close_backend_queue_lease_settled_operation_returns_directly(
    mocker: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: False)
    spider = _RedisSpider()
    lease = mocker.MagicMock(name="queue-lease")
    queue_manager = mocker.MagicMock(name="queue-manager")
    spider._queue_connection_lease = lease
    spider._queue_connection_manager = queue_manager
    settled: Deferred[Any] = Deferred()
    settled.callback(None)
    mocker.patch.object(
        spider,
        "_start_release_operation",
        return_value=(settled, None, False),
    )

    returned = spider.close_backend()

    assert returned is settled
    assert spider._queue_connection_lease is None
    assert spider._queue_connection_manager is None


# Orphan and parent release edges ------------------------------------------


def test_close_backend_orphan_cleanup_pending_deferred_keeps_close_async(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: False)
    spider = _RedisSpider()
    pending: Deferred[Any] = Deferred()
    monkeypatch.setattr(
        spider,
        "_cleanup_orphan_candidates",
        lambda _reason: pending,
    )

    returned = spider.close_backend()

    assert returned is pending
    assert spider._close_in_progress is True

    monkeypatch.setattr(
        spider,
        "_cleanup_orphan_candidates",
        lambda _reason: None,
    )
    pending.callback(None)
    assert spider._close_in_progress is False


def test_close_backend_orphan_cleanup_settled_deferred_returns_directly(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: False)
    spider = _RedisSpider()
    settled: Deferred[Any] = Deferred()
    settled.callback(None)
    calls: list[str] = []

    def cleanup(reason: str) -> Any:
        calls.append(reason)
        return settled if len(calls) == 1 else None

    monkeypatch.setattr(spider, "_cleanup_orphan_candidates", cleanup)

    returned = spider.close_backend()

    assert returned is settled
    assert calls == ["spider-mixin-close"]
    assert spider._close_in_progress is False


def test_close_backend_orphan_cleanup_observer_rejection_logs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: False)
    spider = _RedisSpider()
    worker = _RejectingBothDeferred(RuntimeError("orphan attach rejected"))
    monkeypatch.setattr(
        spider,
        "_cleanup_orphan_candidates",
        lambda _reason: worker,
    )
    messages = _raising_logger_error(monkeypatch)

    with pytest.raises(RuntimeError, match="orphan attach rejected"):
        spider.close_backend()

    assert worker.add_both_calls == 2
    assert messages == ["Failed to close backend candidate"]


def test_close_backend_baseexception_cleanup_failures_preserve_first_error(
    mocker: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: False)
    spider, manager = _spider_with_manager(mocker)
    spider._dupefilter = _FailingCloseComponent(RuntimeError("dupe failed"))
    orphan_worker = _RejectingBothDeferred(KeyboardInterrupt("orphan interrupted"))
    monkeypatch.setattr(
        spider,
        "_cleanup_orphan_candidates",
        lambda _reason: orphan_worker,
    )

    with pytest.raises(RuntimeError, match="dupe failed"):
        spider.close_backend()

    assert orphan_worker.add_both_calls == 2
    assert spider._connection_manager is manager
    manager.close.assert_not_called()


def test_close_backend_parent_baseexception_failure_preserves_orphan_error(
    mocker: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: False)
    spider, manager = _spider_with_manager(mocker)
    orphan_worker = _RejectingBothDeferred(RuntimeError("orphan attach rejected"))
    parent_worker = _RejectingBothDeferred(KeyboardInterrupt("parent interrupted"))
    monkeypatch.setattr(
        spider,
        "_cleanup_orphan_candidates",
        lambda _reason: orphan_worker,
    )
    start_manager = mocker.patch.object(
        spider,
        "_start_manager_operation",
        return_value=(parent_worker, None, False),
    )

    with pytest.raises(RuntimeError, match="orphan attach rejected"):
        spider.close_backend()

    assert orphan_worker.add_both_calls == 2
    assert parent_worker.add_both_calls == 2
    start_manager.assert_called_once_with(manager)
    assert spider._connection_manager is manager


def test_close_backend_parent_release_observer_rejection_logs(
    mocker: Any,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: False)
    spider, manager = _spider_with_manager(mocker)
    worker = _RejectingBothDeferred(RuntimeError("parent attach rejected"))
    mocker.patch.object(
        spider,
        "_start_manager_operation",
        return_value=(worker, None, False),
    )

    with (
        caplog.at_level(logging.ERROR, logger=spider_module.logger.name),
        pytest.raises(RuntimeError, match="parent attach rejected"),
    ):
        spider.close_backend()

    assert worker.add_both_calls == 2
    assert "Failed to close backend connection manager" in caplog.text
    assert spider._connection_manager is manager


def test_close_backend_parent_release_settled_operation_returns_directly(
    mocker: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: False)
    spider, manager = _spider_with_manager(mocker)
    settled: Deferred[Any] = Deferred()
    settled.callback(None)
    mocker.patch.object(
        spider,
        "_start_manager_operation",
        return_value=(settled, None, False),
    )

    returned = spider.close_backend()

    assert returned is settled
    assert spider._connection_manager is None


# Scheduler close observer edges -------------------------------------------


def test_close_backend_scheduler_attach_effect_then_raise_after_composite_settled(
    mocker: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: False)
    spider, manager = _spider_with_manager(mocker)
    scheduler_result = _CalledThenRejectBothDeferred()
    spider._scheduler = _SchedulerStub(scheduler_result)

    returned = spider.close_backend()

    assert returned is scheduler_result
    assert scheduler_result.add_both_calls == 2
    assert spider._scheduler is None
    assert spider._connection_manager is None
    assert spider._close_in_progress is False
    assert spider._close_deferred is None
    manager.close.assert_called_once_with()


def test_close_backend_scheduler_continuation_callback_rejection_resets_state(
    mocker: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: False)
    spider, manager = _spider_with_manager(mocker)
    scheduler_result: Deferred[Any] = Deferred()
    scheduler = _SchedulerStub(scheduler_result)
    spider._scheduler = scheduler
    queue_result = _RejectingCallbacksDeferred()
    queue = _QueueStub(queue_result)
    spider._queue = queue

    returned = spider.close_backend()
    assert returned is scheduler_result

    scheduler_result.callback(None)

    assert queue.close_calls == 1
    assert queue_result.add_callbacks_calls == 2
    assert spider._close_in_progress is False
    assert spider._close_deferred is None
    manager.close.assert_not_called()


def test_close_backend_scheduler_authority_success_forks_settled_continuation(
    mocker: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: False)
    spider, manager = _spider_with_manager(mocker)
    bounded: Deferred[Any] = Deferred()
    authoritative: Deferred[Any] = Deferred()
    spider._scheduler = _SchedulerStub(bounded, authoritative=authoritative)
    queue_result: Deferred[Any] = Deferred()
    queue = _QueueStub(queue_result)
    spider._queue = queue

    returned = spider.close_backend()
    assert returned is bounded

    authoritative.callback(None)

    assert spider._scheduler is None
    assert queue.close_calls == 1
    assert not queue_result.called
    manager.close.assert_not_called()

    queue_result.callback(None)
    manager.close.assert_called_once_with()
    assert spider._queue is None


def test_close_backend_scheduler_authority_success_forward_attach_failure(
    mocker: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: False)
    spider, manager = _spider_with_manager(mocker)
    bounded: Deferred[Any] = Deferred()
    authoritative: Deferred[Any] = Deferred()
    spider._scheduler = _SchedulerStub(bounded, authoritative=authoritative)
    queue_result = _AcceptOnceThenRejectBothDeferred()
    queue = _QueueStub(queue_result)
    spider._queue = queue

    returned = spider.close_backend()
    assert returned is bounded

    authoritative.callback(None)

    assert queue_result.add_both_calls == 3
    assert queue.close_calls == 1
    manager.close.assert_not_called()

    queue_result.callback(None)
    manager.close.assert_called_once_with()


def test_close_backend_scheduler_authority_failure_forks_settled_continuation(
    mocker: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: False)
    spider, manager = _spider_with_manager(mocker)
    bounded: Deferred[Any] = Deferred()
    authoritative = _CapturingDeferred()
    spider._scheduler = _SchedulerStub(bounded, authoritative=authoritative)
    failure = _HybridFailureDeferred(reject_add_both=False)

    returned = spider.close_backend()
    assert returned is bounded
    assert len(authoritative.both_callbacks) == 1

    # A failure-shaped Deferred whose value is None does not latch an error,
    # so settlement continues into the deferred fork path.
    outcome = authoritative.both_callbacks[0](failure)

    assert outcome is failure
    assert failure.add_both_calls == 1
    assert spider._close_in_progress is False
    manager.close.assert_not_called()


def test_close_backend_scheduler_authority_failure_forward_attach_failure(
    mocker: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: False)
    spider, manager = _spider_with_manager(mocker)
    bounded: Deferred[Any] = Deferred()
    authoritative = _CapturingDeferred()
    spider._scheduler = _SchedulerStub(bounded, authoritative=authoritative)
    failure = _HybridFailureDeferred(reject_add_both=True)

    returned = spider.close_backend()
    assert returned is bounded
    assert len(authoritative.both_callbacks) == 1

    result = authoritative.both_callbacks[0](failure)

    assert result is None
    assert failure.add_both_calls == 2
    manager.close.assert_not_called()


def test_close_backend_scheduler_authority_attachment_failure_errors_composite(
    mocker: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: False)
    spider, manager = _spider_with_manager(mocker)
    bounded: Deferred[Any] = Deferred()
    authoritative = _RejectingBothDeferred(RuntimeError("authority attach rejected"))
    spider._scheduler = _SchedulerStub(bounded, authoritative=authoritative)

    returned = spider.close_backend()

    assert returned is bounded
    assert authoritative.add_both_calls == 2
    assert spider._close_in_progress is False
    assert spider._close_deferred is None
    assert spider._scheduler is not None
    manager.close.assert_not_called()


def test_close_backend_scheduler_authority_attachment_failure_after_settled_composite(
    mocker: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: False)
    spider, manager = _spider_with_manager(mocker)
    bounded: Deferred[Any] = Deferred()
    authoritative = _CalledThenRejectBothDeferred()
    spider._scheduler = _SchedulerStub(bounded, authoritative=authoritative)

    returned = spider.close_backend()

    assert returned is bounded
    assert authoritative.add_both_calls == 2
    assert spider._scheduler is None
    assert spider._connection_manager is None
    assert spider._close_in_progress is False
    assert spider._close_deferred is None
    manager.close.assert_called_once_with()
