"""Round-9 scheduler refinement regressions.

Covers duplicate observer registration after an effect-then-raise Deferred
attachment, open/close lifecycle callback guards, dupefilter log-failure
accounting, and factory ownership rollback for injected managers.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest
from scrapy.http import Request
from scrapy.settings import Settings
from twisted.internet.defer import Deferred
from twisted.python.failure import Failure as TwistedFailure

import scrapy_extension.schedule.scheduler as scheduler_module
from scrapy_extension.dupefilter.dupefilter import BackendDupeFilter
from scrapy_extension.dupefilter.filters.memory_filter import MemoryMembershipFilter
from scrapy_extension.exceptions import ConfigurationError, QueueError
from scrapy_extension.queue.queue import BACKEND_ACK_TOKEN_META_KEY
from scrapy_extension.schedule._dupefilter_compat import _call_dupefilter_open
from scrapy_extension.schedule._lifecycle import _chain_lifecycle_result
from scrapy_extension.schedule.scheduler import (
    BackendScheduler,
    _BackendDownloadFailureErrback,
)


class _Stats:
    def __init__(self) -> None:
        self.counts: dict[str, int] = {}

    def inc_value(self, key: str, **kwargs: object) -> None:
        del kwargs
        self.counts[key] = self.counts.get(key, 0) + 1


class _EffectThenRaiseOnceDeferred(Deferred[Any]):
    """Register an observer, raise once, then accept the retry attachment."""

    def __init__(self, *methods: str) -> None:
        super().__init__()
        self._methods = set(methods)
        self._raised = False

    def _maybe_raise(self, method: str) -> None:
        if method in self._methods and not self._raised:
            self._raised = True
            raise RuntimeError("effect then raise")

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
    """Reject observer registrations before they take effect."""

    def __init__(self, methods: tuple[str, ...], reject_count: int) -> None:
        super().__init__()
        self._methods = set(methods)
        self._remaining = reject_count

    def _maybe_reject(self, method: str) -> None:
        if method in self._methods and self._remaining:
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


# ---------------------------------------------------------------------------
# Effect-then-raise lifecycle callbacks
# ---------------------------------------------------------------------------


def test_lifecycle_chain_effect_then_raise_runs_continuation_once() -> None:
    source = _EffectThenRaiseOnceDeferred("addBoth")
    continuations: list[Any] = []
    chained = _chain_lifecycle_result(
        source,
        lambda value: continuations.append(value) or None,
    )

    source.callback("opened")

    assert continuations == ["opened"]
    assert chained.called

    failed_source = _EffectThenRaiseOnceDeferred("addBoth")
    failures: list[Any] = []
    failed_chain = _chain_lifecycle_result(
        failed_source,
        lambda value: failures.append(value) or None,
    )
    failed_chain.addErrback(lambda _failure: None)

    failed_source.errback(RuntimeError("opening failed"))

    assert len(failures) == 1


def test_download_failure_errback_effect_then_raise_settles_once() -> None:
    scheduler = BackendScheduler(
        MagicMock(name="ConnectionManager"),
        owns_connection_manager=False,
    )
    queue = MagicMock(name="queue")
    scheduler._queue = queue

    ack_request = Request(
        "https://example.com/ack",
        meta={BACKEND_ACK_TOKEN_META_KEY: "ack-token"},
    )
    ack_result = _EffectThenRaiseOnceDeferred("addCallbacks")
    ack_wrapper = _BackendDownloadFailureErrback(
        scheduler,
        lambda _failure: ack_result,
    )
    assert ack_wrapper(SimpleNamespace(request=ack_request)) is ack_result
    ack_result.callback("handled")
    queue.ack.assert_called_once_with(token="ack-token")

    nack_request = Request(
        "https://example.com/nack",
        meta={BACKEND_ACK_TOKEN_META_KEY: "nack-token"},
    )
    nack_result = _EffectThenRaiseOnceDeferred("addCallbacks")
    nack_wrapper = _BackendDownloadFailureErrback(
        scheduler,
        lambda _failure: nack_result,
    )
    assert nack_wrapper(SimpleNamespace(request=nack_request)) is nack_result
    nack_result.callback(TwistedFailure(RuntimeError("download failed")))
    queue.nack.assert_called_once_with(token="nack-token")

    error_request = Request(
        "https://example.com/error",
        meta={BACKEND_ACK_TOKEN_META_KEY: "error-token"},
    )
    error_result = _EffectThenRaiseOnceDeferred("addCallbacks")
    error_wrapper = _BackendDownloadFailureErrback(
        scheduler,
        lambda _failure: error_result,
    )
    assert error_wrapper(SimpleNamespace(request=error_request)) is error_result
    error_result.errback(RuntimeError("async errback failed"))
    queue.nack.assert_any_call(token="error-token")
    assert queue.nack.call_count == 2


def test_settle_token_ordered_effect_then_raise_keeps_failure_outcome(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    worker: Deferred[Any] = Deferred()
    bounded = _EffectThenRaiseOnceDeferred("addCallbacks")
    monkeypatch.setattr(
        scheduler_module,
        "defer_to_thread_ordered",
        lambda *_args, **_kwargs: (worker, bounded),
    )
    stats = _Stats()
    scheduler = BackendScheduler(
        MagicMock(name="ConnectionManager"),
        stats=stats,  # type: ignore[arg-type]
        owns_connection_manager=False,
    )
    scheduler._queue = MagicMock(name="queue")

    ordered = scheduler._settle_token_async_ordered(
        "token",
        negative=False,
        log_message="ack failed",
    )
    assert ordered is not None
    operation, public = ordered
    outcomes: list[Any] = []
    public.addBoth(outcomes.append)

    bounded.errback(QueueError("broker down", operation="ack"))

    assert outcomes == [False]
    assert stats.counts["scheduler/ack_error"] == 1
    operation.callback(None)


# ---------------------------------------------------------------------------
# Open/close lifecycle callback guards
# ---------------------------------------------------------------------------


def test_open_effect_then_raise_publish_queue_does_not_clear_queue(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workers = _Workers()
    workers.preset.append(Deferred())
    workers.preset.append(_EffectThenRaiseOnceDeferred("addCallback"))
    monkeypatch.setattr(scheduler_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(scheduler_module, "_submit_thread", workers.submit)
    monkeypatch.setattr(
        scheduler_module,
        "bounded_deferred",
        lambda source, **_kwargs: source,
    )
    manager = MagicMock(name="manager")
    queue = MagicMock(name="queue")
    monkeypatch.setattr(scheduler_module, "BackendQueue", lambda **_kwargs: queue)
    scheduler = BackendScheduler(manager)
    spider = SimpleNamespace(name="open-effect-publish", crawler=None)

    opening = scheduler.open(spider)
    assert isinstance(opening, Deferred)
    workers.complete(0)
    assert len(workers.calls) == 2
    workers.complete(1)

    assert scheduler._queue is queue
    assert scheduler._lifecycle_state == "open"
    assert opening.called


def test_open_warmup_effect_then_raise_finishes_open_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workers = _Workers()
    workers.preset.append(_EffectThenRaiseOnceDeferred("addCallbacks"))
    workers.preset.append(Deferred())
    monkeypatch.setattr(scheduler_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(scheduler_module, "_submit_thread", workers.submit)
    monkeypatch.setattr(
        scheduler_module,
        "bounded_deferred",
        lambda source, **_kwargs: source,
    )
    manager = MagicMock(name="manager")
    queue = MagicMock(name="queue")
    monkeypatch.setattr(scheduler_module, "BackendQueue", lambda **_kwargs: queue)
    scheduler = BackendScheduler(manager)
    finish_calls = 0
    original_finish_open = scheduler._finish_open

    def counted_finish_open(spider: Any) -> Any:
        nonlocal finish_calls
        finish_calls += 1
        return original_finish_open(spider)

    scheduler._finish_open = counted_finish_open  # type: ignore[method-assign]
    spider = SimpleNamespace(name="open-effect-warmup", crawler=None)

    opening = scheduler.open(spider)
    assert isinstance(opening, Deferred)
    workers.complete(0)
    assert len(workers.calls) == 2
    workers.complete(1)

    assert finish_calls == 1
    assert scheduler._queue is queue
    assert scheduler._lifecycle_state == "open"
    assert opening.called


def test_generic_dupefilter_open_effect_then_raise_warms_up_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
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
    monkeypatch.setattr(scheduler_module, "BackendQueue", lambda **_kwargs: queue)
    dupefilter_open = _EffectThenRaiseOnceDeferred("addCallbacks")
    dupefilter = SimpleNamespace(
        open=MagicMock(return_value=dupefilter_open),
        close=MagicMock(),
    )
    scheduler = BackendScheduler(manager, dupefilter=dupefilter)
    spider = SimpleNamespace(name="generic-open-effect", crawler=None)

    opening = scheduler.open(spider)
    assert isinstance(opening, Deferred)
    dupefilter_open.callback(None)
    assert len(workers.calls) == 1
    workers.complete(0)
    assert len(workers.calls) == 2
    workers.complete(1)

    assert len(workers.calls) == 2
    assert scheduler._queue is queue
    assert scheduler._lifecycle_state == "open"
    assert opening.called


def test_close_after_open_observer_rejection_does_not_recurse(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def mirror_bounded(source: Deferred[Any], **_kwargs: Any) -> Deferred[Any]:
        view: Deferred[Any] = Deferred()
        source.addCallbacks(
            lambda value: view.callback(value) if not view.called else value,
            lambda failure: view.errback(failure) if not view.called else None,
        )
        return view

    workers = _Workers()
    warmup = _RejectingDeferred(
        ("addCallbacks", "addErrback"),
        reject_count=3,
    )
    workers.preset.append(warmup)
    monkeypatch.setattr(scheduler_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(scheduler_module, "_submit_thread", workers.submit)
    monkeypatch.setattr(scheduler_module, "bounded_deferred", mirror_bounded)
    manager = MagicMock(name="manager")
    scheduler = BackendScheduler(manager)
    spider = SimpleNamespace(name="open-observer-rejected", crawler=None)

    opening = scheduler.open(spider)
    assert isinstance(opening, Deferred)
    failures: list[BaseException] = []
    opening.addErrback(lambda failure: failures.append(failure.value))
    assert scheduler._lifecycle_state == "opening"

    closing = scheduler.close("cancel")
    assert isinstance(closing, Deferred)
    assert not closing.called

    warmup.callback(None)
    assert len(workers.calls) == 2
    workers.complete(1)

    assert closing.called
    assert failures
    assert scheduler._lifecycle_state == "closed"
    manager.close.assert_called_once_with()


def test_close_queue_worker_effect_then_raise_runs_teardown_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workers = _Workers()
    workers.preset.append(_EffectThenRaiseOnceDeferred("addCallbacks"))
    workers.preset.append(Deferred())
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
    workers.complete(0)
    assert len(workers.calls) == 2
    workers.complete(1)

    assert len(workers.calls) == 2
    assert closing.called
    assert scheduler._lifecycle_state == "closed"
    queue.close.assert_called_once_with()
    manager.close.assert_called_once_with()


def test_close_generic_dupefilter_effect_then_raise_releases_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workers = _Workers()
    workers.preset.append(Deferred())
    monkeypatch.setattr(scheduler_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(scheduler_module, "_submit_thread", workers.submit)
    monkeypatch.setattr(
        scheduler_module,
        "bounded_deferred",
        lambda source, **_kwargs: source,
    )
    manager = MagicMock(name="manager")
    close_deferred = _EffectThenRaiseOnceDeferred("addCallback")
    dupefilter = SimpleNamespace(
        open=MagicMock(),
        close=MagicMock(return_value=close_deferred),
    )
    scheduler = BackendScheduler(manager, dupefilter=dupefilter)

    closing = scheduler.close("finished")
    assert isinstance(closing, Deferred)
    close_deferred.callback(None)
    assert len(workers.calls) == 1
    workers.complete(0)

    assert len(workers.calls) == 1
    assert closing.called
    assert scheduler._lifecycle_state == "closed"
    dupefilter.close.assert_called_once_with("finished")
    manager.close.assert_called_once_with()


def test_close_release_worker_effect_then_raise_publishes_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workers = _Workers()
    workers.preset.append(_EffectThenRaiseOnceDeferred("addCallback"))
    monkeypatch.setattr(scheduler_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(scheduler_module, "_submit_thread", workers.submit)
    monkeypatch.setattr(
        scheduler_module,
        "bounded_deferred",
        lambda source, **_kwargs: source,
    )
    manager = MagicMock(name="manager")
    scheduler = BackendScheduler(manager)
    log_info = MagicMock()
    monkeypatch.setattr(scheduler_module.logger, "info", log_info)

    closing = scheduler.close("finished")
    assert isinstance(closing, Deferred)
    workers.complete(0)

    assert closing.called
    assert scheduler._lifecycle_state == "closed"
    manager.close.assert_called_once_with()
    assert (
        sum(
            1
            for call in log_info.call_args_list
            if call.args and call.args[0] == "Scheduler closed: %s"
        )
        == 1
    )


# ---------------------------------------------------------------------------
# Dupefilter log failure and enqueue failure accounting
# ---------------------------------------------------------------------------


class _LegacyLogFailingDupeFilter:
    def __init__(self, error: BaseException) -> None:
        self.error = error
        self.forget = MagicMock(name="forget")

    def request_seen(self, request: Request) -> bool:
        del request
        return True

    def log(self, request: Request, spider: Any) -> None:
        del request, spider
        raise self.error


class _AtomicLogFailingDupeFilter:
    def __init__(self, error: BaseException) -> None:
        self.error = error
        self.forget = MagicMock(name="forget")

    def request_seen(self, request: Request) -> bool:
        del request
        return True

    def request_seen_with_reservation(
        self,
        request: Request,
        owner: object,
    ) -> Any:
        del request, owner
        return SimpleNamespace(seen=True, reservation=None, observational=False)

    def commit_reservation(self, reservation: object) -> None:
        del reservation

    def rollback_reservation(self, reservation: object) -> None:
        del reservation

    def rollback_reservation_intent(self, owner: object) -> None:
        del owner

    def log(self, request: Request, spider: Any) -> None:
        del request, spider
        raise self.error


@pytest.mark.parametrize("atomic", [False, True])
@pytest.mark.parametrize(
    "error",
    [QueueError("log backend unavailable"), KeyboardInterrupt("log interrupted")],
)
def test_dupefilter_log_failure_preserves_duplicate_drop(
    atomic: bool,
    error: BaseException,
) -> None:
    stats = _Stats()
    dupefilter = (
        _AtomicLogFailingDupeFilter(error)
        if atomic
        else _LegacyLogFailingDupeFilter(error)
    )
    scheduler = BackendScheduler(
        MagicMock(name="ConnectionManager"),
        stats=stats,  # type: ignore[arg-type]
        dupefilter=dupefilter,
        owns_connection_manager=False,
    )
    scheduler._spider = SimpleNamespace(name="spider")
    queue = MagicMock(name="queue")
    scheduler._queue = queue
    request = Request("https://example.com/duplicate")

    assert scheduler.enqueue_request(request) is False

    queue.push.assert_not_called()
    dupefilter.forget.assert_not_called()
    assert stats.counts.get("scheduler/dupefilter_log_error") == 1
    assert "scheduler/dupefilter_error" not in stats.counts


def test_enqueue_process_control_flushes_deferred_rollback_diagnostic() -> None:
    class _Filter:
        def __init__(self) -> None:
            self.forget = MagicMock(side_effect=RuntimeError("forget failed"))

        def request_seen(self, request: Request) -> bool:
            del request
            return False

        def consume_reservation(self, request: Request) -> bool:
            del request
            return True

        def log(self, request: Request, spider: Any) -> None:
            del request, spider

    class _Queue:
        def push(self, request: Request, *, priority: float = 0.0) -> None:
            del request, priority
            raise KeyboardInterrupt("push interrupted")

    stats = _Stats()
    scheduler = BackendScheduler(
        MagicMock(name="ConnectionManager"),
        stats=stats,  # type: ignore[arg-type]
        dupefilter=_Filter(),
        owns_connection_manager=False,
    )
    scheduler._queue = _Queue()  # type: ignore[assignment]

    with pytest.raises(KeyboardInterrupt, match="push interrupted"):
        scheduler.enqueue_request(Request("https://example.com/interrupted"))

    assert stats.counts.get("scheduler/dupefilter_rollback_error") == 1


def test_snapshot_owner_empty_string_uses_non_empty_validation_message() -> None:
    from scrapy_extension.schedule._queue_config import _QueueComponentConfig

    class _Settings:
        def __init__(self, values: dict[str, Any]) -> None:
            self._values = values

        def get(self, key: str, default: Any = None) -> Any:
            return self._values.get(key, default)

        def getbool(self, key: str, default: bool = False) -> bool:
            del key
            return default

    settings = _Settings(
        {
            "SCRAPY_QUEUE_STRATEGY": "delay",
            "SCRAPY_QUEUE_SNAPSHOT_OWNER": "",
        }
    )
    config = _QueueComponentConfig.from_early_settings(settings)
    config = config.with_queue_key(settings, spider_name="spider-a")
    config = config.with_strategy_settings(settings)

    with pytest.raises(ConfigurationError) as exc_info:
        config.with_runtime_settings(settings)

    assert exc_info.value.setting_name == "SCRAPY_QUEUE_SNAPSHOT_OWNER"
    assert "must be a non-empty string or unset" in str(exc_info.value)


def test_bundled_dupefilter_subclass_open_signature_is_respected() -> None:
    class ZeroArgOpenDupeFilter(BackendDupeFilter):
        def __init__(self) -> None:
            super().__init__(None, membership_filter=MemoryMembershipFilter())
            self.calls: list[tuple[Any, ...]] = []

        def open(self) -> None:
            self.calls.append(())

    zero_arg = ZeroArgOpenDupeFilter()
    spider = SimpleNamespace(name="spider")
    _call_dupefilter_open(zero_arg, spider)
    assert zero_arg.calls == [()]

    class SpiderAwareOpenDupeFilter(BackendDupeFilter):
        def __init__(self) -> None:
            super().__init__(None, membership_filter=MemoryMembershipFilter())
            self.calls: list[tuple[Any, ...]] = []

        def open(self, spider: Any = None) -> None:
            self.calls.append((spider,))

    aware = SpiderAwareOpenDupeFilter()
    _call_dupefilter_open(aware, spider)
    assert aware.calls == [(spider,)]


# ---------------------------------------------------------------------------
# Factory ownership rollback
# ---------------------------------------------------------------------------


def test_factory_failure_releases_injected_owned_managers() -> None:
    queue_manager = MagicMock(name="queue-manager")
    snapshot_manager = MagicMock(name="snapshot-manager")

    with pytest.raises(ConfigurationError):
        BackendScheduler.from_settings(
            Settings(
                {
                    "SCRAPY_BACKEND_TYPE": "redis",
                    "SCRAPY_QUEUE_STRATEGY": "not-a-strategy",
                }
            ),
            connection_manager=queue_manager,
            snapshot_connection_manager=snapshot_manager,
        )

    queue_manager.close.assert_called_once_with()
    snapshot_manager.close.assert_called_once_with()


def test_factory_failure_respects_explicit_caller_owned_managers() -> None:
    queue_manager = MagicMock(name="queue-manager")
    snapshot_manager = MagicMock(name="snapshot-manager")

    with pytest.raises(ConfigurationError):
        BackendScheduler.from_settings(
            Settings(
                {
                    "SCRAPY_BACKEND_TYPE": "redis",
                    "SCRAPY_QUEUE_STRATEGY": "not-a-strategy",
                }
            ),
            connection_manager=queue_manager,
            owns_connection_manager=False,
            snapshot_connection_manager=snapshot_manager,
            owns_snapshot_connection_manager=False,
        )

    queue_manager.close.assert_not_called()
    snapshot_manager.close.assert_not_called()
