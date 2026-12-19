"""Round-9 regressions for pipeline/spider lifecycle observer and fence edges."""

from __future__ import annotations

import threading
from types import SimpleNamespace
from typing import Any

import pytest
from scrapy import Spider
from scrapy.settings import Settings
from twisted.internet.defer import Deferred

import scrapy_extension.pipeline.pipeline as pipeline_module
import scrapy_extension.spider.spider_mixin as spider_module
import scrapy_extension.utils.reactor as reactor_module
from scrapy_extension.backends.base import BackendType
from scrapy_extension.backends.connectors import ConnectionManager
from scrapy_extension.pipeline.pipeline import BackendPipeline
from scrapy_extension.schedule.scheduler import BackendScheduler
from scrapy_extension.spider.spider_mixin import BackendSpiderMixin


class _RedisSpider(BackendSpiderMixin, Spider):
    name = "round-nine-pipeline-spider"
    backend_type = BackendType.REDIS


class _EffectThenRaiseOnceDeferred(Deferred[Any]):
    """Register the observer, raise once, then accept the retry attachment."""

    def __init__(self) -> None:
        super().__init__()
        self.attach_count = 0

    def addBoth(self, callback: Any, *args: Any, **kwargs: Any) -> Any:
        self.attach_count += 1
        result = super().addBoth(callback, *args, **kwargs)
        if self.attach_count == 1:
            raise KeyboardInterrupt("effect then raise")
        return result


class _RejectingBothDeferred(Deferred[Any]):
    def addBoth(self, *args: Any, **kwargs: Any) -> Any:
        del args, kwargs
        raise RuntimeError("addBoth rejected")


class _RejectingErrbackDeferred(Deferred[Any]):
    def addErrback(self, *args: Any, **kwargs: Any) -> Any:
        del args, kwargs
        raise RuntimeError("errback rejected")


class _SelectorRejectingDeferred(Deferred[Any]):
    """Reject the selector addCallback but keep normal Deferred observation."""

    def addCallback(self, *args: Any, **kwargs: Any) -> Any:
        del args, kwargs
        raise RuntimeError("selector rejected")


class _ControlledTimer:
    def __init__(self) -> None:
        self.cancelled = False

    def active(self) -> bool:
        return not self.cancelled

    def cancel(self) -> None:
        self.cancelled = True


class _ControlledReactor:
    def __init__(self) -> None:
        self.timers: list[_ControlledTimer] = []

    def callLater(self, _delay: float, _callback: Any) -> _ControlledTimer:
        timer = _ControlledTimer()
        self.timers.append(timer)
        return timer


def _errors(deferred: Deferred[Any]) -> list[BaseException]:
    errors: list[BaseException] = []
    deferred.addErrback(lambda failure: errors.append(failure.value))
    return errors


def test_process_item_rejects_while_sync_open_is_in_progress(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(pipeline_module, "reactor_is_running", lambda: False)
    open_entered = threading.Event()
    release_open = threading.Event()
    stored: list[str] = []

    class _Strategy:
        emits_store_events = False

        def open(self) -> None:
            open_entered.set()
            assert release_open.wait(5)

        def store(
            self, _backend: Any, key: str, _data: bytes, ttl: int | None = None
        ) -> None:
            del ttl
            stored.append(key)

        def close(self) -> None:
            pass

    class _Manager:
        def get_storage_backend(self) -> object:
            return object()

        def close(self) -> None:
            pass

    pipeline = BackendPipeline(_Manager(), storage_strategy=_Strategy())
    spider = SimpleNamespace(name="opening-pipeline", crawler=None)
    open_errors: list[BaseException] = []

    def run_open() -> None:
        try:
            pipeline.open_spider(spider)
        except BaseException as exc:  # noqa: BLE001 - asserted below
            open_errors.append(exc)

    opener = threading.Thread(target=run_open)
    opener.start()
    try:
        assert open_entered.wait(5)
        with pytest.raises(RuntimeError, match="pipeline open is still in progress"):
            pipeline.process_item({"value": 1}, spider)
        assert stored == []
        assert pipeline._active_store_count == 0
    finally:
        release_open.set()
        opener.join(5)
    assert not opener.is_alive()
    assert open_errors == []

    item = {"value": 2}
    assert pipeline.process_item(item, spider) is item
    assert len(stored) == 1
    pipeline.close_spider(spider)


def test_from_settings_releases_manager_when_legacy_lease_adoption_fails(
    mocker: Any,
) -> None:
    manager = mocker.MagicMock(name="manager")
    mocker.patch.object(ConnectionManager, "get_manager", return_value=manager)
    failure = KeyboardInterrupt("adopt interrupted")
    adopt = mocker.patch.object(
        ConnectionManager,
        "_adopt_latest_legacy_lease",
        side_effect=failure,
    )

    with pytest.raises(KeyboardInterrupt) as captured:
        BackendPipeline.from_settings(Settings({"SCRAPY_BACKEND_TYPE": "redis"}))

    assert captured.value is failure
    adopt.assert_called_once_with(manager)
    manager.close.assert_called_once_with()


def test_async_close_waiting_on_open_retries_observer_and_closes(
    monkeypatch: pytest.MonkeyPatch,
    mocker: Any,
) -> None:
    monkeypatch.setattr(pipeline_module, "reactor_is_running", lambda: True)
    opening_operation = _EffectThenRaiseOnceDeferred()
    close_jobs: list[tuple[Deferred[Any], Deferred[Any], Any, tuple[Any, ...]]] = []

    def ordered(function: Any, *args: Any, **kwargs: Any) -> Any:
        kwargs.pop("timeout", None)
        kwargs.pop("operation", None)
        operation: Deferred[Any] = Deferred()
        bounded: Deferred[Any] = Deferred()
        close_jobs.append((operation, bounded, function, args))
        return operation, bounded

    monkeypatch.setattr(pipeline_module, "defer_to_thread_ordered", ordered)
    manager = mocker.MagicMock(name="manager")
    strategy = mocker.MagicMock(name="strategy")
    strategy.emits_store_events = False
    pipeline = BackendPipeline(manager, storage_strategy=strategy)
    spider = SimpleNamespace(name="open-close-retry", crawler=None)
    pipeline._opening = True
    pipeline._opening_generation = 1
    pipeline._opening_operation = opening_operation

    closing = pipeline.close_spider(spider)
    assert isinstance(closing, Deferred)
    assert opening_operation.attach_count == 2
    assert pipeline._close_async_pending is True

    opening_operation.callback(None)

    assert pipeline._opening is False
    assert pipeline._opening_operation is None
    assert len(close_jobs) == 1
    operation, bounded, function, args = close_jobs[0]
    function(*args)
    operation.callback(None)
    bounded.callback(None)

    assert closing.called
    assert pipeline._closed is True
    strategy.close.assert_called_once_with()
    manager.close.assert_called_once_with()


def test_async_close_waiting_on_unobservable_open_lets_open_own_teardown(
    monkeypatch: pytest.MonkeyPatch,
    mocker: Any,
) -> None:
    monkeypatch.setattr(pipeline_module, "reactor_is_running", lambda: True)
    opening_operation = _RejectingBothDeferred()
    manager = mocker.MagicMock(name="manager")
    strategy = mocker.MagicMock(name="strategy")
    strategy.emits_store_events = False
    pipeline = BackendPipeline(manager, storage_strategy=strategy)
    spider = SimpleNamespace(name="open-close-fallback", crawler=None)
    pipeline._opening = True
    pipeline._opening_generation = 1
    pipeline._opening_operation = opening_operation

    closing = pipeline._close_spider_async(spider)
    errors = _errors(closing)
    assert errors
    assert "addBoth rejected" in str(errors[0])
    assert pipeline._close_async_pending is False
    assert pipeline._open_close_requested is True
    assert pipeline._opening is True

    # The open worker still owns the transition; its completion must perform
    # teardown rather than waiting for the rejected close continuation.
    pipeline._open_spider_sync(spider, opening_generation=1)

    assert pipeline._opening is False
    assert pipeline._closed is True
    strategy.open.assert_called_once_with()
    strategy.close.assert_called_once_with()
    manager.close.assert_called_once_with()


def test_async_close_waiting_on_settled_open_clears_unobserved_fence(
    monkeypatch: pytest.MonkeyPatch,
    mocker: Any,
) -> None:
    monkeypatch.setattr(pipeline_module, "reactor_is_running", lambda: True)
    opening_operation = _RejectingBothDeferred()
    opening_operation.callback(None)
    manager = mocker.MagicMock(name="manager")
    strategy = mocker.MagicMock(name="strategy")
    strategy.emits_store_events = False
    pipeline = BackendPipeline(manager, storage_strategy=strategy)
    spider = SimpleNamespace(name="open-close-settled", crawler=None)
    pipeline._opening = True
    pipeline._opening_generation = 1
    pipeline._opening_operation = opening_operation

    closing = pipeline._close_spider_async(spider)
    errors = _errors(closing)

    assert errors
    assert pipeline._opening is False
    assert pipeline._opening_operation is None
    assert pipeline._close_async_pending is False
    assert pipeline._open_close_requested is True


def test_item_async_tail_effect_then_raise_starts_one_worker(
    monkeypatch: pytest.MonkeyPatch,
    mocker: Any,
) -> None:
    monkeypatch.setattr(pipeline_module, "reactor_is_running", lambda: True)
    jobs: list[tuple[Deferred[Any], Deferred[Any], Any, tuple[Any, ...]]] = []

    def ordered(function: Any, *args: Any, **kwargs: Any) -> Any:
        kwargs.pop("timeout", None)
        kwargs.pop("operation", None)
        operation: Deferred[Any] = Deferred()
        bounded: Deferred[Any] = Deferred()
        jobs.append((operation, bounded, function, args))
        return operation, bounded

    monkeypatch.setattr(pipeline_module, "defer_to_thread_ordered", ordered)
    manager = mocker.MagicMock(name="manager")
    pipeline = BackendPipeline(manager, max_storage_errors=None)
    spider = SimpleNamespace(name="tail-effect-then-raise", crawler=None)
    pipeline._opened = True
    pipeline._opened_spider = spider
    tail = _EffectThenRaiseOnceDeferred()
    pipeline._async_tail = tail

    item = {"value": "one"}
    result = pipeline._process_item_async(item, spider)
    assert tail.attach_count == 2
    assert jobs == []
    assert pipeline._pending_item_admissions

    tail.callback(None)

    assert len(jobs) == 1
    operation, bounded, function, args = jobs[0]
    assert function(*args) is item
    operation.callback(item)
    bounded.callback(item)
    assert result.called
    assert result.result is item
    assert not pipeline._pending_item_admissions


def test_close_async_tail_effect_then_raise_starts_one_close_worker(
    monkeypatch: pytest.MonkeyPatch,
    mocker: Any,
) -> None:
    monkeypatch.setattr(pipeline_module, "reactor_is_running", lambda: True)
    jobs: list[tuple[Deferred[Any], Deferred[Any], Any, tuple[Any, ...]]] = []

    def ordered(function: Any, *args: Any, **kwargs: Any) -> Any:
        kwargs.pop("timeout", None)
        kwargs.pop("operation", None)
        operation: Deferred[Any] = Deferred()
        bounded: Deferred[Any] = Deferred()
        jobs.append((operation, bounded, function, args))
        return operation, bounded

    monkeypatch.setattr(pipeline_module, "defer_to_thread_ordered", ordered)
    manager = mocker.MagicMock(name="manager")
    strategy = mocker.MagicMock(name="strategy")
    strategy.emits_store_events = False
    pipeline = BackendPipeline(manager, storage_strategy=strategy)
    spider = SimpleNamespace(name="close-tail-effect-then-raise", crawler=None)
    pipeline._opened = True
    pipeline._opened_spider = spider
    tail = _EffectThenRaiseOnceDeferred()
    pipeline._async_tail = tail

    result = pipeline._close_spider_async(spider)
    assert tail.attach_count == 2
    assert jobs == []
    assert pipeline._closing is True
    assert pipeline._close_async_pending is True

    tail.callback(None)

    assert len(jobs) == 1
    operation, bounded, function, args = jobs[0]
    function(*args)
    operation.callback(None)
    bounded.callback(None)
    assert result.called
    assert pipeline._closed is True
    strategy.close.assert_called_once_with()
    manager.close.assert_called_once_with()


def test_authoritative_cleanup_survives_bounded_errback_rejection(mocker: Any) -> None:
    spider = _RedisSpider()
    authoritative: Deferred[Any] = Deferred()
    public = _RejectingErrbackDeferred()
    component = SimpleNamespace(_close_completion_deferred=authoritative)

    resolved = spider._authoritative_component_cleanup(component, public)
    assert resolved is authoritative

    sync_component = SimpleNamespace(
        close=mocker.MagicMock(return_value=public),
        _close_completion_deferred=authoritative,
    )
    mocker.patch.object(spider_module, "reactor_is_running", return_value=False)
    operation, error, succeeded = spider._start_component_close(
        "scheduler",
        sync_component,
        "retry",
    )
    assert operation is authoritative
    assert error is None
    assert succeeded is False


def test_get_scheduler_cleanup_waits_for_authority_after_bounded_rejection(
    mocker: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: False)
    spider = _RedisSpider()
    manager = mocker.MagicMock(spec=ConnectionManager)
    spider._connection_manager = manager
    authoritative: Deferred[Any] = Deferred()
    public = _RejectingErrbackDeferred()
    connection_manager = mocker.MagicMock(name="candidate-manager")
    connection_manager.set_monitor.side_effect = RuntimeError("monitor failed")
    candidate = SimpleNamespace(
        connection_manager=connection_manager,
        _snapshot_connection_manager=None,
        _monitor_backpressure_threshold=1_000,
        _monitor_pop_rate_window_s=60.0,
        close=mocker.MagicMock(return_value=public),
        _close_completion_deferred=authoritative,
    )
    mocker.patch.object(BackendScheduler, "from_settings", return_value=candidate)
    mocker.patch.object(spider, "_resolve_scheduler_dupefilter", return_value=None)
    mocker.patch.object(spider, "_mixin_queue_key", return_value="queue")

    with pytest.raises(RuntimeError, match="monitor failed"):
        spider.get_scheduler()

    assert spider._orphan_candidates == [("scheduler", candidate)]
    assert "scheduler" in spider._component_constructions
    candidate.close.assert_called_once_with("mixin-scheduler-factory-failed")
    manager.close.assert_not_called()

    authoritative.callback(None)

    assert spider._orphan_candidates == []
    assert "scheduler" not in spider._component_constructions
    assert spider.close_backend() is None
    manager.close.assert_called_once_with()


def test_on_spider_closed_observer_rejection_returns_close_authority(
    mocker: Any,
) -> None:
    spider = _RedisSpider()
    close_result = _RejectingErrbackDeferred()
    mocker.patch.object(spider, "close_backend", return_value=close_result)

    returned = spider._on_spider_closed(spider, reason="finished")

    assert returned is close_result


def test_close_backend_queue_observer_rejection_is_retryable(
    mocker: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: False)
    spider = _RedisSpider()
    manager = mocker.MagicMock(spec=ConnectionManager)
    spider._connection_manager = manager
    queue = mocker.MagicMock(name="queue")
    spider._queue = queue
    worker = _RejectingBothDeferred()
    mocker.patch.object(
        spider,
        "_start_component_close",
        return_value=(worker, None, False),
    )

    with pytest.raises(RuntimeError, match="addBoth rejected"):
        spider.close_backend()

    assert spider._queue is queue
    assert spider._close_in_progress is False
    assert spider._close_deferred is None
    manager.close.assert_not_called()

    mocker.patch.object(
        spider,
        "_start_component_close",
        return_value=(None, None, True),
    )
    assert spider.close_backend() is None
    assert spider._queue is None
    manager.close.assert_called_once_with()


def test_close_backend_direct_settle_attachment_failure_is_retryable(
    mocker: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _RejectSettleDeferred(Deferred[Any]):
        def __init__(self) -> None:
            super().__init__()
            self.add_both_calls = 0

        def addBoth(self, callback: Any, *args: Any, **kwargs: Any) -> Any:
            self.add_both_calls += 1
            if self.add_both_calls > 1:
                raise RuntimeError("settle attach rejected")
            return super().addBoth(callback, *args, **kwargs)

    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: False)
    spider = _RedisSpider()
    manager = mocker.MagicMock(spec=ConnectionManager)
    spider._connection_manager = manager
    queue = mocker.MagicMock(name="queue")
    spider._queue = queue
    worker = _RejectSettleDeferred()
    mocker.patch.object(
        spider,
        "_start_component_close",
        return_value=(worker, None, False),
    )

    returned = spider.close_backend()
    assert isinstance(returned, Deferred)
    errors = _errors(returned)
    assert errors
    assert "settle attach rejected" in str(errors[0])
    assert spider._close_in_progress is False
    assert spider._close_deferred is None
    assert spider._queue is queue
    manager.close.assert_not_called()

    mocker.patch.object(
        spider,
        "_start_component_close",
        return_value=(None, None, True),
    )
    assert spider.close_backend() is None
    assert spider._queue is None
    manager.close.assert_called_once_with()


def test_close_backend_scheduler_attachment_rejection_is_retryable(
    mocker: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    controlled_reactor = _ControlledReactor()
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(reactor_module, "_reactor", lambda: controlled_reactor)
    monkeypatch.setattr(
        spider_module,
        "bounded_deferred",
        lambda source, **_kwargs: source,
    )
    spider = _RedisSpider()
    manager = mocker.MagicMock(spec=ConnectionManager)
    spider._connection_manager = manager
    scheduler = mocker.MagicMock(name="scheduler")
    scheduler._reactor_io_timeout = 1.0
    scheduler._close_completion_deferred = None
    scheduler.close.return_value = _RejectingBothDeferred()
    spider._scheduler = scheduler

    returned = spider.close_backend()
    assert isinstance(returned, Deferred)
    errors = _errors(returned)
    assert errors
    assert "scheduler close callback attachment failed" in str(errors[0])
    assert spider._close_in_progress is False
    assert spider._close_deferred is None
    assert spider._scheduler is scheduler
    manager.close.assert_not_called()

    scheduler.close.return_value = None
    assert spider.close_backend() is None
    assert spider._scheduler is None
    manager.close.assert_called_once_with()


def test_orphan_cleanup_selector_rejection_waits_for_nested_authority(
    mocker: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: True)
    nested: Deferred[Any] = Deferred()
    lease = mocker.MagicMock(name="lease")

    class _Queue:
        def __init__(self) -> None:
            self._connection_manager_lease = lease

        def close(self) -> Deferred[Any]:
            return nested

    component = _Queue()
    monkeypatch.setattr(
        "scrapy_extension.queue.queue.BackendQueue",
        _Queue,
    )
    spider = _RedisSpider()
    spider._connection_manager = mocker.MagicMock(spec=ConnectionManager)
    spider._orphan_candidates = [("queue", component)]
    worker = _SelectorRejectingDeferred()
    monkeypatch.setattr(spider_module, "deferToThread", lambda *_a, **_k: worker)

    cleanup = spider._cleanup_orphan_candidates("retry")
    assert isinstance(cleanup, Deferred)
    assert getattr(worker, spider_module._SELECTOR_UNWRAP_MISSING) is True

    worker.callback((True, nested))
    # The selector failed, so the nested component authority must be awaited
    # before the candidate is removed or its lease released.
    assert not cleanup.called
    assert spider._orphan_candidates == [("queue", component)]
    lease.release.assert_not_called()

    nested.callback(None)
    assert cleanup.called
    assert cleanup.result is None
    assert spider._orphan_candidates == []
    assert spider._orphan_leases == []
    lease.release.assert_called_once_with()


def test_orphan_candidate_cleanup_retry_success_clears_prior_failure(
    mocker: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: False)
    spider = _RedisSpider()
    spider._connection_manager = mocker.MagicMock(spec=ConnectionManager)
    candidate = SimpleNamespace(
        close=mocker.MagicMock(side_effect=[RuntimeError("first close"), None])
    )
    spider._orphan_candidates = [("scheduler", candidate)]

    first_error = spider._cleanup_orphan_candidates("retry")
    assert isinstance(first_error, RuntimeError)
    assert str(first_error) == "first close"
    assert spider._orphan_candidates == [("scheduler", candidate)]

    assert spider._cleanup_orphan_candidates("retry") is None
    assert spider._orphan_candidates == []
    assert spider._orphan_candidate_failures == {}
    assert candidate.close.call_count == 2


def test_close_after_construction_wait_dedupes_duplicate_operations(
    mocker: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spider = _RedisSpider()
    spider._connection_manager = mocker.MagicMock(spec=ConnectionManager)
    operation: Deferred[Any] = Deferred()
    wait_worker: Deferred[Any] = Deferred()
    wait_worker.callback(None)
    monkeypatch.setattr(spider_module, "_submit_thread", lambda _fn: wait_worker)
    monkeypatch.setattr(
        spider_module,
        "bounded_deferred",
        lambda source, **_kwargs: source,
    )
    close_calls: list[bool] = []

    def fake_close() -> None:
        with spider._lifecycle_lock:
            spider._close_wait_finishing = False
            spider._close_in_progress = False
            spider._close_owner_thread_id = None
            spider._close_deferred = None
        close_calls.append(True)
        return None

    monkeypatch.setattr(spider, "close_backend", fake_close)

    public = spider._close_after_construction_wait(
        (),
        (operation, operation),
        threading.get_ident(),
    )
    operation.callback(None)

    assert public.called
    assert close_calls == [True]
    assert spider._close_in_progress is False
    assert spider._close_deferred is None


def test_setup_backend_retired_manager_without_backend_type_is_clear_error(
    mocker: Any,
) -> None:
    spider = _RedisSpider()
    spider.backend_type = None
    retired = mocker.MagicMock(spec=ConnectionManager)
    retired._retired = True
    spider._connection_manager = retired

    with pytest.raises(RuntimeError, match="backend_type must be set"):
        spider.setup_backend()

    assert spider._connection_manager is None
    assert spider._setup_attempt is None
    retired.close.assert_not_called()


def test_close_after_construction_wait_dedupes_shared_async_operation(
    mocker: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: True)
    spider = _RedisSpider()
    spider._connection_manager = mocker.MagicMock(spec=ConnectionManager)
    operation: Deferred[Any] = Deferred()
    spider._async_component_operations["connect:1"] = operation
    spider._async_component_operations["alias:1"] = operation
    captured: list[tuple[Any, ...]] = []
    gate: Deferred[Any] = Deferred()

    def fake_wait(waiters: Any, operations: Any, _thread: Any) -> Deferred[Any]:
        captured.append((waiters, operations))
        return gate

    mocker.patch.object(spider, "_close_after_construction_wait", side_effect=fake_wait)
    result = spider.close_backend()
    assert result is gate
    assert len(captured) == 1
    assert captured[0][1] == (operation,)
