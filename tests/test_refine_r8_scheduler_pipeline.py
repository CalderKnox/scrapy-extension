"""Round-8 regressions for scheduler/pipeline/spider lifecycle boundaries."""

from __future__ import annotations

import threading
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest
from scrapy import Spider
from twisted.internet.defer import Deferred

import scrapy_extension.pipeline.pipeline as pipeline_module
from scrapy_extension.backends.base import BackendType
from scrapy_extension.backends.connectors import ConnectionManager
from scrapy_extension.exceptions import ConfigurationError
from scrapy_extension.pipeline.pipeline import BackendPipeline
from scrapy_extension.schedule.scheduler import BackendScheduler
from scrapy_extension.spider.spider_mixin import BackendSpiderMixin
from scrapy_extension.storage.strategies.batched import BatchedStorageStrategy


def test_pipeline_close_retry_while_store_outstanding_does_not_double_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A retry by the original owner must not race the last store to close."""
    monkeypatch.setattr(pipeline_module, "reactor_is_running", lambda: False)
    owner = threading.get_ident()
    entered = threading.Event()
    release = threading.Event()
    close_calls: list[int] = []
    recursive_results: list[Any] = []
    errors: list[BaseException] = []
    spider = SimpleNamespace(name="r8-close-retry", crawler=None)

    def store(*_args: Any, **_kwargs: Any) -> None:
        if threading.get_ident() == owner:
            recursive_results.append(pipeline.close_spider(spider))
        else:
            entered.set()
            if not release.wait(5):
                errors.append(TimeoutError("store was not released by close retry"))

    strategy = SimpleNamespace(
        emits_store_events=False,
        store=store,
        close=lambda: close_calls.append(threading.get_ident()),
    )
    manager = SimpleNamespace(get_storage_backend=object, close=MagicMock())
    pipeline = BackendPipeline(manager, storage_strategy=strategy)
    pipeline._opened = True
    pipeline._opened_spider = spider
    pipeline._storage_supported = True

    def run_store() -> None:
        try:
            pipeline.process_item({"value": "outstanding"}, spider)
        except BaseException as exc:  # noqa: BLE001 - captured for assertion
            errors.append(exc)

    # Release the other store only once the retry owns the condition wait.
    # Its completion cannot notify until wait() releases the lifecycle lock.
    wait = pipeline._store_condition.wait

    def wait_for_store() -> None:
        assert pipeline._close_owner_thread_id == owner
        assert not pipeline._close_waiting_for_stores
        release.set()
        assert wait(timeout=5)

    monkeypatch.setattr(pipeline._store_condition, "wait", wait_for_store)
    worker = threading.Thread(target=run_store)
    worker.start()
    try:
        assert entered.wait(5)
        # Retry on this same live thread, not a new thread that might happen
        # to reuse the original owner's identifier.
        pipeline.process_item({"value": "owner"}, spider)
        assert recursive_results == [None]
        assert pipeline._closing
        assert pipeline._close_waiting_for_stores
        assert not close_calls
        assert pipeline.close_spider(spider) is None
        assert release.is_set()
    finally:
        release.set()
        worker.join(5)

    assert not worker.is_alive()
    assert errors == []
    assert close_calls == [owner]
    manager.close.assert_called_once_with()
    assert pipeline._closed is True
    assert pipeline._closing is False


def test_pipeline_async_close_releases_reservation_when_worker_fails_before_claim(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An interrupted spider resolution must not wedge the async close reservation."""
    monkeypatch.setattr(pipeline_module, "reactor_is_running", lambda: True)
    calls: list[tuple[Deferred[Any], Deferred[Any], Any, tuple[Any, ...]]] = []

    def ordered(function: Any, *args: Any, **_kwargs: Any) -> Any:
        operation: Deferred[Any] = Deferred()
        bounded: Deferred[Any] = Deferred()
        calls.append((operation, bounded, function, args))
        return operation, bounded

    monkeypatch.setattr(pipeline_module, "defer_to_thread_ordered", ordered)
    manager = MagicMock(name="manager")
    pipeline = BackendPipeline(manager)
    pipeline._storage_supported = True

    class _RaisingCrawler:
        @property
        def spider(self) -> Any:
            raise KeyboardInterrupt("resolution interrupted")

    pipeline._crawler = _RaisingCrawler()

    result = pipeline.close_spider()
    assert isinstance(result, Deferred)
    result_errors: list[BaseException] = []
    result.addErrback(lambda failure: result_errors.append(failure.value))

    operation, bounded, function, args = calls.pop(0)
    with pytest.raises(KeyboardInterrupt, match="resolution interrupted"):
        function(*args)
    operation.errback(KeyboardInterrupt("resolution interrupted"))
    bounded.errback(KeyboardInterrupt("resolution interrupted"))
    assert result.called
    assert result_errors
    assert pipeline._closing is False
    assert pipeline._close_async_pending is False
    assert pipeline._close_owner_thread_id is None
    assert pipeline._pending_close_error is None

    # The released reservation admits a retry that can complete teardown.
    pipeline._crawler = None
    spider = SimpleNamespace(name="r8-close", crawler=None)
    pipeline._opened = True
    pipeline._opened_spider = spider
    retry = pipeline.close_spider(spider)
    assert isinstance(retry, Deferred)
    operation, bounded, function, args = calls.pop(0)
    function(*args)
    operation.callback(None)
    bounded.callback(None)
    assert retry.called
    assert pipeline._closed is True
    assert manager.close.call_count == 1


def test_pipeline_constructor_strategy_monitor_failure_releases_resources(
    mocker: Any,
) -> None:
    """A strategy set_monitor failure rolls back attachment and manager ownership."""
    manager = mocker.MagicMock(name="manager")
    lease = mocker.MagicMock(name="lease", manager=manager)
    release = mocker.patch(
        "scrapy_extension.backends.connectors.release_manager_acquire"
    )
    strategy = BatchedStorageStrategy(threshold=2)
    strategy.set_monitor = mocker.MagicMock(  # type: ignore[method-assign]
        side_effect=RuntimeError("monitor rejected")
    )

    with pytest.raises(RuntimeError, match="monitor rejected"):
        BackendPipeline(
            manager,
            storage_strategy=strategy,
            connection_manager_lease=lease,
        )

    assert strategy._closed is True
    release.assert_called_once_with(lease, exact=True)
    manager.close.assert_not_called()


@pytest.mark.parametrize("backend_type", [None, BackendType.REDIS])
def test_get_scheduler_does_not_resolve_dupefilter_when_factory_fails(
    mocker: Any,
    backend_type: Any,
) -> None:
    """Scheduler validation failure must not create or leak a dupefilter acquire."""

    class _Spider(BackendSpiderMixin, Spider):
        name = "r8-scheduler-failure"
        pass

    _Spider.backend_type = backend_type
    spider = _Spider()
    spider._connection_manager = mocker.MagicMock(spec=ConnectionManager)
    fake_dupefilter = SimpleNamespace(close=mocker.MagicMock())
    resolve = mocker.patch.object(
        spider,
        "_resolve_scheduler_dupefilter",
        return_value=fake_dupefilter,
    )
    mocker.patch.object(
        BackendScheduler,
        "from_settings",
        side_effect=ConfigurationError(
            "Invalid SCRAPY_QUEUE_STRATEGY",
            setting_name="SCRAPY_QUEUE_STRATEGY",
        ),
    )

    with pytest.raises(ConfigurationError, match="Invalid SCRAPY_QUEUE_STRATEGY"):
        spider.get_scheduler()

    resolve.assert_not_called()
    fake_dupefilter.close.assert_not_called()
    assert "scheduler" not in spider._component_constructions
    assert spider._scheduler is None


def test_get_scheduler_cleans_candidate_when_dupefilter_resolution_fails(
    mocker: Any,
) -> None:
    """A failure after scheduler construction disposes the unpublished candidate."""

    class _Spider(BackendSpiderMixin, Spider):
        name = "r8-scheduler-candidate"
        backend_type = BackendType.REDIS

    spider = _Spider()
    spider._connection_manager = mocker.MagicMock(spec=ConnectionManager)
    candidate = SimpleNamespace(
        connection_manager=mocker.MagicMock(),
        _snapshot_connection_manager=None,
        close=mocker.MagicMock(),
    )
    mocker.patch.object(BackendScheduler, "from_settings", return_value=candidate)
    mocker.patch.object(
        spider,
        "_resolve_scheduler_dupefilter",
        side_effect=ConfigurationError(
            "Invalid SCRAPY_DUPEFILTER_KEY",
            setting_name="SCRAPY_DUPEFILTER_KEY",
        ),
    )

    with pytest.raises(ConfigurationError, match="Invalid SCRAPY_DUPEFILTER_KEY"):
        spider.get_scheduler()

    candidate.close.assert_called_once_with("mixin-scheduler-factory-failed")
    assert spider._scheduler is None
    assert spider._orphan_candidates == []
    assert "scheduler" not in spider._component_constructions


def test_get_scheduler_attaches_resolved_dupefilter_and_authorizes_release_owner(
    mocker: Any,
) -> None:
    """A scheduler built without a filter still adopts and authorizes the resolved one."""

    class _Spider(BackendSpiderMixin, Spider):
        name = "r8-scheduler-attach"
        backend_type = BackendType.REDIS

    spider = _Spider()
    manager = mocker.MagicMock(spec=ConnectionManager)
    spider._connection_manager = manager
    connection_manager = mocker.MagicMock(name="candidate-manager")
    candidate = SimpleNamespace(
        connection_manager=connection_manager,
        _monitor_backpressure_threshold=1_000,
        _monitor_pop_rate_window_s=60.0,
        _snapshot_connection_manager=None,
        _authorize_dupefilter_release_owner=mocker.MagicMock(),
        close=mocker.MagicMock(),
    )
    dupefilter = SimpleNamespace(close=mocker.MagicMock())
    mocker.patch.object(BackendScheduler, "from_settings", return_value=candidate)
    mocker.patch.object(
        spider,
        "_resolve_scheduler_dupefilter",
        return_value=dupefilter,
    )

    assert spider.get_scheduler() is candidate

    candidate._authorize_dupefilter_release_owner.assert_called_once_with(dupefilter)
    assert candidate.dupefilter is dupefilter
    assert candidate._owns_dupefilter is True
    assert spider._scheduler is candidate


class _RejectingErrbackDeferred(Deferred[Any]):
    def addErrback(self, *args: Any, **kwargs: Any) -> Any:
        del args, kwargs
        raise RuntimeError("observer attachment rejected")


def test_scheduler_factory_cleanup_observer_rejection_releases_managers(
    mocker: Any,
) -> None:
    """An unobservable factory cleanup must not strand owned manager acquires."""
    manager = mocker.MagicMock(name="manager")
    scheduler = BackendScheduler(manager)

    scheduler._observe_factory_cleanup(
        _RejectingErrbackDeferred(),
        on_failure=mocker.MagicMock(),
    )

    manager.close.assert_called_once_with()
    assert scheduler._manager_released is True
