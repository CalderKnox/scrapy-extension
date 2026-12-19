"""Round-8 regressions for scheduler/pipeline/spider lifecycle boundaries."""

from __future__ import annotations

import threading
import time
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


class _StoreStrategy:
    """Synchronous strategy used to reproduce cross-thread store/close races."""

    emits_store_events = False

    def __init__(self, events: dict[str, threading.Event]) -> None:
        self.entered = events
        self.release_c = threading.Event()
        self.close_calls: list[int] = []

    def open(self) -> None:
        pass

    def store(
        self, backend: Any, key: str, data: bytes, ttl: int | None = None
    ) -> None:
        del backend, data, ttl
        self.entered[key].set()
        if key == "C":
            assert self.release_c.wait(5)

    def close(self) -> None:
        self.close_calls.append(threading.get_ident())


def test_pipeline_close_retry_while_store_outstanding_does_not_double_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stale same-thread wait flag must not let a store claim a fresh close."""
    monkeypatch.setattr(pipeline_module, "reactor_is_running", lambda: False)
    events = {"B": threading.Event(), "C": threading.Event()}
    strategy = _StoreStrategy(events)
    manager = SimpleNamespace(
        get_storage_backend=lambda: object(),
        close=lambda: None,
    )
    pipeline = BackendPipeline(manager, storage_strategy=strategy)
    spider = SimpleNamespace(name="r8-close-retry", crawler=None)
    pipeline._opened = True
    pipeline._opened_spider = spider
    pipeline._storage_supported = True
    pipeline._generate_item_key = lambda _spider: threading.current_thread().name

    errors: list[BaseException] = []
    b_close_results: list[Any] = []
    original_store = strategy.store

    def store(
        backend: Any,
        key: str,
        data: bytes,
        ttl: int | None = None,
    ) -> None:
        if key == "B":
            # A same-thread reentrant close sets the resume flag and returns
            # while another store (C) is still active.
            b_close_results.append(pipeline.close_spider(spider))
        original_store(backend, key, data, ttl)

    strategy.store = store  # type: ignore[method-assign]

    def run_c() -> None:
        try:
            pipeline.process_item({"value": "c"}, spider)
        except BaseException as exc:  # noqa: BLE001 - captured for assertion
            errors.append(exc)

    def run_b() -> None:
        try:
            pipeline.process_item({"value": "b"}, spider)
        except BaseException as exc:  # noqa: BLE001 - captured for assertion
            errors.append(exc)

    c_thread = threading.Thread(target=run_c, name="C")
    c_thread.start()
    assert events["C"].wait(5)

    b_thread = threading.Thread(target=run_b, name="B")
    b_thread.start()
    assert events["B"].wait(5)
    b_thread.join(5)
    assert not b_thread.is_alive()
    assert b_close_results == [None]
    assert pipeline._closing is True

    second_result: list[Any] = []

    def run_second_close() -> None:
        try:
            second_result.append(pipeline.close_spider(spider))
        except BaseException as exc:  # noqa: BLE001 - captured for assertion
            second_result.append(exc)

    second_thread = threading.Thread(target=run_second_close, name="second")
    second_thread.start()
    deadline = time.monotonic() + 5
    while (
        pipeline._close_owner_thread_id != second_thread.ident
        and time.monotonic() < deadline
    ):
        time.sleep(0.005)
    assert pipeline._close_owner_thread_id == second_thread.ident

    strategy.release_c.set()
    c_thread.join(5)
    second_thread.join(5)

    assert not c_thread.is_alive()
    assert not second_thread.is_alive()
    assert errors == []
    assert second_result == [None]
    assert len(strategy.close_calls) == 1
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
