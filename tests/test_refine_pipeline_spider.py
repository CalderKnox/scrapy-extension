"""Regression tests for pipeline/spider close state and batched flush ordering."""

from __future__ import annotations

import threading
from types import SimpleNamespace

import pytest
from scrapy import Spider
from twisted.internet.defer import Deferred

import scrapy_extension.pipeline.pipeline as pipeline_module
from scrapy_extension.backends.base import BackendType
from scrapy_extension.backends.connectors import ConnectionManager
from scrapy_extension.pipeline.pipeline import BackendPipeline
from scrapy_extension.schedule.scheduler import BackendScheduler
from scrapy_extension.spider.spider_mixin import (
    BackendSpiderMixin,
    _ComponentConstruction,
)
from scrapy_extension.storage.strategies.batched import BatchedStorageStrategy


def test_recursive_close_failure_fences_admissions_until_retry_succeeds(mocker):
    manager = mocker.MagicMock()
    strategy = mocker.MagicMock()
    strategy.close.side_effect = [RuntimeError("flush failed"), None]
    pipeline = BackendPipeline(
        manager,
        storage_strategy=strategy,
        max_storage_errors=None,
    )
    spider = SimpleNamespace(name="recursive-close", crawler=None)
    pipeline._opened = True
    pipeline._opened_spider = spider
    close_results: list[object] = []
    store_calls: list[object] = []

    def store(item, _spider):
        store_calls.append(item)
        if len(store_calls) == 1:
            close_results.append(pipeline.close_spider(spider))
        return item

    mocker.patch.object(pipeline, "_process_item_unlocked", side_effect=store)
    item = {"value": 1}
    assert pipeline._process_item_sync(item, spider) is item
    assert close_results == [None]
    assert isinstance(pipeline._pending_close_error, RuntimeError)
    assert pipeline._closing is False
    strategy.close.assert_called_once_with()
    manager.close.assert_not_called()

    with pytest.raises(RuntimeError, match="pipeline close must be retried"):
        pipeline._process_item_sync({"value": 2}, spider)
    with pytest.raises(RuntimeError, match="pipeline close must be retried"):
        pipeline._open_spider_sync(spider)
    assert store_calls == [item]

    pipeline.close_spider(spider)
    assert strategy.close.call_count == 2
    manager.close.assert_called_once_with()
    assert pipeline._closed is True
    assert pipeline._pending_close_error is None


def test_async_close_retry_is_admitted_after_worker_failure(monkeypatch, mocker):
    monkeypatch.setattr(pipeline_module, "reactor_is_running", lambda: True)
    calls: list[tuple[Deferred[object], Deferred[object], object, tuple, dict]] = []

    def ordered(function, *args, **kwargs):
        operation: Deferred[object] = Deferred()
        bounded: Deferred[object] = Deferred()
        kwargs.pop("timeout", None)
        kwargs.pop("operation", None)
        calls.append((operation, bounded, function, args, kwargs))
        return operation, bounded

    monkeypatch.setattr(pipeline_module, "defer_to_thread_ordered", ordered)
    manager = mocker.MagicMock()
    strategy = mocker.MagicMock()
    strategy.close.side_effect = [RuntimeError("flush failed"), None]
    pipeline = BackendPipeline(manager, storage_strategy=strategy)
    spider = SimpleNamespace(name="async-retry", crawler=None)
    pipeline._opened = True
    pipeline._opened_spider = spider

    first = pipeline.close_spider(spider)
    failures: list[BaseException] = []
    first.addErrback(lambda failure: failures.append(failure.value))
    assert len(calls) == 1
    operation, bounded, function, args, kwargs = calls[0]
    with pytest.raises(RuntimeError, match="flush failed"):
        function(*args, **kwargs)
    assert pipeline._closing is True
    assert isinstance(pipeline._pending_close_error, RuntimeError)
    bounded.errback(RuntimeError("close worker failure"))
    operation.errback(RuntimeError("close worker failure"))
    assert failures
    assert str(failures[0]) == "close worker failure"
    assert not pipeline._closed

    second = pipeline.close_spider(spider)
    assert len(calls) == 2
    retry_operation, retry_bounded, retry_function, retry_args, retry_kwargs = calls[1]
    retry_function(*retry_args, **retry_kwargs)
    retry_operation.callback(None)
    retry_bounded.callback(None)
    assert second.called
    assert pipeline._closed is True
    assert pipeline._pending_close_error is None
    manager.close.assert_called_once_with()


class _KafkaSpider(BackendSpiderMixin, Spider):
    name = "claim-spider"
    backend_type = BackendType.KAFKA


def test_failed_consumer_queue_construction_releases_claim(mocker):
    manager = mocker.MagicMock(spec=ConnectionManager)
    mocker.patch.object(ConnectionManager, "get_manager", return_value=manager)
    spider = _KafkaSpider()
    spider.setup_backend()
    original = BackendScheduler.from_settings
    attempts = 0

    def flaky(settings, **kwargs):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError("queue factory down")
        return original(settings, **kwargs)

    mocker.patch.object(BackendScheduler, "from_settings", side_effect=flaky)
    with pytest.raises(RuntimeError, match="queue factory down"):
        spider.get_queue("first-queue")
    assert spider._consumer_queue_name is None
    assert "queue" not in spider._component_constructions

    queue = spider.get_queue("second-queue")
    assert queue.queue_name == "second-queue"
    spider.close_backend()


def test_failed_consumer_scheduler_construction_releases_claim(mocker):
    manager = mocker.MagicMock(spec=ConnectionManager)
    mocker.patch.object(ConnectionManager, "get_manager", return_value=manager)
    spider = _KafkaSpider()
    spider.setup_backend()
    mocker.patch.object(spider, "_resolve_scheduler_dupefilter", return_value=None)
    original = BackendScheduler.from_settings
    attempts = 0

    def flaky(settings, **kwargs):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError("scheduler factory down")
        return original(settings, **kwargs)

    mocker.patch.object(BackendScheduler, "from_settings", side_effect=flaky)
    with pytest.raises(RuntimeError, match="scheduler factory down"):
        spider.get_scheduler()
    assert spider._consumer_queue_name is None
    assert "scheduler" not in spider._component_constructions

    scheduler = spider.get_scheduler()
    assert scheduler.queue_key == "scheduler-queue:default:claim-spider"
    spider.close_backend()


def test_consumer_queue_claim_release_retains_shared_active_claim(mocker):
    spider = _KafkaSpider()
    spider._connection_manager = mocker.MagicMock(spec=ConnectionManager)
    first = _ComponentConstruction("queue", 0, threading.get_ident())
    second = _ComponentConstruction("scheduler", 0, threading.get_ident())
    first.claimed_queue = "shared-queue"
    second.claimed_queue = "shared-queue"
    spider._component_constructions = {"queue": first, "scheduler": second}
    spider._consumer_queue_name = "shared-queue"

    spider._release_consumer_queue_claim_locked(first, "shared-queue", None)
    assert first.claimed_queue is None
    assert spider._consumer_queue_name == "shared-queue"


def test_requeue_snapshot_tail_preserves_concurrent_buffer_oldest_timestamp(mocker):
    strategy = BatchedStorageStrategy(threshold=2)
    backend = mocker.Mock()
    with strategy._lock:
        strategy._in_flight_count = 1
        strategy._buffer.append((backend, "new", b"v", None))
        strategy._oldest_ts = 123.0

    assert strategy._requeue_snapshot_tail([(backend, "old", b"o", None)]) == 2
    assert strategy._oldest_ts == 123.0
    assert [entry[1] for entry in strategy._buffer] == ["old", "new"]
    assert strategy._in_flight_count == 0
