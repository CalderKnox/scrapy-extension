"""Round-2 regression tests for pipeline admissions and spider close waiting."""

from __future__ import annotations

import threading
from types import SimpleNamespace

from scrapy import Spider
from twisted.internet.defer import Deferred

import scrapy_extension.pipeline.pipeline as pipeline_module
import scrapy_extension.spider.spider_mixin as spider_module
from scrapy_extension.backends.base import BackendType
from scrapy_extension.backends.connectors import ConnectionManager
from scrapy_extension.pipeline.pipeline import BackendPipeline
from scrapy_extension.spider.spider_mixin import (
    BackendSpiderMixin,
    _ComponentConstruction,
)


def test_async_item_admitted_before_close_still_stores(monkeypatch, mocker):
    """An item admitted before close may run after close admission but before its worker."""
    calls: list[tuple[Deferred[object], Deferred[object], object, tuple, dict]] = []

    def ordered(function, *args, **kwargs):
        operation: Deferred[object] = Deferred()
        bounded: Deferred[object] = Deferred()
        kwargs.pop("timeout", None)
        kwargs.pop("operation", None)
        calls.append((operation, bounded, function, args, kwargs))
        return operation, bounded

    monkeypatch.setattr(pipeline_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(pipeline_module, "defer_to_thread_ordered", ordered)
    manager = mocker.MagicMock()
    backend = manager.get_storage_backend.return_value
    pipeline = BackendPipeline(manager)
    pipeline._storage_supported = True
    spider = SimpleNamespace(name="admitted-item", crawler=None)
    pipeline._opened = True
    pipeline._opened_spider = spider

    first_item = {"value": "first"}
    second_item = {"value": "second"}
    first = pipeline.process_item(first_item, spider)
    second = pipeline.process_item(second_item, spider)
    assert len(calls) == 1
    closing = pipeline.close_spider(spider)

    operation, bounded, function, args, kwargs = calls[0]
    assert function(*args, **kwargs) is first_item
    operation.callback(first_item)
    bounded.callback(first_item)

    assert len(calls) == 2
    second_operation, second_bounded, second_function, second_args, second_kwargs = (
        calls[1]
    )
    assert second_function(*second_args, **second_kwargs) is second_item
    second_operation.callback(second_item)
    second_bounded.callback(second_item)

    assert len(calls) == 3
    close_operation, close_bounded, close_function, close_args, close_kwargs = calls[2]
    close_function(*close_args, **close_kwargs)
    close_operation.callback(None)
    close_bounded.callback(None)

    assert backend.store.call_count == 2
    assert first.called
    assert second.called
    assert closing.called
    assert pipeline._closed is True
    manager.close.assert_called_once_with()


def test_async_close_tolerates_spider_resolution_failure(monkeypatch, mocker):
    """Async close must mirror sync close's teardown when _resolve_spider fails."""
    calls: list[tuple[Deferred[object], Deferred[object], object, tuple, dict]] = []

    def ordered(function, *args, **kwargs):
        operation: Deferred[object] = Deferred()
        bounded: Deferred[object] = Deferred()
        kwargs.pop("timeout", None)
        kwargs.pop("operation", None)
        calls.append((operation, bounded, function, args, kwargs))
        return operation, bounded

    monkeypatch.setattr(pipeline_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(pipeline_module, "defer_to_thread_ordered", ordered)
    manager = mocker.MagicMock()
    pipeline = BackendPipeline(manager)
    pipeline._opened = True

    closing = pipeline.close_spider()
    assert isinstance(closing, Deferred)
    assert len(calls) == 1
    operation, bounded, function, args, kwargs = calls[0]
    function(*args, **kwargs)
    operation.callback(None)
    bounded.callback(None)

    assert closing.called
    assert pipeline._closed is True
    manager.close.assert_called_once_with()


class _KafkaSpider(BackendSpiderMixin, Spider):
    name = "claim-overlap"
    backend_type = BackendType.KAFKA


def _capture(function, errors: list[BaseException]) -> None:
    try:
        function()
    except BaseException as exc:  # noqa: BLE001 - assert on captured failure
        errors.append(exc)


def test_overlapping_failed_consumer_claims_restore_original_binding(mocker):
    """Two overlapping failed claims restore the pre-overlap claim only after both fail."""
    spider = _KafkaSpider()
    spider._connection_manager = mocker.MagicMock(spec=ConnectionManager)
    mocker.patch.object(spider, "_resolve_scheduler_dupefilter", return_value=None)
    entered = {"queue": threading.Event(), "scheduler": threading.Event()}
    release = {"queue": threading.Event(), "scheduler": threading.Event()}

    def factory(_settings, **_kwargs):
        name = threading.current_thread().name
        entered[name].set()
        assert release[name].wait(5)
        raise RuntimeError(f"{name} factory down")

    from scrapy_extension.schedule.scheduler import BackendScheduler

    mocker.patch.object(BackendScheduler, "from_settings", side_effect=factory)
    mocker.patch.object(spider, "_mixin_queue_key", return_value="shared-queue")
    queue_errors: list[BaseException] = []
    scheduler_errors: list[BaseException] = []
    queue_thread = threading.Thread(
        target=_capture,
        args=(lambda: spider.get_queue("shared-queue"), queue_errors),
        name="queue",
    )
    scheduler_thread = threading.Thread(
        target=_capture,
        args=(lambda: spider.get_scheduler(), scheduler_errors),
        name="scheduler",
    )
    try:
        queue_thread.start()
        assert entered["queue"].wait(5)
        scheduler_thread.start()
        assert entered["scheduler"].wait(5)
        release["queue"].set()
        queue_thread.join(5)
        assert not queue_thread.is_alive()
        assert len(queue_errors) == 1
        assert str(queue_errors[0]) == "queue factory down"
        assert spider._consumer_queue_name == "shared-queue"

        release["scheduler"].set()
        scheduler_thread.join(5)
        assert not scheduler_thread.is_alive()
        assert len(scheduler_errors) == 1
        assert str(scheduler_errors[0]) == "scheduler factory down"
        assert spider._consumer_queue_name is None
    finally:
        release["queue"].set()
        release["scheduler"].set()
        queue_thread.join(5)
        scheduler_thread.join(5)


def test_construction_wait_submission_failure_fails_close_without_closing(
    mocker, monkeypatch
):
    """A rejected wait worker must not report the construction fence as satisfied."""
    spider = _KafkaSpider()
    manager = mocker.MagicMock(spec=ConnectionManager)
    spider._connection_manager = manager
    construction = _ComponentConstruction(
        "queue",
        spider._component_generation,
        threading.get_ident() + 1,
    )
    spider._component_constructions["queue"] = construction

    def reject(*_args, **_kwargs):
        raise RuntimeError("thread pool closed")

    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(spider_module, "deferToThread", reject)

    returned = spider.close_backend()
    assert isinstance(returned, Deferred)
    failures: list[BaseException] = []
    returned.addErrback(lambda failure: failures.append(failure.value))
    assert failures
    assert str(failures[0]) == "thread pool closed"
    assert spider._close_in_progress is False
    assert spider._close_deferred is None
    assert spider._connection_manager is manager
    manager.close.assert_not_called()
    construction.done.set()
