"""Round-6 regressions for lifecycle admission and close-state ownership."""

from __future__ import annotations

import threading
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from scrapy import Spider
from twisted.internet.defer import Deferred

import scrapy_extension.pipeline.pipeline as pipeline_module
import scrapy_extension.spider.spider_mixin as spider_module
from scrapy_extension.backends.base import BackendType
from scrapy_extension.pipeline.pipeline import BackendPipeline
from scrapy_extension.spider.spider_mixin import BackendSpiderMixin


class _RedisSpider(BackendSpiderMixin, Spider):
    name = "round-six"
    backend_type = BackendType.REDIS


def test_sync_open_rejects_concurrent_open_while_opening(monkeypatch) -> None:
    monkeypatch.setattr(pipeline_module, "reactor_is_running", lambda: False)
    entered = threading.Event()
    release = threading.Event()
    open_calls: list[int] = []
    manager_closed: list[bool] = []

    def open_strategy() -> None:
        open_calls.append(threading.get_ident())
        if len(open_calls) == 1:
            entered.set()
            assert release.wait(5)

    manager = SimpleNamespace(
        get_storage_backend=lambda: None,
        close=lambda: manager_closed.append(True),
    )
    strategy = SimpleNamespace(
        open=open_strategy,
        close=lambda: None,
        store=lambda *_args, **_kwargs: None,
        emits_store_events=False,
    )
    pipeline = BackendPipeline(manager, storage_strategy=strategy)
    spider = SimpleNamespace(name="concurrent-open", crawler=None)
    errors: list[BaseException] = []

    def run_open() -> None:
        try:
            pipeline.open_spider(spider)
        except BaseException as exc:  # noqa: BLE001 - assert on captured failure
            errors.append(exc)

    worker = threading.Thread(target=run_open)
    try:
        worker.start()
        assert entered.wait(5)
        with pytest.raises(
            RuntimeError,
            match="pipeline lifecycle transition is already in progress",
        ):
            pipeline.open_spider(spider)
        assert len(open_calls) == 1
        assert pipeline._closed is False
    finally:
        release.set()
        worker.join(5)

    assert not worker.is_alive()
    assert errors == []
    assert len(open_calls) == 1
    assert pipeline._opened is True
    assert pipeline._closed is False
    assert manager_closed == []


def test_spider_opened_does_not_connect_while_close_owns_manager(
    monkeypatch,
) -> None:
    spider = _RedisSpider()
    manager = SimpleNamespace(connect=Mock(name="connect"), close=Mock(name="mclose"))
    spider._connection_manager = manager
    scheduler_close: Deferred[None] = Deferred()
    spider._scheduler = SimpleNamespace(close=Mock(return_value=scheduler_close))
    ordered_calls: list[tuple[object, ...]] = []

    def ordered(*args, **_kwargs):
        ordered_calls.append(args)
        return Deferred(), Deferred()

    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(
        spider_module,
        "bounded_deferred",
        lambda source, **_kwargs: source,
    )
    monkeypatch.setattr(spider_module, "defer_to_thread_ordered", ordered)

    closing = spider.close_backend()
    assert isinstance(closing, Deferred)
    assert spider._close_in_progress is True

    assert spider._on_spider_opened(spider) is None
    assert ordered_calls == []
    assert manager.connect.call_count == 0

    scheduler_close.callback(None)
    assert closing.called
    assert manager.close.call_count == 1
    assert spider._close_in_progress is False


def test_completed_direct_close_does_not_leave_stale_close_deferred(
    monkeypatch,
) -> None:
    spider = _RedisSpider()
    first_manager = SimpleNamespace(close=Mock(name="first-close"))
    spider._connection_manager = first_manager
    completed: Deferred[None] = Deferred()
    completed.callback(None)
    spider._queue = SimpleNamespace(close=Mock(return_value=completed))
    spider._queue_name = "queue"

    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(
        spider_module,
        "bounded_deferred",
        lambda source, **_kwargs: source,
    )

    first = spider.close_backend()
    assert isinstance(first, Deferred)
    assert first.called
    assert first_manager.close.call_count == 1
    assert spider._close_in_progress is False
    assert spider._close_deferred is None

    entered = threading.Event()
    release = threading.Event()

    def blocking_close() -> None:
        entered.set()
        assert release.wait(5)

    second_manager = SimpleNamespace(close=Mock(name="second-close"))
    spider._connection_manager = second_manager
    spider._queue = SimpleNamespace(close=blocking_close)
    results: list[object] = []
    errors: list[BaseException] = []

    def run_close() -> None:
        try:
            results.append(spider.close_backend())
        except BaseException as exc:  # noqa: BLE001 - assert on captured failure
            errors.append(exc)

    worker = threading.Thread(target=run_close)
    try:
        worker.start()
        assert entered.wait(5)
        assert spider._close_in_progress is True
        with pytest.raises(RuntimeError, match="close is already in progress"):
            spider.close_backend()
        assert spider._close_deferred is None
    finally:
        release.set()
        worker.join(5)

    assert not worker.is_alive()
    assert errors == []
    assert results == [None]
    assert second_manager.close.call_count == 1
    assert spider._close_in_progress is False
    assert spider._close_deferred is None
