"""Round-3 regressions for pipeline admission ordering, close fences, and telemetry."""

from __future__ import annotations

import threading
from types import SimpleNamespace
from typing import Any

import pytest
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
from scrapy_extension.storage.strategies.batched import BatchedStorageStrategy


class _BlockingTailDeferred(Deferred[Any]):
    """Hold the first tail attachment so a concurrent close can be offered."""

    def __init__(self) -> None:
        super().__init__()
        self.first_entered = threading.Event()
        self.allow_first = threading.Event()
        self.second_entered = threading.Event()
        self.calls = 0

    def addBoth(self, callback: Any, *args: Any, **kwargs: Any) -> Any:
        self.calls += 1
        if self.calls == 1:
            self.first_entered.set()
            assert self.allow_first.wait(5)
        elif self.calls == 2:
            self.second_entered.set()
        return super().addBoth(callback, *args, **kwargs)


def test_async_close_cannot_bind_ahead_of_an_admitted_item(monkeypatch, mocker):
    """Close admission serializes its tail binding behind an admitted item's."""
    calls: list[
        tuple[Deferred[Any], Deferred[Any], Any, tuple[Any, ...], dict[str, Any]]
    ] = []

    def ordered(function: Any, *args: Any, **kwargs: Any) -> Any:
        operation: Deferred[Any] = Deferred()
        bounded: Deferred[Any] = Deferred()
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
    spider = SimpleNamespace(name="ordered-admission", crawler=None)
    pipeline._opened = True
    pipeline._opened_spider = spider
    tail = _BlockingTailDeferred()
    tail.callback(None)
    pipeline._async_tail = tail

    item = {"value": "admitted"}
    item_results: list[Any] = []
    close_results: list[Any] = []

    item_thread = threading.Thread(
        target=lambda: item_results.append(pipeline.process_item(item, spider))
    )
    item_thread.start()
    assert tail.first_entered.wait(5)

    close_thread = threading.Thread(
        target=lambda: close_results.append(pipeline.close_spider(spider))
    )
    close_thread.start()
    # The ordering lock must keep close from reaching the tail until the
    # already-admitted item binds its worker first.
    assert not tail.second_entered.wait(0.2)

    tail.allow_first.set()
    item_thread.join(5)
    close_thread.join(5)
    assert not item_thread.is_alive()
    assert not close_thread.is_alive()
    assert len(item_results) == 1
    assert len(close_results) == 1
    assert len(calls) == 1
    assert calls[0][3] == (item, spider)

    item_operation, item_bounded, item_worker, item_args, _ = calls[0]
    assert item_worker(*item_args) is item
    item_operation.callback(item)
    item_bounded.callback(item)
    assert item_results[0].called

    assert len(calls) == 2
    close_operation, close_bounded, close_worker, close_args, _ = calls[1]
    assert close_args == ()
    close_worker()
    close_operation.callback(None)
    close_bounded.callback(None)

    assert close_results[0].called
    assert pipeline._closed is True
    backend.store.assert_called_once()
    manager.close.assert_called_once_with()


class _RedisSpider(BackendSpiderMixin, Spider):
    name = "cross-thread-close"
    backend_type = BackendType.REDIS


def test_construction_close_resumes_when_gate_runs_on_another_thread(
    mocker, monkeypatch
):
    """A reactor-thread gate continuation must claim the reserved teardown."""
    spider = _RedisSpider()
    manager = mocker.MagicMock(spec=ConnectionManager)
    spider._connection_manager = manager
    construction = _ComponentConstruction(
        "queue",
        spider._component_generation,
        threading.get_ident() + 1,
    )
    spider._component_constructions["queue"] = construction
    workers: list[tuple[Deferred[Any], Any]] = []

    def defer_wait(function: Any, *_args: Any, **_kwargs: Any) -> Deferred[Any]:
        worker: Deferred[Any] = Deferred()
        workers.append((worker, function))
        return worker

    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(spider_module, "deferToThread", defer_wait)
    monkeypatch.setattr(spider_module, "bounded_deferred", lambda source, **_: source)

    results: list[Any] = []
    errors: list[BaseException] = []

    def reserve_from_caller_thread() -> None:
        try:
            results.append(spider.close_backend())
        except BaseException as exc:  # noqa: BLE001 - assert on captured failure
            errors.append(exc)

    caller = threading.Thread(target=reserve_from_caller_thread)
    caller.start()
    caller.join(5)
    assert not caller.is_alive()
    assert not errors
    assert len(results) == 1
    closing = results[0]
    assert isinstance(closing, Deferred)
    assert not closing.called
    assert construction.invalidated

    # Complete the deeply-owned wait worker on the current (reactor) thread,
    # which is not the thread that originally reserved the close fence.
    spider._component_constructions.pop("queue")
    construction.done.set()
    worker, function = workers[0]
    function()
    worker.callback(None)

    assert closing.called
    manager.close.assert_called_once_with()


def test_monitor_control_failure_emits_requeued_buffer_depth(mocker):
    """A post-write monitor control exception still publishes the retry depth."""
    backend = mocker.Mock()
    monitor = mocker.Mock()

    def stop_after_second(key: str) -> None:
        if key == "k2":
            raise SystemExit("monitor control failure")

    monitor.on_store.side_effect = stop_after_second
    strategy = BatchedStorageStrategy(threshold=3, monitor=monitor)
    strategy.store(backend, "k1", b"v1")
    strategy.store(backend, "k2", b"v2")

    with pytest.raises(SystemExit, match="monitor control failure"):
        strategy.store(backend, "k3", b"v3")

    assert strategy.pending == 1
    assert monitor.on_buffer_depth.call_args_list[-1].args == (1,)


def test_final_monitor_control_failure_emits_remaining_buffer_depth(mocker):
    """A control failure after the last durable item still publishes final depth."""
    backend = mocker.Mock()
    monitor = mocker.Mock()

    def stop_after_final(key: str) -> None:
        if key == "k2":
            raise SystemExit("final monitor control failure")

    monitor.on_store.side_effect = stop_after_final
    strategy = BatchedStorageStrategy(threshold=2, monitor=monitor)
    strategy.store(backend, "k1", b"v1")

    with pytest.raises(SystemExit, match="final monitor control failure"):
        strategy.store(backend, "k2", b"v2")

    assert strategy.pending == 0
    assert monitor.on_buffer_depth.call_args_list[-1].args == (0,)


def test_async_adapter_rejection_settles_public_result(monkeypatch, mocker):
    """A synchronous thread-adapter failure must errback the returned Deferred."""
    monkeypatch.setattr(pipeline_module, "reactor_is_running", lambda: True)

    def reject(*_args: Any, **_kwargs: Any) -> Any:
        raise RuntimeError("thread adapter unavailable")

    monkeypatch.setattr(pipeline_module, "defer_to_thread_ordered", reject)
    manager = mocker.MagicMock()
    pipeline = BackendPipeline(manager)
    pipeline._storage_supported = True
    spider = SimpleNamespace(name="adapter-rejection", crawler=None)
    pipeline._opened = True
    pipeline._opened_spider = spider

    result = pipeline.process_item({"value": "x"}, spider)

    assert isinstance(result, Deferred)
    assert result.called
    failure = result.result
    result.addErrback(lambda _failure: None)
    assert failure.check(RuntimeError)
    assert "thread adapter unavailable" in str(failure.value)
    # Consume the tail failure produced by the rejected start callback.
    pipeline._async_tail.addErrback(lambda _failure: None)
    # Admission and close state stay consistent after the rejection.
    assert pipeline._pending_item_admissions == set()
    assert pipeline._closing is False
