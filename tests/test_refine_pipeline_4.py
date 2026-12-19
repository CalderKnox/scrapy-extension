"""Round-4 pipeline/spider lifecycle regressions."""

from __future__ import annotations

import threading
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from pydispatch.errors import DispatcherKeyError
from scrapy import Spider, signals
from scrapy.settings import Settings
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


def _pipeline_with_spider() -> tuple[BackendPipeline, SimpleNamespace]:
    pipeline = BackendPipeline(MagicMock(name="pipeline-manager"))
    spider = SimpleNamespace(name="round-four-pipeline", crawler=None)
    pipeline._opened = True
    pipeline._opened_spider = spider
    return pipeline, spider


def test_async_duplicate_open_same_spider_is_idempotent(monkeypatch) -> None:
    monkeypatch.setattr(pipeline_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(
        pipeline_module,
        "bounded_deferred",
        lambda source, **_kwargs: source,
    )
    submitted: list[tuple[Deferred[None], object, tuple, dict]] = []

    def fake_thread(function, *args, **kwargs):
        operation: Deferred[None] = Deferred()
        submitted.append((operation, function, args, kwargs))
        return operation

    monkeypatch.setattr(pipeline_module, "deferToThread", fake_thread)
    pipeline = BackendPipeline(MagicMock(name="manager"))
    spider = SimpleNamespace(name="duplicate-open", crawler=None)

    first = pipeline.open_spider(spider)
    assert isinstance(first, Deferred)
    assert len(submitted) == 1
    operation, function, args, kwargs = submitted[0]
    function(*args, **kwargs)
    operation.callback(None)
    assert pipeline._opened is True
    assert pipeline._opening is False
    assert pipeline._opening_generation is None
    assert pipeline._opening_operation is None

    second = pipeline.open_spider(spider)
    assert isinstance(second, Deferred)
    assert second.called
    assert len(submitted) == 1
    assert pipeline._opened is True
    assert pipeline._opening is False
    assert pipeline._opening_generation is None
    assert pipeline._opening_operation is None


def test_async_duplicate_open_different_spider_is_rejected(monkeypatch) -> None:
    monkeypatch.setattr(pipeline_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(
        pipeline_module,
        "bounded_deferred",
        lambda source, **_kwargs: source,
    )
    submitted: list[tuple[Deferred[None], object, tuple, dict]] = []

    def fake_thread(function, *args, **kwargs):
        operation: Deferred[None] = Deferred()
        submitted.append((operation, function, args, kwargs))
        return operation

    monkeypatch.setattr(pipeline_module, "deferToThread", fake_thread)
    pipeline, spider = _pipeline_with_spider()
    pipeline._opened = False
    pipeline._opened_spider = None
    pipeline.open_spider(spider)
    operation, function, args, kwargs = submitted[0]
    function(*args, **kwargs)
    operation.callback(None)

    other = SimpleNamespace(name="other-spider", crawler=None)
    with pytest.raises(RuntimeError, match="already open for a different spider"):
        pipeline.open_spider(other)

    assert len(submitted) == 1
    assert pipeline._opened_spider is spider
    assert pipeline._opening is False


class _RedisSpider(BackendSpiderMixin, Spider):
    name = "round-four-signals"
    backend_type = BackendType.REDIS


class _PartialSignalBus:
    def __init__(self) -> None:
        self.registered: set[object] = set()
        self.connect_counts: dict[object, int] = {}
        self.connect_calls = 0
        self.fail_signal: object | None = None
        self.fail_remaining = 0

    def connect(self, _handler: object, signal: object) -> None:
        self.connect_calls += 1
        self.registered.add(signal)
        self.connect_counts[signal] = self.connect_counts.get(signal, 0) + 1
        if self.connect_calls == 2:
            raise RuntimeError("registration failed")

    def disconnect(self, _handler: object, signal: object) -> None:
        if signal not in self.registered:
            raise DispatcherKeyError("already absent")
        if signal is self.fail_signal and self.fail_remaining:
            self.fail_remaining -= 1
            raise RuntimeError("rollback disconnect failed")
        self.registered.remove(signal)


def test_partial_signal_rollback_retry_reconnects_missing_handler(mocker) -> None:
    bus = _PartialSignalBus()
    bus.fail_signal = signals.spider_closed
    # Fail both the internal rollback attempt and setup_backend's strict retry so
    # the exact lease survives for the next setup_backend() call.
    bus.fail_remaining = 2
    spider = _RedisSpider()
    spider.crawler = MagicMock(signals=bus, settings=Settings(), stats=None)
    manager = mocker.MagicMock(spec=ConnectionManager)
    mocker.patch.object(ConnectionManager, "get_manager", return_value=manager)

    with pytest.raises(RuntimeError, match="registration failed"):
        spider.setup_backend()

    assert spider._connection_manager is manager
    assert len(spider._signal_leases) == 1
    assert signals.spider_opened not in bus.registered
    assert signals.spider_closed in bus.registered

    assert spider.setup_backend() is manager
    assert bus.registered == {signals.spider_opened, signals.spider_closed}
    assert bus.connect_counts == {
        signals.spider_opened: 2,
        signals.spider_closed: 1,
    }

    spider.close_backend()
    assert bus.registered == set()
    assert spider._signal_leases == []
    manager.close.assert_called_once_with()


def test_orphan_cleanup_lease_attachment_failure_continues_to_manager(
    mocker, monkeypatch
) -> None:
    spider = _RedisSpider()
    spider._connection_manager = mocker.MagicMock(spec=ConnectionManager)
    lease = mocker.MagicMock(name="lease")
    manager = mocker.MagicMock(name="manager")

    class _Rejecting:
        called = False

        def addCallbacks(self, _success, _failure):
            raise RuntimeError("attach rejected")

        def addErrback(self, _failure):
            raise RuntimeError("observe rejected")

    spider._orphan_leases = [lease]
    spider._orphan_managers = [manager]
    start_lease = mocker.patch.object(
        spider,
        "_start_release_operation",
        return_value=(_Rejecting(), None, False),
    )
    start_manager = mocker.patch.object(
        spider,
        "_start_manager_operation",
        return_value=(None, None, True),
    )

    error = spider._cleanup_orphan_candidates("retry")

    assert isinstance(error, RuntimeError)
    assert str(error) == "attach rejected"
    assert start_lease.call_args.args == (lease,)
    assert start_manager.call_args.args == (manager,)
    assert spider._orphan_leases == [lease]
    assert spider._orphan_managers == []


def test_orphan_cleanup_immediate_candidate_success_releases_captured_lease(
    mocker, monkeypatch
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: False)
    spider = _RedisSpider()
    spider._connection_manager = mocker.MagicMock(spec=ConnectionManager)
    lease = mocker.MagicMock(name="captured-lease")
    candidate = SimpleNamespace(
        close=mocker.MagicMock(return_value=None),
        _connection_manager_lease=lease,
    )
    spider._orphan_candidates = [("scheduler", candidate)]

    assert spider._cleanup_orphan_candidates("retry") is None
    assert spider._orphan_candidates == []
    assert spider._orphan_leases == []
    lease.release.assert_called_once_with()


def test_construction_wait_unobservable_operation_fails_close_fence(
    mocker, monkeypatch
) -> None:
    class _Rejecting:
        called = False

        def addBoth(self, _callback):
            raise RuntimeError("attach rejected")

    spider = _RedisSpider()
    manager = mocker.MagicMock(spec=ConnectionManager)
    spider._connection_manager = manager
    construction = _ComponentConstruction(
        "queue",
        spider._component_generation,
        threading.get_ident() + 1,
    )
    spider._component_constructions["queue"] = construction
    spider._async_component_operations["manager-connect:1"] = _Rejecting()  # type: ignore[assignment]
    workers: list[tuple[Deferred[object], object]] = []

    def defer_wait(function, *_args, **_kwargs):
        worker: Deferred[object] = Deferred()
        workers.append((worker, function))
        return worker

    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(spider_module, "deferToThread", defer_wait)

    returned = spider.close_backend()
    assert isinstance(returned, Deferred)
    failures: list[BaseException] = []
    returned.addErrback(lambda failure: failures.append(failure.value))

    assert failures
    assert str(failures[0]) == "attach rejected"
    assert spider._close_in_progress is False
    assert spider._close_deferred is None
    assert spider._connection_manager is manager
    manager.close.assert_not_called()
    assert spider._component_constructions["queue"] is construction
    construction.done.set()
    assert len(workers) == 1
