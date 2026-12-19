"""Round-5 regressions for sync lifecycle handoff, signal leases, and cleanup."""

from __future__ import annotations

import threading
import time
from types import SimpleNamespace

import pytest
from scrapy import Spider, signals
from scrapy.settings import Settings
from twisted.internet.defer import Deferred

import scrapy_extension.pipeline.pipeline as pipeline_module
from scrapy_extension.backends.base import BackendType
from scrapy_extension.backends.connectors import ConnectionManager
from scrapy_extension.pipeline.pipeline import BackendPipeline
from scrapy_extension.schedule.scheduler import BackendScheduler
from scrapy_extension.spider.spider_mixin import (
    BackendSpiderMixin,
    _LifecycleSignalLease,
)


class _RedisSpider(BackendSpiderMixin, Spider):
    name = "round-five-signals"
    backend_type = BackendType.REDIS


class _KafkaSpider(BackendSpiderMixin, Spider):
    name = "round-five-kafka"
    backend_type = BackendType.KAFKA


class _RejectingDeferred(Deferred[object]):
    """A provider-style Deferred that rejects observer attachment."""

    def addBoth(self, *_args: object, **_kwargs: object) -> object:
        raise RuntimeError("attach rejected")

    def addErrback(self, *_args: object, **_kwargs: object) -> object:
        raise RuntimeError("observe rejected")


def _wait_until(predicate, timeout: float = 5.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.005)
    return bool(predicate())


def test_sync_open_hands_terminal_close_to_waiting_closer(monkeypatch) -> None:
    monkeypatch.setattr(pipeline_module, "reactor_is_running", lambda: False)
    open_entered = threading.Event()
    release_open = threading.Event()
    close_entered = threading.Event()
    release_close = threading.Event()
    close_calls: list[int] = []

    def open_strategy() -> None:
        open_entered.set()
        assert release_open.wait(5)

    def close_strategy() -> None:
        close_calls.append(threading.get_ident())
        close_entered.set()
        assert release_close.wait(5)

    manager = SimpleNamespace(
        get_storage_backend=lambda: None,
        close=lambda: None,
    )
    strategy = SimpleNamespace(
        open=open_strategy,
        close=close_strategy,
        store=lambda *_args, **_kwargs: None,
        emits_store_events=False,
    )
    pipeline = BackendPipeline(manager, storage_strategy=strategy)
    spider = SimpleNamespace(name="sync-handoff", crawler=None)
    open_errors: list[BaseException] = []
    close_errors: list[BaseException] = []

    def run_open() -> None:
        try:
            pipeline.open_spider(spider)
        except BaseException as exc:  # noqa: BLE001 - assert on captured failure
            open_errors.append(exc)

    def run_close() -> None:
        try:
            pipeline.close_spider(spider)
        except BaseException as exc:  # noqa: BLE001 - assert on captured failure
            close_errors.append(exc)

    open_thread = threading.Thread(target=run_open)
    open_thread.start()
    assert open_entered.wait(5)
    close_thread = threading.Thread(target=run_close)
    close_thread.start()
    assert _wait_until(
        lambda: pipeline._sync_close_waiters > 0 and pipeline._open_close_requested
    )
    release_open.set()
    # The open path hands teardown to the waiting closer; exactly one close
    # transaction must run and neither lifecycle call may fail spuriously.
    assert _wait_until(
        lambda: bool(open_errors or close_errors or close_entered.is_set())
    )
    # The opener must finish its handoff without entering a competing close
    # transaction while the waiting closer is still inside strategy.close().
    assert _wait_until(lambda: not open_thread.is_alive())
    release_close.set()
    open_thread.join(5)
    close_thread.join(5)

    assert not open_thread.is_alive()
    assert not close_thread.is_alive()
    assert open_errors == []
    assert close_errors == []
    assert len(close_calls) == 1
    assert pipeline._closed is True
    assert pipeline._sync_close_handoff_pending is False


def test_sync_open_failure_rolls_back_before_waking_close_waiter(monkeypatch) -> None:
    monkeypatch.setattr(pipeline_module, "reactor_is_running", lambda: False)
    open_entered = threading.Event()
    release_open = threading.Event()
    close_entered = threading.Event()
    release_close = threading.Event()

    def open_strategy() -> None:
        open_entered.set()
        assert release_open.wait(5)
        raise RuntimeError("open failed")

    def close_strategy() -> None:
        close_entered.set()
        assert release_close.wait(5)

    manager = SimpleNamespace(
        get_storage_backend=lambda: None,
        close=lambda: None,
    )
    strategy = SimpleNamespace(
        open=open_strategy,
        close=close_strategy,
        store=lambda *_args, **_kwargs: None,
        emits_store_events=False,
    )
    pipeline = BackendPipeline(manager, storage_strategy=strategy)
    spider = SimpleNamespace(name="sync-open-failure", crawler=None)
    open_errors: list[BaseException] = []
    close_errors: list[BaseException] = []

    def run_open() -> None:
        try:
            pipeline.open_spider(spider)
        except BaseException as exc:  # noqa: BLE001 - assert on captured failure
            open_errors.append(exc)

    def run_close() -> None:
        try:
            pipeline.close_spider(spider)
        except BaseException as exc:  # noqa: BLE001 - assert on captured failure
            close_errors.append(exc)

    open_thread = threading.Thread(target=run_open)
    open_thread.start()
    assert open_entered.wait(5)
    close_thread = threading.Thread(target=run_close)
    close_thread.start()
    assert _wait_until(
        lambda: pipeline._sync_close_waiters > 0 and pipeline._open_close_requested
    )
    release_open.set()
    assert close_entered.wait(5)
    # Rollback owns the opening fence until its close completes, so the waiting
    # closer cannot enter a competing teardown.
    assert pipeline._opening is True
    assert pipeline._sync_close_waiters == 1
    release_close.set()
    open_thread.join(5)
    close_thread.join(5)

    assert not open_thread.is_alive()
    assert not close_thread.is_alive()
    assert len(open_errors) == 1
    assert isinstance(open_errors[0], RuntimeError)
    assert str(open_errors[0]) == "open failed"
    assert close_errors == []
    assert pipeline._closed is True


def test_close_disconnects_legacy_aggregate_without_exact_leases(mocker) -> None:
    spider = _RedisSpider()
    manager = mocker.MagicMock(spec=ConnectionManager)
    spider._connection_manager = manager
    current_signals = mocker.MagicMock(name="current-signals")
    legacy_signals = mocker.MagicMock(name="legacy-signals")
    spider._signal_leases = [
        _LifecycleSignalLease(
            current_signals,
            spider._on_spider_opened,
            signals.spider_opened,
        )
    ]
    spider._connected_signals = legacy_signals
    spider._signals_connected = True

    assert spider.close_backend() is None

    assert legacy_signals.disconnect.call_count == 2
    assert current_signals.disconnect.call_count == 1
    assert spider._signal_leases == []
    assert spider._connected_signals is None
    assert spider._signals_connected is False
    manager.close.assert_called_once_with()


def test_connect_signals_disconnects_stale_aggregate_with_exact_leases(
    mocker,
) -> None:
    spider = _RedisSpider()
    current_signals = mocker.MagicMock(name="current-signals")
    stale_signals = mocker.MagicMock(name="stale-signals")
    spider.crawler = mocker.MagicMock(
        signals=current_signals,
        settings=Settings(),
    )
    spider._signal_leases = [
        _LifecycleSignalLease(
            current_signals,
            spider._on_spider_opened,
            signals.spider_opened,
        )
    ]
    spider._connected_signals = stale_signals
    spider._signals_connected = True

    spider._connect_signals()

    assert stale_signals.disconnect.call_count == 2
    assert current_signals.disconnect.call_count == 0
    assert current_signals.connect.call_count == 1
    assert len(spider._signal_leases) == 2
    assert all(lease.manager is current_signals for lease in spider._signal_leases)
    assert spider._connected_signals is current_signals
    assert spider._signals_connected is True


def test_queue_factory_cleanup_attachment_failure_releases_construction(
    mocker,
) -> None:
    spider = _KafkaSpider()
    manager = mocker.MagicMock(spec=ConnectionManager)
    spider._connection_manager = manager
    queue_manager = mocker.MagicMock(name="queue-manager")
    queue_manager.set_monitor.side_effect = RuntimeError("monitor failed")
    rejecting = _RejectingDeferred()
    factory_scheduler = SimpleNamespace(
        connection_manager=queue_manager,
        _monitor_backpressure_threshold=1_000,
        _monitor_pop_rate_window_s=60.0,
        _snapshot_connection_manager=None,
        _snapshot_connection_manager_lease=None,
        _connection_manager_lease=None,
        close=mocker.MagicMock(return_value=rejecting),
    )
    mocker.patch.object(
        BackendScheduler,
        "from_settings",
        return_value=factory_scheduler,
    )

    with pytest.raises(RuntimeError, match="monitor failed"):
        spider.get_queue("queue")

    assert "queue" not in spider._component_constructions
    assert spider._consumer_queue_name is None
    factory_scheduler.close.assert_called_once_with("mixin-queue-factory-failed")

    assert spider.close_backend() is None
    manager.close.assert_called_once_with()


def test_scheduler_candidate_cleanup_attachment_failure_is_retryable(
    mocker,
) -> None:
    spider = _KafkaSpider()
    manager = mocker.MagicMock(spec=ConnectionManager)
    spider._connection_manager = manager
    connection_manager = mocker.MagicMock(name="candidate-manager")
    connection_manager.set_monitor.side_effect = RuntimeError("monitor failed")
    rejecting = _RejectingDeferred()
    candidate = SimpleNamespace(
        connection_manager=connection_manager,
        _monitor_backpressure_threshold=1_000,
        _monitor_pop_rate_window_s=60.0,
        _snapshot_connection_manager=None,
        close=mocker.MagicMock(return_value=rejecting),
    )
    mocker.patch.object(
        BackendScheduler,
        "from_settings",
        return_value=candidate,
    )
    mocker.patch.object(
        spider,
        "_resolve_scheduler_dupefilter",
        return_value=None,
    )
    mocker.patch.object(
        spider,
        "_mixin_queue_key",
        return_value="queue",
    )

    with pytest.raises(RuntimeError, match="monitor failed"):
        spider.get_scheduler()

    assert "scheduler" not in spider._component_constructions
    assert spider._orphan_candidates == [("scheduler", candidate)]
    candidate.close.assert_called_once_with("mixin-scheduler-factory-failed")

    candidate.close.return_value = None
    assert spider.close_backend() is None
    assert spider._orphan_candidates == []
    assert candidate.close.call_count == 2
    manager.close.assert_called_once_with()
