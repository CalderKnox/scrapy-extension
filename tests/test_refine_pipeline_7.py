"""Round-7 regressions for construction reservation fencing and close waiters."""

from __future__ import annotations

import threading
from types import SimpleNamespace
from typing import Any

import pytest
from scrapy import Spider
from twisted.internet.defer import Deferred

import scrapy_extension.spider.spider_mixin as spider_module
from scrapy_extension.backends.base import BackendType
from scrapy_extension.backends.connectors import ConnectionManager
from scrapy_extension.dupefilter.dupefilter import BackendDupeFilter
from scrapy_extension.schedule.scheduler import BackendScheduler
from scrapy_extension.spider.spider_mixin import BackendSpiderMixin


class _RedisSpider(BackendSpiderMixin, Spider):
    name = "refine-seven"
    backend_type = BackendType.REDIS


def _spider_with_manager(mocker: Any) -> tuple[_RedisSpider, Any]:
    spider = _RedisSpider()
    manager = mocker.MagicMock(spec=ConnectionManager)
    spider._connection_manager = manager
    return spider, manager


def test_invalidated_queue_construction_holds_reservation_until_cleanup_settles(
    mocker: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: False)
    spider, manager = _spider_with_manager(mocker)
    cleanup_done: Deferred[None] = Deferred()

    def invalidate(_monitor: Any) -> None:
        # A same-thread recursive close invalidates the active construction but
        # cannot wait for it; the construction unwind owns candidate cleanup.
        assert spider.close_backend() is None

    queue_manager = mocker.MagicMock(name="queue-manager")
    queue_manager.set_monitor.side_effect = invalidate
    factory_scheduler = SimpleNamespace(
        connection_manager=queue_manager,
        _monitor_backpressure_threshold=1_000,
        _monitor_pop_rate_window_s=60.0,
        _snapshot_connection_manager=None,
        _snapshot_connection_manager_lease=None,
        _connection_manager_lease=None,
        _owns_snapshot_connection_manager=False,
        _owns_connection_manager=False,
        _queue_strategy=mocker.MagicMock(),
        _queue_max_item_bytes=1_048_576,
        _allow_cross_spider=False,
        _legacy_body_format="utf8",
        _queue_depth_sample_every=0,
        _queue_snapshot_owner=None,
        _queue_snapshot_max_bytes=None,
        _queue_snapshot_chunk_bytes=None,
        _reactor_io_timeout=5.0,
        close=mocker.MagicMock(return_value=cleanup_done),
    )
    mocker.patch.object(
        BackendScheduler,
        "from_settings",
        return_value=factory_scheduler,
    )
    candidate = SimpleNamespace(close=mocker.MagicMock())
    create_queue = mocker.patch(
        "scrapy_extension.queue.queue.BackendQueue",
        return_value=candidate,
    )

    with pytest.raises(RuntimeError, match="queue construction completed after close"):
        spider.get_queue("queue")

    assert create_queue.call_args.kwargs["legacy_body_format"] == "utf8"
    construction = spider._component_constructions["queue"]
    assert not construction.done.is_set()
    factory_scheduler.close.assert_called_once_with("mixin-queue-factory-failed")

    cleanup_done.callback(None)

    assert "queue" not in spider._component_constructions
    assert construction.done.is_set()
    manager.close.assert_called_once_with()


def test_invalidated_scheduler_construction_registers_orphan_before_release(
    mocker: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: False)
    spider, manager = _spider_with_manager(mocker)
    cleanup_done: Deferred[None] = Deferred()

    def invalidate(_monitor: Any) -> None:
        assert spider.close_backend() is None

    connection_manager = mocker.MagicMock(name="scheduler-manager")
    connection_manager.set_monitor.side_effect = invalidate
    candidate = SimpleNamespace(
        connection_manager=connection_manager,
        _monitor_backpressure_threshold=1_000,
        _monitor_pop_rate_window_s=60.0,
        _snapshot_connection_manager=None,
        close=mocker.MagicMock(return_value=cleanup_done),
    )
    mocker.patch.object(
        BackendScheduler,
        "from_settings",
        return_value=candidate,
    )
    mocker.patch.object(spider, "_resolve_scheduler_dupefilter", return_value=None)
    mocker.patch.object(spider, "_mixin_queue_key", return_value="queue")

    with pytest.raises(
        RuntimeError, match="scheduler construction completed after close"
    ):
        spider.get_scheduler()

    construction = spider._component_constructions["scheduler"]
    assert not construction.done.is_set()
    assert spider._orphan_candidates == [("scheduler", candidate)]
    candidate.close.assert_called_once_with("mixin-scheduler-factory-failed")

    cleanup_done.callback(None)

    assert "scheduler" not in spider._component_constructions
    assert construction.done.is_set()
    assert spider._orphan_candidates == []
    manager.close.assert_called_once_with()


def test_invalidated_dupefilter_construction_holds_reservation_until_dispose_settles(
    mocker: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: False)
    monkeypatch.delenv("SCRAPY_SET_BACKEND_TYPE", raising=False)
    monkeypatch.delenv("SCRAPY_BACKEND_TYPE", raising=False)
    spider, manager = _spider_with_manager(mocker)
    cleanup_done: Deferred[None] = Deferred()
    candidate = SimpleNamespace(
        connection_manager=None,
        close=mocker.MagicMock(return_value=cleanup_done),
    )

    def construct(*_args: Any, **_kwargs: Any) -> Any:
        assert spider.close_backend() is None
        return candidate

    mocker.patch.object(
        BackendDupeFilter,
        "from_settings",
        side_effect=construct,
    )

    with pytest.raises(
        RuntimeError, match="dupefilter construction completed after close"
    ):
        spider.get_dupefilter()

    construction = spider._component_constructions["dupefilter"]
    assert not construction.done.is_set()
    assert spider._orphan_candidates == [("dupefilter", candidate)]
    assert id(candidate) in spider._orphan_candidate_operations
    candidate.close.assert_called_once_with("mixin-dupefilter-factory-failed")

    cleanup_done.callback(None)

    assert "dupefilter" not in spider._component_constructions
    assert construction.done.is_set()
    assert spider._orphan_candidates == []
    assert id(candidate) not in spider._orphan_candidate_operations
    manager.close.assert_called_once_with()


class _EffectThenRaiseOnceDeferred(Deferred[Any]):
    """Register an observer, raise once, then accept the retry attachment."""

    def __init__(self) -> None:
        super().__init__()
        self.attach_count = 0

    def addBoth(self, callback: Any, *args: Any, **kwargs: Any) -> Any:
        self.attach_count += 1
        result = super().addBoth(callback, *args, **kwargs)
        if self.attach_count == 1:
            raise RuntimeError("effect then raise")
        return result


def test_construction_close_wait_settles_each_observer_once(
    mocker: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(spider_module, "bounded_deferred", lambda source, **_: source)
    monkeypatch.setattr(spider_module, "reactor_is_running", lambda: False)
    spider, manager = _spider_with_manager(mocker)
    wait_worker = _EffectThenRaiseOnceDeferred()
    operation = _EffectThenRaiseOnceDeferred()
    monkeypatch.setattr(
        spider_module,
        "deferToThread",
        lambda *_args, **_kwargs: wait_worker,
    )

    public = spider._close_after_construction_wait(
        (),
        (operation,),
        threading.get_ident(),
    )
    assert wait_worker.attach_count == 2
    assert operation.attach_count == 2

    wait_worker.callback(None)
    # The duplicate wait observer must not satisfy the fence while the async
    # operation is still outstanding.
    assert not public.called
    assert manager.close.call_count == 0

    operation.callback(None)
    assert public.called
    assert manager.close.call_count == 1
    assert spider._close_in_progress is False
