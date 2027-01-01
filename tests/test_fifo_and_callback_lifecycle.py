"""Deadlines and settlement ownership across delayed reactor callbacks."""

from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock

import pytest
from scrapy import Request, Spider
from scrapy.http import Response
from twisted.internet.defer import Deferred
from twisted.internet.task import Clock

import scrapy_extension.pipeline.pipeline as pipeline_module
import scrapy_extension.schedule.scheduler as scheduler_module
import scrapy_extension.utils.reactor as reactor_module
from scrapy_extension.exceptions import BackendOperationTimeout
from scrapy_extension.pipeline.pipeline import BackendPipeline
from scrapy_extension.queue.queue import BACKEND_ACK_TOKEN_META_KEY
from scrapy_extension.queue.strategies.base import _BoundQueueAckToken
from scrapy_extension.schedule.scheduler import BackendScheduler


class _Workers:
    def __init__(self) -> None:
        self.pending: list[Any] = []
        self.clock = Clock()

    def submit(self, function: Any, *args: Any, **kwargs: Any) -> Deferred[Any]:
        worker: Deferred[Any] = Deferred()
        self.pending.append((worker, function, args, kwargs))
        return worker

    def finish(self) -> None:
        worker, function, args, kwargs = self.pending.pop(0)
        assert not worker.called
        worker.callback(function(*args, **kwargs))


@pytest.fixture
def workers(monkeypatch: pytest.MonkeyPatch) -> _Workers:
    workers = _Workers()
    monkeypatch.setattr(reactor_module, "_reactor", lambda: workers.clock)
    monkeypatch.setattr(reactor_module, "deferToThread", workers.submit)
    monkeypatch.setattr(pipeline_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(scheduler_module, "reactor_is_running", lambda: True)
    return workers


def test_fifo_wait_counts_toward_item_and_close_deadlines(workers: _Workers) -> None:
    manager = MagicMock()
    strategy = MagicMock()
    pipeline = BackendPipeline(manager, storage_strategy=strategy, reactor_io_timeout=5)
    spider = Spider("fifo")
    errors: list[object] = []
    first = pipeline.process_item({"id": 1}, spider)
    workers.clock.advance(1)
    second = pipeline.process_item({"id": 2}, spider)
    workers.clock.advance(1)
    close = pipeline.close_spider(spider)
    assert isinstance(close, Deferred)
    for result in (first, second, close):
        result.addErrback(lambda failure: errors.append(failure.value))
    workers.clock.advance(3)
    assert first.called
    assert not second.called
    assert not close.called
    workers.clock.advance(1)
    assert second.called
    assert not close.called
    workers.clock.advance(1)
    assert close.called
    assert len(errors) == 3
    assert all(isinstance(error, BackendOperationTimeout) for error in errors)
    assert len(workers.pending) == 1
    assert len(pipeline._pending_item_admissions) == 2
    with pytest.raises(RuntimeError, match="in progress"):
        pipeline.close_spider(spider)
    for count in (1, 2):
        workers.finish()
        assert strategy.store.call_count == count
        assert len(workers.pending) == 1
        strategy.close.assert_not_called()
        manager.close.assert_not_called()
    assert [call.args[2] for call in strategy.store.call_args_list] == [
        pipeline.serializer.serialize({"id": index}) for index in (1, 2)
    ]
    assert not pipeline._pending_item_admissions
    workers.finish()
    strategy.close.assert_called_once_with()
    manager.close.assert_called_once_with()
    assert pipeline._closed
    assert not workers.clock.getDelayedCalls()
    assert len(errors) == 3


@pytest.mark.parametrize("timing", ["pending", "copied_early", "settled", "redirect"])
@pytest.mark.parametrize("seen", [True, False])
def test_callback_copy_has_no_delivery_authority(
    workers: _Workers, timing: str, seen: bool
) -> None:
    dupefilter = MagicMock()
    dupefilter.request_seen.return_value = seen
    scheduler = BackendScheduler(MagicMock(), dupefilter=dupefilter)
    queue = MagicMock()
    scheduler._queue = queue
    token = object()
    source = Request("https://example.org", meta={BACKEND_ACK_TOKEN_META_KEY: token})
    queue.pop.return_value = source
    assert scheduler.next_request() is source
    if timing != "redirect":
        scheduler._on_response_received(
            Response(source.url, request=source), source, Spider("callback")
        )
    if timing == "settled":
        workers.finish()
    child = source.replace(url="https://example.org/child")
    if timing == "copied_early":
        workers.finish()
    accepted = scheduler.enqueue_request(child)
    if timing == "redirect":
        assert accepted
        queue.push.assert_called_once_with(child, priority=0)
        assert child.meta[BACKEND_ACK_TOKEN_META_KEY] is token
        queue.ack.assert_not_called()
        return
    if timing == "pending":
        assert source.meta[BACKEND_ACK_TOKEN_META_KEY] is token
        workers.finish()
    queue.ack.assert_called_once_with(token=token)
    assert BACKEND_ACK_TOKEN_META_KEY not in source.meta
    assert accepted is not seen
    assert queue.push.call_count == int(not seen)
    assert BACKEND_ACK_TOKEN_META_KEY not in child.meta


@pytest.mark.parametrize("finish_first", [True, False])
def test_callback_can_override_errback_without_reclaiming_delivery(
    workers: _Workers, finish_first: bool
) -> None:
    queue = MagicMock()
    queue.ack.side_effect = lambda token: token.ack()
    token = _BoundQueueAckToken(MagicMock(), "source", object())
    source = Request("https://example.org", meta={BACKEND_ACK_TOKEN_META_KEY: token})
    queue.pop.return_value = source
    dupefilter = MagicMock()
    dupefilter.request_seen.return_value = True
    scheduler = BackendScheduler(MagicMock(), dupefilter=dupefilter)
    scheduler._queue = queue
    assert scheduler.next_request() is source
    scheduler._on_response_received(
        Response(source.url, request=source), source, Spider("callback")
    )
    child = source.replace(errback=None)
    if finish_first:
        workers.finish()
    assert scheduler.enqueue_request(child) is False
    if not finish_first:
        workers.finish()
    queue.push.assert_not_called()
    assert token.state == "acked"
    assert BACKEND_ACK_TOKEN_META_KEY not in child.meta
