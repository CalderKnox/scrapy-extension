"""Refinement regressions for scheduler ownership and replacement settlement."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from scrapy.http import Request

import scrapy_extension.schedule.scheduler as scheduler_module
from scrapy_extension.dupefilter.dupefilter import BackendDupeFilter
from scrapy_extension.dupefilter.filters.memory_filter import MemoryMembershipFilter
from scrapy_extension.queue.queue import BACKEND_ACK_TOKEN_META_KEY
from scrapy_extension.schedule.scheduler import BackendScheduler


class _OpenFailCloseOnceFilter(MemoryMembershipFilter):
    """Fail open cleanup once so the scheduler's retry path is observable."""

    def __init__(self) -> None:
        super().__init__(maxsize=None)
        self.close_calls = 0

    def open(self) -> None:
        raise RuntimeError("filter open failed")

    def close(self) -> None:
        self.close_calls += 1
        if self.close_calls == 1:
            raise RuntimeError("filter close failed")
        super().close()


def test_from_crawler_dupefilter_cleanup_retry_accepts_scheduler_release_owner(
    mocker,
) -> None:
    """A crawler-adopted bundled filter authorizes the scheduler's release token.

    ``BackendDupeFilter.open`` reserves cleanup under its direct release owner.
    If that cleanup fails, the scheduler's retry must be recognized as an
    authorized alias instead of failing with "owned by another caller".
    """
    manager = MagicMock(name="ConnectionManager")
    scheduler = BackendScheduler(manager)
    membership = _OpenFailCloseOnceFilter()
    dupefilter = BackendDupeFilter(None, membership_filter=membership)
    dupefilter_cls = MagicMock(name="DupeFilterClass")
    dupefilter_cls.from_crawler.return_value = dupefilter

    mocker.patch.object(BackendScheduler, "from_settings", return_value=scheduler)
    mocker.patch.object(
        scheduler_module,
        "load_object",
        return_value=dupefilter_cls,
    )
    settings = MagicMock(name="Settings")
    settings.get.return_value = "tests.DupeFilter"
    crawler = SimpleNamespace(settings=settings, stats=None)

    adopted = BackendScheduler.from_crawler(crawler)
    assert adopted is scheduler
    spider = SimpleNamespace(name="release-owner", crawler=None)

    with pytest.raises(RuntimeError, match="filter open failed"):
        scheduler.open(spider)

    assert membership.close_calls == 2
    assert dupefilter._lifecycle_state == "closed"
    assert scheduler._dupefilter_released is True
    assert scheduler._lifecycle_state == "closed"
    manager.close.assert_called_once_with()


def test_terminal_replacement_group_strips_stale_source_token_from_copy() -> None:
    """A copy emitted after source settlement must not carry the settled token."""
    scheduler = BackendScheduler(MagicMock(name="ConnectionManager"))
    queue = MagicMock(name="BackendQueue")
    scheduler._queue = queue
    source = Request(
        "https://example.com/source",
        meta={BACKEND_ACK_TOKEN_META_KEY: "source-token"},
    )
    # Copies created before the transfer still hold the source delivery token.
    stale_copy = source.replace()
    conflicting = Request(
        "https://example.com/conflict",
        meta={BACKEND_ACK_TOKEN_META_KEY: "other-token"},
    )
    wrapper = scheduler_module._BackendDownloadFailureErrback(scheduler, None)

    output = list(wrapper._transfer_iterable(source, iter([conflicting, stale_copy])))

    assert output == [conflicting, stale_copy]
    queue.nack.assert_called_once_with(token="source-token")
    queue.ack.assert_not_called()
    assert BACKEND_ACK_TOKEN_META_KEY not in source.meta
    assert BACKEND_ACK_TOKEN_META_KEY not in stale_copy.meta
    assert conflicting.meta[BACKEND_ACK_TOKEN_META_KEY] == "other-token"


class _PrimarySignal(BaseException):
    """Process-control exception raised by the queue push."""


class _MarkerConsumeFailingQueue:
    def __init__(self) -> None:
        self.consume_calls = 0

    def push(self, request: Request, *, priority: float = 0.0) -> None:
        del request, priority
        raise _PrimarySignal("push interrupted")

    def _consume_post_commit_push(self) -> bool:
        self.consume_calls += 1
        raise RuntimeError("marker state unavailable")


def test_post_commit_marker_consume_failure_preserves_primary_exception() -> None:
    """A failing marker hook cannot mask the push signal or skip dedup rollback."""
    dupefilter = MagicMock(
        spec=["request_seen", "consume_reservation", "forget", "log"]
    )
    dupefilter.request_seen.return_value = False
    dupefilter.consume_reservation.return_value = True
    scheduler = BackendScheduler(
        connection_manager=MagicMock(name="ConnectionManager"),
        dupefilter=dupefilter,
    )
    queue = _MarkerConsumeFailingQueue()
    scheduler._queue = queue  # type: ignore[assignment]
    request = Request("https://example.com/post-commit-marker")

    with pytest.raises(_PrimarySignal, match="push interrupted") as raised:
        scheduler.enqueue_request(request)

    assert raised.value.args == ("push interrupted",)
    assert queue.consume_calls == 1
    dupefilter.forget.assert_called_once_with(request)
