"""Focused regressions for scheduler and strategy refinement behavior."""

from __future__ import annotations

import logging
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

from twisted.internet.defer import Deferred

import scrapy_extension.schedule.scheduler as scheduler_module
from scrapy_extension.queue.strategies.passthrough import PassthroughQueueStrategy
from scrapy_extension.queue.strategies.round_robin import RoundRobinQueueStrategy
from scrapy_extension.schedule.scheduler import BackendScheduler


class _AckCapabilities:
    requires_ack = True
    supports_concurrent_ack = True


def test_mq_ack_bypass_warning_resolves_inherited_pop_with_ack_override(
    mocker: Any, caplog: Any
) -> None:
    """A subclass inheriting a backend-threading override must not warn."""

    class _InheritedThreadingStrategy(PassthroughQueueStrategy):
        pass

    class _InheritedLocalStrategy(RoundRobinQueueStrategy):
        pass

    mocker.patch(
        "scrapy_extension.backends.connectors._plugin_contract._load_descriptor_object",
        return_value=_AckCapabilities,
    )
    with caplog.at_level(
        logging.WARNING,
        logger="scrapy_extension.schedule.scheduler",
    ):
        BackendScheduler._warn_strategy_mq_ack_bypass(
            _InheritedThreadingStrategy(MagicMock()), "kafka"
        )
    assert not any("pop_with_ack" in record.message for record in caplog.records)

    caplog.clear()
    with caplog.at_level(
        logging.WARNING,
        logger="scrapy_extension.schedule.scheduler",
    ):
        BackendScheduler._warn_strategy_mq_ack_bypass(
            _InheritedLocalStrategy(MagicMock()), "kafka"
        )
    assert any("pop_with_ack" in record.message for record in caplog.records)


class _AsyncGenericDupeFilter:
    """Generic dupefilter with an asynchronous open hook."""

    def __init__(self) -> None:
        self.open_deferreds: list[Deferred[None]] = []
        self.close_reasons: list[str] = []

    def open(self) -> Deferred[None]:
        deferred: Deferred[None] = Deferred()
        self.open_deferreds.append(deferred)
        return deferred

    def close(self, reason: str) -> None:
        self.close_reasons.append(reason)

    def request_seen(self, request: object) -> bool:
        del request
        return False

    def log(self, request: object, spider: object) -> None:
        del request, spider


class _WorkerPool:
    """Deterministic ``_submit_thread`` replacement with one-shot failures."""

    def __init__(self) -> None:
        self.calls: list[tuple[Any, tuple[Any, ...], dict[str, Any]]] = []
        self.workers: list[Deferred[Any]] = []
        self.fail_next = False

    def submit(self, function: Any, *args: Any, **kwargs: Any) -> Deferred[Any]:
        self.calls.append((function, args, kwargs))
        worker: Deferred[Any] = Deferred()
        if self.fail_next:
            self.fail_next = False
            worker._reactor_submission_failure = "thread"  # type: ignore[attr-defined]
            worker.errback(RuntimeError("thread pool closed"))
        self.workers.append(worker)
        return worker

    def complete(self, index: int) -> Any:
        function, args, kwargs = self.calls[index]
        result = function(*args, **kwargs)
        self.workers[index].callback(result)
        return result


class _Spider:
    name = "retry-open"

    def __init__(self) -> None:
        self.crawler = SimpleNamespace(signals=MagicMock())


def test_open_thread_submission_failure_does_not_reopen_dupefilter_on_retry(
    monkeypatch: Any, mocker: Any
) -> None:
    """A warm-up submission retry keeps the already-opened filter open."""
    pool = _WorkerPool()
    manager = MagicMock(name="ConnectionManager")
    queue = MagicMock(name="BackendQueue")
    dupefilter = _AsyncGenericDupeFilter()
    scheduler = BackendScheduler(manager, dupefilter=dupefilter)
    monkeypatch.setattr(scheduler_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(scheduler_module, "_submit_thread", pool.submit)
    monkeypatch.setattr(
        scheduler_module,
        "bounded_deferred",
        lambda source, **_kwargs: source,
    )
    mocker.patch.object(scheduler_module, "BackendQueue", return_value=queue)

    pool.fail_next = True
    spider = _Spider()
    first = scheduler.open(spider)
    assert isinstance(first, Deferred)
    failures: list[BaseException] = []
    first.addErrback(lambda failure: failures.append(failure.value))
    assert len(dupefilter.open_deferreds) == 1
    dupefilter.open_deferreds[0].callback(None)

    assert failures
    assert scheduler._lifecycle_state == "new"
    assert scheduler._dupefilter_open is True
    assert scheduler._dupefilter_released is False

    second = scheduler.open(spider)
    # The filter open already succeeded and must not run a second time.
    assert len(dupefilter.open_deferreds) == 1
    assert isinstance(second, Deferred)
    assert not second.called
    assert scheduler._lifecycle_state == "opening"

    assert pool.calls[-1][0].__name__ == "_warm_connections"
    pool.complete(len(pool.calls) - 1)
    assert scheduler._queue is None
    assert scheduler._lifecycle_state == "opening"
    assert pool.calls[-1][0].__name__ == "construct_queue"
    pool.complete(len(pool.calls) - 1)

    assert scheduler._lifecycle_state == "open"
    assert scheduler._queue is queue
    queue.close.assert_not_called()

    closing = scheduler.close("finished")
    assert isinstance(closing, Deferred)
    pool.complete(len(pool.calls) - 1)
    pool.complete(len(pool.calls) - 1)
    assert scheduler._lifecycle_state == "closed"
    assert dupefilter.close_reasons == ["finished"]
    queue.close.assert_called_once_with()
    manager.close.assert_called_once_with()
