"""Round-7 scheduler refinement regressions."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest
from scrapy.settings import Settings
from twisted.internet.defer import Deferred

import scrapy_extension.schedule.scheduler as scheduler_module
from scrapy_extension.exceptions import ConfigurationError
from scrapy_extension.schedule.scheduler import BackendScheduler


class _Workers:
    """Deterministic ``_submit_thread`` replacement with one-shot failures."""

    def __init__(self) -> None:
        self.calls: list[tuple[Any, tuple[Any, ...], dict[str, Any]]] = []
        self.deferreds: list[Deferred[Any]] = []
        self.fail_next = False

    def submit(self, function: Any, *args: Any, **kwargs: Any) -> Deferred[Any]:
        self.calls.append((function, args, kwargs))
        worker: Deferred[Any] = Deferred()
        if self.fail_next:
            self.fail_next = False
            worker._reactor_submission_failure = "thread"  # type: ignore[attr-defined]
            worker.errback(RuntimeError("thread pool closed"))
        self.deferreds.append(worker)
        return worker

    def complete(self, index: int, result: Any = None) -> Any:
        function, args, kwargs = self.calls[index]
        produced = function(*args, **kwargs)
        self.deferreds[index].callback(result if produced is None else produced)
        return produced


def _spider(name: str, bot_name: str) -> Any:
    crawler = SimpleNamespace(
        settings=Settings({"BOT_NAME": bot_name}),
        signals=MagicMock(),
    )
    return SimpleNamespace(name=name, crawler=crawler)


@pytest.mark.parametrize("owns_snapshot", [False, True])
def test_factory_rollback_releases_only_owned_snapshot_lease(
    owns_snapshot: bool,
) -> None:
    """A caller-owned snapshot lease survives a failed scheduler factory."""
    queue_manager = MagicMock(name="queue-manager")
    snapshot_manager = MagicMock(name="snapshot-manager")
    snapshot_lease = MagicMock(name="snapshot-lease")
    snapshot_lease.manager = snapshot_manager

    with pytest.raises(ConfigurationError):
        BackendScheduler.from_settings(
            Settings(
                {
                    "SCRAPY_BACKEND_TYPE": "redis",
                    "SCRAPY_QUEUE_STRATEGY": "not-a-strategy",
                }
            ),
            connection_manager=queue_manager,
            owns_connection_manager=False,
            snapshot_connection_manager=snapshot_manager,
            snapshot_connection_manager_lease=snapshot_lease,
            owns_snapshot_connection_manager=owns_snapshot,
        )

    if owns_snapshot:
        snapshot_lease.release.assert_called_once_with()
    else:
        snapshot_lease.release.assert_not_called()
    snapshot_manager.close.assert_not_called()
    queue_manager.close.assert_not_called()


def test_failed_open_after_warmup_does_not_persist_derived_project_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A construction submission failure must leave the next open's identity fresh."""
    workers = _Workers()
    monkeypatch.setattr(scheduler_module, "reactor_is_running", lambda: True)
    monkeypatch.setattr(scheduler_module, "_submit_thread", workers.submit)
    monkeypatch.setattr(
        scheduler_module,
        "bounded_deferred",
        lambda source, **_kwargs: source,
    )
    manager = MagicMock(name="queue-manager")
    queue = MagicMock(name="queue")
    constructed: list[dict[str, Any]] = []

    def build_queue(**kwargs: Any) -> Any:
        constructed.append(kwargs)
        return queue

    monkeypatch.setattr(scheduler_module, "BackendQueue", build_queue)
    scheduler = BackendScheduler(
        manager,
        queue_key="q:{project}:{spider}",
        owns_connection_manager=False,
    )

    first = scheduler.open(_spider("one", "alpha"))
    assert isinstance(first, Deferred)
    first.addErrback(lambda failure: None)
    # Queue construction submission fails after _finish_open derived "alpha".
    workers.fail_next = True
    workers.complete(0)

    assert scheduler._lifecycle_state == "new"
    assert scheduler._project_name == "default"
    assert constructed == []

    second = scheduler.open(_spider("two", "beta"))
    assert isinstance(second, Deferred)
    workers.complete(2)
    assert len(workers.calls) == 4
    workers.complete(3)

    assert scheduler._lifecycle_state == "open"
    assert scheduler._queue is queue
    assert scheduler._project_name == "beta"
    assert scheduler.queue_key == "q:beta:two"
    assert constructed[-1]["project_name"] == "beta"
    assert constructed[-1]["queue_name"] == "q:beta:two"
