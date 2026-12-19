"""Round-5 regression tests for queue and snapshot refinement fixes.

Covers:
- Snapshot cleanup confirms deletion by readback even when ``delete`` reports a
  truthy result, and an unconfirmed legacy/tombstone delete keeps close
  retryable instead of silently dropping the fence.
- Queue stats and default monitor resolution stay best-effort when custom
  spider/crawler/stats properties raise, and falsey spiders still report stats.
- Oversized manifest-shaped values with a truncated ``"schema`` key are fenced
  rather than falling through as legacy raw state.
- A pending legacy snapshot retirement cannot silently succeed when storage
  becomes unavailable by close time.
"""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock, call

import pytest
from scrapy.http import Request

from scrapy_extension.exceptions import QueueError, SerializationError
from scrapy_extension.monitor import NullMonitor
from scrapy_extension.queue.queue import BackendQueue
from scrapy_extension.queue.snapshot import SnapshotRepository, SnapshotRepositoryError

_SNAPSHOT_KEY = "queue:snapshot:v3:0::1:q"
_LEGACY_SNAPSHOT_KEY = "queue:snapshot:q"
_TOMBSTONE_KEY = "queue:snapshot-tombstone:v3:0::1:q"


def _queue_manager(
    storage: MagicMock | None = None,
    *,
    queue_backend: MagicMock | None = None,
) -> MagicMock:
    manager = MagicMock(name="queue-manager")
    if storage is None:
        manager.get_storage_backend.side_effect = NotImplementedError("queue only")
    else:
        manager.get_storage_backend.return_value = storage
    manager.get_queue_backend.return_value = queue_backend or MagicMock(
        name="queue-backend"
    )
    return manager


# ---------------------------------------------------------------------------
# Snapshot delete confirmation
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("delete_result", "observed", "expected"),
    [
        (True, b"still-present", False),
        (True, None, True),
        (False, None, True),
        (False, b"still-present", False),
        (None, None, True),
        (None, b"still-present", False),
    ],
)
def test_confirm_snapshot_delete_requires_absent_readback(
    delete_result: bool | None,
    observed: bytes | None,
    expected: bool,
) -> None:
    storage = MagicMock(name="storage")
    storage.delete.return_value = delete_result
    storage.retrieve.return_value = observed
    repository = SnapshotRepository(storage)

    assert (
        BackendQueue._confirm_snapshot_delete(storage, repository, "snapshot-key")
        is expected
    )
    storage.delete.assert_called_once_with("snapshot-key")
    storage.retrieve.assert_called_once_with("snapshot-key")


def test_confirm_snapshot_delete_rejects_unreadable_readback() -> None:
    storage = MagicMock(name="storage")
    storage.delete.return_value = True
    storage.retrieve.side_effect = RuntimeError("readback unavailable")
    repository = SnapshotRepository(storage)

    assert (
        BackendQueue._confirm_snapshot_delete(storage, repository, "snapshot-key")
        is False
    )


def test_unread_legacy_stale_truthy_delete_keeps_retirement_pending() -> None:
    state = {_LEGACY_SNAPSHOT_KEY: b"legacy-state"}
    legacy_fail = True

    def retrieve(key: str) -> bytes | None:
        nonlocal legacy_fail
        if key == _LEGACY_SNAPSHOT_KEY and legacy_fail:
            legacy_fail = False
            raise RuntimeError("legacy read unavailable")
        return state.get(key)

    def stale_delete(key: str) -> bool:
        del key
        return True

    storage = MagicMock(name="storage")
    storage.retrieve.side_effect = retrieve
    storage.store.side_effect = lambda key, value: state.__setitem__(key, value)
    storage.delete.side_effect = stale_delete
    strategy = MagicMock(name="strategy")
    strategy.snapshot.return_value = None
    queue = BackendQueue(
        _queue_manager(storage),
        "q",
        queue_strategy=strategy,
        monitor=MagicMock(),
    )
    assert queue._defer_legacy_retirement is True
    state[_TOMBSTONE_KEY] = b"1"

    with pytest.raises(QueueError, match="cannot be preserved"):
        queue.close()

    assert queue._defer_legacy_retirement is True
    assert queue._close_complete is False
    assert queue._checkpoint_complete is False
    strategy.close.assert_not_called()
    assert state[_TOMBSTONE_KEY] == b"1"
    assert state[_LEGACY_SNAPSHOT_KEY] == b"legacy-state"
    assert storage.delete.call_args_list == [call(_TOMBSTONE_KEY)]


# ---------------------------------------------------------------------------
# Best-effort stats / monitor resolution
# ---------------------------------------------------------------------------


class _BrokenCrawlerPropertySpider:
    name = "broken-crawler"

    @property
    def crawler(self) -> object:
        raise RuntimeError("crawler property exploded")


class _BrokenStatsPropertyCrawler:
    @property
    def stats(self) -> object:
        raise RuntimeError("stats property exploded")


class _FalseySpider:
    name = "falsey"

    def __init__(self, stats: MagicMock) -> None:
        self.crawler = SimpleNamespace(stats=stats)

    def __bool__(self) -> bool:
        return False


@pytest.mark.parametrize(
    "spider_factory",
    [
        lambda _stats: _BrokenCrawlerPropertySpider(),
        lambda _stats: SimpleNamespace(
            name="broken-stats", crawler=_BrokenStatsPropertyCrawler()
        ),
    ],
    ids=["broken-crawler-property", "broken-stats-property"],
)
def test_push_stats_resolution_failures_do_not_mask_serialization_error(
    spider_factory,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import scrapy_extension.queue.queue as queue_module

    debug_log = MagicMock(side_effect=KeyboardInterrupt("diagnostic interrupted"))
    monkeypatch.setattr(queue_module.logger, "debug", debug_log)
    backend = MagicMock(name="queue-backend")
    queue = BackendQueue(
        _queue_manager(queue_backend=backend),
        "q",
        spider=spider_factory(MagicMock()),
        project_name="project",
        monitor=MagicMock(),
        max_item_bytes=1,
    )
    request = Request("https://example.com")

    with pytest.raises(SerializationError, match="Failed to serialize request"):
        queue.push(request)

    backend.push.assert_not_called()
    debug_log.assert_called_once()


def test_falsey_spider_still_reports_stats() -> None:
    stats = MagicMock(name="stats")
    backend = MagicMock(name="queue-backend")
    queue = BackendQueue(
        _queue_manager(queue_backend=backend),
        "q",
        spider=_FalseySpider(stats),
        project_name="project",
        monitor=MagicMock(),
        max_item_bytes=1,
    )

    with pytest.raises(SerializationError, match="Failed to serialize request"):
        queue.push(Request("https://example.com"))

    stats.inc_value.assert_called_once_with("scheduler/queue/oversize_dropped")


@pytest.mark.parametrize(
    "spider",
    [
        _BrokenCrawlerPropertySpider(),
        SimpleNamespace(name="broken-stats", crawler=_BrokenStatsPropertyCrawler()),
    ],
    ids=["broken-crawler-property", "broken-stats-property"],
)
def test_resolve_monitor_isolates_crawler_property_failures(spider: object) -> None:
    queue = BackendQueue(
        _queue_manager(),
        "q",
        spider=spider,  # type: ignore[arg-type]
        project_name="project",
    )

    assert isinstance(queue._monitor, NullMonitor)


# ---------------------------------------------------------------------------
# Oversized partial schema marker
# ---------------------------------------------------------------------------


def test_oversized_truncated_schema_key_is_fenced() -> None:
    raw = b'{"padding":"' + b"x" * (1024 * 1024 + 64) + b'","schema'
    assert len(raw) > 1024 * 1024
    assert SnapshotRepository._has_current_manifest_marker(raw) is True
    storage = MagicMock(name="snapshot-storage")
    storage.retrieve.return_value = raw
    repository = SnapshotRepository(storage)

    with pytest.raises(SnapshotRepositoryError, match="manifest schema"):
        repository.read(_SNAPSHOT_KEY)


# ---------------------------------------------------------------------------
# Legacy retirement storage loss
# ---------------------------------------------------------------------------


def test_pending_legacy_retirement_fails_when_storage_becomes_unavailable() -> None:
    state = {_LEGACY_SNAPSHOT_KEY: b"legacy-state"}
    storage = MagicMock(name="storage")
    storage.retrieve.side_effect = lambda key: state.get(key)
    storage.store.side_effect = lambda key, value: state.__setitem__(key, value)
    storage.delete.side_effect = lambda key: state.pop(key, None)
    manager = _queue_manager(storage)
    strategy = MagicMock(name="strategy")
    strategy.snapshot.return_value = None
    queue = BackendQueue(
        manager,
        "q",
        queue_strategy=strategy,
        monitor=MagicMock(),
    )
    assert queue._legacy_snapshot_retirement_pending is True

    manager.get_storage_backend.side_effect = NotImplementedError("storage lost")

    with pytest.raises(QueueError, match="storage is unavailable"):
        queue.close()

    assert queue._close_complete is False
    assert queue._checkpoint_complete is False
    strategy.close.assert_not_called()
    assert state[_LEGACY_SNAPSHOT_KEY] == b"legacy-state"
    assert _SNAPSHOT_KEY not in state
