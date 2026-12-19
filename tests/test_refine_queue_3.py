"""Round-3 regression tests for queue and snapshot refinement fixes.

Covers:
- Replacement-settlement tracking removes itself when callback attachment
  fails and retries interrupted notifications.
- Reader/commit/maintenance lease acquisition and queue operation admission
  roll back correctly when a nested control-flow signal interrupts rollback.
- Truncated manifest schema keys without a value fail closed, and oversized
  legacy payloads are scanned without a bytewise Python loop.
"""

from __future__ import annotations

import threading
from unittest.mock import MagicMock

import pytest
from twisted.internet.defer import Deferred

from scrapy_extension.queue.queue import BackendQueue
from scrapy_extension.queue.snapshot import SnapshotRepository, SnapshotRepositoryError

_SNAPSHOT_KEY = "queue:snapshot:v3:0::1:q"


class _NestedInterruptDict(dict[int, int]):
    """Armable mapping that can interrupt acquisition and rollback steps."""

    def __init__(self) -> None:
        super().__init__()
        self.interrupt_set = False
        self.interrupt_get = False
        self.interrupt_pop = False

    def __setitem__(self, key: int, value: int) -> None:
        super().__setitem__(key, value)
        if self.interrupt_set:
            self.interrupt_set = False
            self.interrupt_get = True
            raise KeyboardInterrupt("acquisition publish interrupted")

    def get(self, key: int, default: int | None = None) -> int | None:
        value = super().get(key, default)
        if self.interrupt_get:
            self.interrupt_get = False
            raise KeyboardInterrupt("rollback lookup interrupted")
        return value

    def pop(self, key: int, default: int | None = None) -> int | None:
        if self.interrupt_pop:
            self.interrupt_pop = False
            raise KeyboardInterrupt("rollback removal interrupted")
        if default is None:
            return super().pop(key)
        return super().pop(key, default)


def _queue_without_storage(*, reactor_io_timeout: float = 5.0) -> BackendQueue:
    manager = MagicMock(name="queue-manager")
    manager.get_storage_backend.side_effect = NotImplementedError("queue only")
    manager.get_queue_backend.return_value = MagicMock(name="queue-backend")
    return BackendQueue(
        manager,
        "q",
        queue_strategy=MagicMock(name="strategy"),
        monitor=MagicMock(),
        reactor_io_timeout=reactor_io_timeout,
    )


# ---------------------------------------------------------------------------
# Replacement settlement fencing
# ---------------------------------------------------------------------------


class _RejectingSettlementOperation:
    def addBoth(self, _callback: object) -> None:
        raise RuntimeError("attach failed")

    def addErrback(self, _callback: object) -> None:
        raise AssertionError("errback must not attach after addBoth failure")


def test_replacement_settlement_attachment_failure_does_not_strand_close() -> None:
    queue = _queue_without_storage(reactor_io_timeout=0.05)
    operation = _RejectingSettlementOperation()

    with pytest.raises(RuntimeError, match="attach failed"):
        queue._track_replacement_settlement(operation)

    assert queue._pending_replacement_settlements == set()
    queue.close(lossy=True)
    assert queue._close_complete is True


def test_replacement_settlement_notify_interruption_retries_and_unregisters() -> None:
    queue = _queue_without_storage()
    operation: Deferred[None] = Deferred()
    queue._track_replacement_settlement(operation)
    notify = MagicMock(side_effect=[KeyboardInterrupt("notify"), None])
    queue._operation_gate.notify_all = notify

    operation.callback(None)

    assert queue._pending_replacement_settlements == set()
    assert notify.call_count == 2


# ---------------------------------------------------------------------------
# Lease acquisition rollback under nested control-flow interruption
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("lease_name", ["reader", "commit"])
def test_counted_lease_acquisition_rollback_survives_nested_interruption(
    lease_name: str,
) -> None:
    repository = SnapshotRepository(MagicMock(), max_bytes=32, chunk_bytes=4)
    mapping = _NestedInterruptDict()
    if lease_name == "reader":
        repository._reader_threads = mapping
        lease_factory = repository._reader_lease
        active_attribute = "_active_readers"
    else:
        repository._commit_threads = mapping
        lease_factory = repository._commit_lease
        active_attribute = "_active_commits"

    with lease_factory():
        mapping.interrupt_set = True
        with pytest.raises(KeyboardInterrupt, match="acquisition publish interrupted"):
            with lease_factory():
                pytest.fail("lease must not publish")

        assert getattr(repository, active_attribute) == 1
        assert mapping == {threading.get_ident(): 1}

    assert getattr(repository, active_attribute) == 0
    assert mapping == {}
    with repository._maintenance_lease():
        pass


def test_begin_operation_rollback_survives_nested_interruption() -> None:
    queue = _queue_without_storage()
    mapping = _NestedInterruptDict()
    queue._active_operation_threads = mapping
    mapping.interrupt_set = True
    mapping.interrupt_pop = True

    with pytest.raises(KeyboardInterrupt, match="acquisition publish interrupted"):
        queue._begin_operation("push")
    mapping.interrupt_get = False

    assert mapping.interrupt_pop is False
    assert queue._active_operations == 0
    assert mapping == {}
    assert queue._close_called_from_active_operation() is False


class _NestedMaintenanceInterruptRepository(SnapshotRepository):
    def __setattr__(self, name: str, value: object) -> None:
        if (
            name == "_maintenance_owner"
            and value is not None
            and self.__dict__.get("_interrupt_owner_once")
        ):
            object.__setattr__(self, "_interrupt_owner_once", False)
            object.__setattr__(self, name, value)
            raise KeyboardInterrupt("maintenance owner publish interrupted")
        if (
            name == "_maintenance_active"
            and value is False
            and self.__dict__.get("_interrupt_rollback_once")
        ):
            object.__setattr__(self, "_interrupt_rollback_once", False)
            raise KeyboardInterrupt("maintenance rollback interrupted")
        object.__setattr__(self, name, value)


def test_maintenance_acquisition_rollback_survives_nested_interruption() -> None:
    repository = _NestedMaintenanceInterruptRepository(
        MagicMock(), max_bytes=32, chunk_bytes=4
    )
    object.__setattr__(repository, "_interrupt_owner_once", True)
    object.__setattr__(repository, "_interrupt_rollback_once", True)

    with pytest.raises(KeyboardInterrupt, match="owner publish interrupted"):
        with repository._maintenance_lease():
            pytest.fail("maintenance fence must not publish")

    assert repository._maintenance_active is False
    assert repository._maintenance_owner is None
    with repository._reader_lease():
        pass
    with repository._maintenance_lease():
        pass


# ---------------------------------------------------------------------------
# Manifest marker fail-closed truncation and bounded scanning
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "raw",
    [
        b'{"schema"',
        b'{"schema',
        b'{"schema"   ',
        b'{"version":7,"schema"',
    ],
    ids=["closed-key", "unclosed-key", "trailing-space", "schema-after-field"],
)
def test_truncated_schema_key_without_value_is_fenced(raw: bytes) -> None:
    assert SnapshotRepository._has_current_manifest_marker(raw) is True
    storage = MagicMock(name="snapshot-storage")
    storage.retrieve.return_value = raw
    repository = SnapshotRepository(storage, max_bytes=1024, chunk_bytes=4)

    with pytest.raises(SnapshotRepositoryError, match="manifest schema"):
        repository.read(_SNAPSHOT_KEY)


def test_large_legacy_payload_with_nested_schema_token_is_restorable() -> None:
    raw = (
        b'{"items":{"schema":"legacy"},"padding":"' + b"x" * (1024 * 1024 + 128) + b'"}'
    )
    assert len(raw) > 1024 * 1024
    assert SnapshotRepository._has_current_manifest_marker(raw) is False
    storage = MagicMock(name="snapshot-storage")
    storage.retrieve.return_value = raw
    repository = SnapshotRepository(storage)

    result = repository.read(_SNAPSHOT_KEY)

    assert result.found is True
    assert result.manifest is False
    assert result.state == raw
