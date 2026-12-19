"""Regression tests for queue/snapshot refinement fixes.

Covers:
- ``BackendQueue.close`` publication failure remains observable without dead
  ``publication_failure`` state.
- Malformed explicit ``priority: null`` wire payloads use the poison contract
  instead of being republished (which could drop a foreign atomic delivery).
- ``SnapshotRepository`` reader/commit lease release reconciles an interrupted
  baseline capture instead of leaking the lease forever.
- ``BackendQueue`` operation leases reconcile interrupted admission/release
  counters without desynchronizing close's drain view.
"""

from __future__ import annotations

import threading
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from scrapy_extension.exceptions import SerializationError
from scrapy_extension.queue.queue import BackendQueue
from scrapy_extension.queue.snapshot import SnapshotRepository


def _queue_without_storage() -> BackendQueue:
    manager = MagicMock(name="queue-manager")
    manager.get_storage_backend.side_effect = NotImplementedError("queue only")
    manager.get_queue_backend.return_value = MagicMock(name="queue-backend")
    return BackendQueue(manager, "q", monitor=MagicMock())


def _queue_with_storage() -> tuple[BackendQueue, MagicMock, MagicMock]:
    manager = MagicMock(name="queue-manager")
    storage = MagicMock(name="snapshot-storage")
    storage.retrieve.return_value = None
    manager.get_storage_backend.return_value = storage
    manager.get_queue_backend.return_value = MagicMock(name="queue-backend")
    strategy = MagicMock(name="strategy")
    strategy.snapshot.return_value = None
    queue = BackendQueue(manager, "q", queue_strategy=strategy, monitor=MagicMock())
    return queue, strategy, storage


def _consumer_queue() -> tuple[BackendQueue, MagicMock]:
    manager = MagicMock(name="queue-manager")
    manager.get_storage_backend.side_effect = NotImplementedError("queue only")
    backend = MagicMock(name="queue-backend")
    manager.get_queue_backend.return_value = backend
    queue = BackendQueue(
        manager,
        "shared",
        spider=SimpleNamespace(name="consumer"),
        project_name="project",
        monitor=MagicMock(),
    )
    return queue, backend


def test_close_publication_failure_is_observable_and_retryable() -> None:
    queue, strategy, _storage = _queue_with_storage()
    original = queue._publish_close_attempt
    publication_error = RuntimeError("publication failed")
    calls = 0

    def fail_once(*args: object, **kwargs: object) -> None:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise publication_error
        original(*args, **kwargs)  # type: ignore[arg-type]

    queue._publish_close_attempt = fail_once  # type: ignore[method-assign]

    with pytest.raises(RuntimeError) as raised:
        queue.close()

    assert raised.value is publication_error
    assert calls == 1
    assert queue._close_complete is False
    assert strategy.close.call_count == 1

    queue.close()
    assert queue._close_complete is True
    assert queue._close_in_progress is False
    assert queue._close_owner_token is None
    assert strategy.close.call_count == 1


def test_serialized_priority_null_is_rejected_as_malformed() -> None:
    with pytest.raises(TypeError, match="priority"):
        BackendQueue._validate_serialized_priority({"priority": None})

    absent: dict[str, object] = {}
    BackendQueue._validate_serialized_priority(absent)
    assert absent == {}

    normalized = {"priority": 3.0}
    BackendQueue._validate_serialized_priority(normalized)
    assert normalized == {"priority": 3}


def test_foreign_atomic_delivery_with_null_priority_is_poison_not_republished() -> None:
    queue, backend = _consumer_queue()
    data = queue._serializer.serialize(
        {
            "_scrapy_extension_project": "project",
            "_scrapy_extension_spider": "owner",
            "url": "https://example.com/foreign",
            "priority": None,
        }
    )
    backend.pop.return_value = data

    with pytest.raises(SerializationError):
        queue.pop()

    backend.push.assert_not_called()
    backend.ack.assert_not_called()


def test_foreign_broker_delivery_with_null_priority_is_acked_as_poison(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    queue, backend = _consumer_queue()
    data = queue._serializer.serialize(
        {
            "_scrapy_extension_project": "project",
            "_scrapy_extension_spider": "owner",
            "url": "https://example.com/foreign",
            "priority": None,
        }
    )
    monkeypatch.setattr(queue, "_pop_with_ack", lambda _timeout: (data, "token-1"))

    with pytest.raises(SerializationError):
        queue.pop()

    backend.ack.assert_called_once_with("shared", token="token-1")
    backend.nack.assert_not_called()
    backend.push.assert_not_called()


class _InterruptingGetDict(dict[int, int]):
    """Raise once from ``get`` after returning to simulate an async signal."""

    armed = False

    def get(self, key: int, default: int | None = None) -> int | None:
        value = super().get(key, default)
        if self.armed:
            self.armed = False
            raise KeyboardInterrupt("lease baseline interrupted")
        return value


@pytest.mark.parametrize("lease_name", ["reader", "commit"])
def test_counted_lease_release_reconciles_interrupted_baseline_capture(
    lease_name: str,
) -> None:
    repository = SnapshotRepository(MagicMock(), max_bytes=32, chunk_bytes=4)
    threads = _InterruptingGetDict()
    if lease_name == "reader":
        repository._reader_threads = threads
        lease_factory = repository._reader_lease
        active_attribute = "_active_readers"
    else:
        repository._commit_threads = threads
        lease_factory = repository._commit_lease
        active_attribute = "_active_commits"

    with pytest.raises(KeyboardInterrupt, match="baseline interrupted"):
        with lease_factory():
            threads.armed = True

    assert getattr(repository, active_attribute) == 0
    assert threads == {}
    # Maintenance fences must not be stranded by the interrupted release.
    with repository._maintenance_lease():
        pass


def test_begin_operation_interruption_preserves_prior_lease_counts() -> None:
    queue = _queue_without_storage()
    threads = _InterruptingGetDict()
    queue._active_operation_threads = threads  # type: ignore[assignment]
    threads.armed = True

    with pytest.raises(KeyboardInterrupt, match="lease baseline interrupted"):
        queue._begin_operation("push")

    assert queue._active_operations == 0
    assert threads == {}
    assert queue._active_operation_threads == {}
    assert queue._close_called_from_active_operation() is False


def test_end_operation_interruption_reconciles_and_releases_lease() -> None:
    queue = _queue_without_storage()
    threads = _InterruptingGetDict()
    queue._active_operation_threads = threads  # type: ignore[assignment]
    queue._begin_operation("push")
    queue._begin_operation("pop")
    assert queue._active_operations == 2
    threads.armed = True

    with pytest.raises(KeyboardInterrupt, match="lease baseline interrupted"):
        queue._end_operation()

    assert queue._active_operations == 1
    assert queue._active_operation_threads == {threading.get_ident(): 1}
    assert queue._close_called_from_active_operation() is True

    queue._end_operation()
    assert queue._active_operations == 0
    assert queue._active_operation_threads == {}
    assert queue._close_called_from_active_operation() is False
