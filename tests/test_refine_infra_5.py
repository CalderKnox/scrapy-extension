"""Regression tests for manager retirement/backlog interrupt safety."""

from __future__ import annotations

from unittest.mock import Mock

import pytest

from scrapy_extension.backends.base import BackendType, QueueBackend
from scrapy_extension.backends.connectors import (
    ConnectionManager,
    _DeferredAckPluginQueueBackend,
)
from scrapy_extension.exceptions import QueueError


class _InterruptingBacklog(list):
    """List whose first snapshot iteration raises a control-flow signal."""

    def __init__(self) -> None:
        super().__init__()
        self.interrupt_next_iteration = True

    def __iter__(self):
        if self.interrupt_next_iteration:
            self.interrupt_next_iteration = False
            raise KeyboardInterrupt("backlog snapshot interrupted")
        return super().__iter__()


class _InterruptingLock:
    """Lock proxy that raises once while entering or exiting a chosen use."""

    def __init__(
        self,
        real_lock: object,
        *,
        fail_on_enter: int | None = None,
        fail_on_exit: int | None = None,
    ) -> None:
        self._real_lock = real_lock
        self._fail_on_enter = fail_on_enter
        self._fail_on_exit = fail_on_exit
        self._enters = 0
        self._exits = 0
        self._interrupted = False

    def __enter__(self):
        self._enters += 1
        if (
            not self._interrupted
            and self._fail_on_enter is not None
            and self._enters == self._fail_on_enter
        ):
            self._interrupted = True
            raise KeyboardInterrupt("lock acquisition interrupted")
        self._real_lock.acquire()  # type: ignore[attr-defined]
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> bool:
        self._real_lock.release()  # type: ignore[attr-defined]
        self._exits += 1
        if (
            not self._interrupted
            and self._fail_on_exit is not None
            and self._exits == self._fail_on_exit
        ):
            self._interrupted = True
            raise KeyboardInterrupt("lock release interrupted")
        return False

    def acquire(self, *args: object, **kwargs: object) -> bool:
        return self._real_lock.acquire(*args, **kwargs)  # type: ignore[attr-defined]

    def release(self) -> None:
        self._real_lock.release()  # type: ignore[attr-defined]


def test_retry_pending_releases_clears_claim_when_snapshot_is_interrupted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    backlog = _InterruptingBacklog()
    monkeypatch.setattr(ConnectionManager, "_pending_release_leases", backlog)
    monkeypatch.setattr(ConnectionManager, "_pending_release_managers", [])
    monkeypatch.setattr(ConnectionManager, "_pending_release_retry_threads", set())

    with pytest.raises(KeyboardInterrupt):
        ConnectionManager.retry_pending_releases()

    assert ConnectionManager._pending_release_retry_threads == set()

    pending_lease = Mock()
    backlog.append(pending_lease)
    ConnectionManager.retry_pending_releases()

    pending_lease.release.assert_called_once_with()
    assert ConnectionManager._pending_release_retry_threads == set()


def test_direct_close_records_backlog_when_registry_unlock_is_interrupted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manager = ConnectionManager(BackendType.REDIS, {})
    backend = Mock()
    manager._backend = backend
    pending_managers: list[ConnectionManager] = []
    monkeypatch.setattr(
        ConnectionManager, "_pending_release_managers", pending_managers
    )
    monkeypatch.setattr(ConnectionManager, "_pending_release_leases", [])
    monkeypatch.setattr(ConnectionManager, "_pending_release_retry_threads", set())
    monkeypatch.setattr(
        ConnectionManager,
        "_registry_lock",
        _InterruptingLock(ConnectionManager._registry_lock, fail_on_exit=1),
    )

    with pytest.raises(KeyboardInterrupt):
        manager.close()

    assert manager._retired is True
    assert manager._retirement_complete is False
    assert pending_managers == [manager]

    ConnectionManager.retry_pending_releases()

    assert manager._retirement_complete is True
    assert ConnectionManager._pending_release_managers == []
    backend.disconnect.assert_called_once_with()
    assert ConnectionManager._pending_release_retry_threads == set()


def test_successful_settlement_cleans_reservation_when_cleanup_lock_interrupts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    delegate = Mock(spec=QueueBackend)
    delegate.pop_with_ack.return_value = (b"item", "issued-token")
    delegate.ack.return_value = None
    delegate.nack.return_value = None
    adapter = _DeferredAckPluginQueueBackend(delegate, supports_concurrent_ack=True)
    assert adapter.pop_with_ack("q") == (b"item", "issued-token")

    monkeypatch.setattr(
        adapter,
        "_ack_contract_lock",
        _InterruptingLock(adapter._ack_contract_lock, fail_on_enter=2),
    )

    with pytest.raises(KeyboardInterrupt):
        adapter.ack("q", token="issued-token")

    delegate.ack.assert_called_once_with("q", token="issued-token")
    assert adapter._settling_ack_tokens == set()
    assert adapter._active_ack_tokens == {}


def test_failed_settlement_keeps_body_error_and_retry_after_cleanup_interrupt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    delegate = Mock(spec=QueueBackend)
    delegate.pop_with_ack.return_value = (b"item", "issued-token")
    delegate.ack.side_effect = [QueueError("temporary"), None]
    adapter = _DeferredAckPluginQueueBackend(delegate, supports_concurrent_ack=True)
    assert adapter.pop_with_ack("q") == (b"item", "issued-token")

    monkeypatch.setattr(
        adapter,
        "_ack_contract_lock",
        _InterruptingLock(adapter._ack_contract_lock, fail_on_enter=2),
    )

    with pytest.raises(QueueError):
        adapter.ack("q", token="issued-token")

    assert adapter._settling_ack_tokens == set()
    assert adapter._active_ack_tokens != {}

    adapter.ack("q", token="issued-token")

    assert delegate.ack.call_count == 2
    assert adapter._settling_ack_tokens == set()
    assert adapter._active_ack_tokens == {}
