"""Regression tests for backend infrastructure refinement (round 6)."""

from __future__ import annotations

import threading
from collections.abc import Callable
from unittest.mock import Mock

import pytest

from scrapy_extension.backends.base import BackendType
from scrapy_extension.backends.connectors import ConnectionManager


@pytest.fixture(autouse=True)
def _clear_manager_registry():
    ConnectionManager.clear_registry()
    yield
    ConnectionManager.clear_registry()


class _InterruptingRegistryLock:
    """Registry lock proxy raising once on unlock when its predicate matches."""

    def __init__(
        self,
        real_lock: threading.Lock,
        interrupt_when: Callable[[], bool],
    ) -> None:
        self._real_lock = real_lock
        self._interrupt_when = interrupt_when
        self.fired = False

    def __enter__(self) -> _InterruptingRegistryLock:
        self._real_lock.acquire()
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> bool:
        self._real_lock.release()
        if not self.fired and self._interrupt_when():
            self.fired = True
            raise KeyboardInterrupt("registry lock release interrupted")
        return False

    def acquire(self, *args: object, **kwargs: object) -> bool:
        return self._real_lock.acquire(*args, **kwargs)  # type: ignore[arg-type]

    def release(self) -> None:
        self._real_lock.release()


class _StateLock:
    """Manager state-lock proxy that raises on the next unlock when armed."""

    def __init__(self, real_lock: threading.Lock) -> None:
        self._real_lock = real_lock
        self.fail_next_exit = False

    def __enter__(self) -> _StateLock:
        self._real_lock.acquire()
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> bool:
        self._real_lock.release()
        if self.fail_next_exit:
            self.fail_next_exit = False
            raise KeyboardInterrupt("state lock release interrupted")
        return False

    def acquire(self, *args: object, **kwargs: object) -> bool:
        return self._real_lock.acquire(*args, **kwargs)  # type: ignore[arg-type]

    def release(self) -> None:
        self._real_lock.release()


class _InterruptingPublicationManager(ConnectionManager):
    """Manager whose publication assignment can be interrupted on demand."""

    def __setattr__(self, name: str, value: object) -> None:
        if (
            name == "_retirement_finalizing"
            and value is False
            and self.__dict__.get("_publication_interrupts_remaining", 0) > 0
        ):
            remaining = self.__dict__["_publication_interrupts_remaining"] - 1
            object.__setattr__(self, "_publication_interrupts_remaining", remaining)
            raise KeyboardInterrupt("publication interrupted before completion")
        super().__setattr__(name, value)


def test_construction_claim_is_released_when_registry_unlock_interrupts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = {"host": "round6-claim-lock-exit"}
    real_lock = ConnectionManager._registry_lock
    proxy = _InterruptingRegistryLock(
        real_lock,
        lambda: bool(ConnectionManager._manager_constructions),
    )
    monkeypatch.setattr(ConnectionManager, "_registry_lock", proxy)

    with pytest.raises(KeyboardInterrupt):
        ConnectionManager.get_manager(BackendType.REDIS, settings)

    assert proxy.fired is True
    assert ConnectionManager._manager_constructions == {}
    assert ConnectionManager._manager_construction_owners == set()

    monkeypatch.setattr(ConnectionManager, "_registry_lock", real_lock)
    manager = ConnectionManager.get_manager(BackendType.REDIS, settings)
    assert manager._users == 1


def test_existing_manager_acquire_is_rolled_back_when_registry_unlock_interrupts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = {"host": "round6-existing-lock-exit"}
    peer = ConnectionManager.get_manager(BackendType.REDIS, settings)
    assert peer._users == 1
    real_lock = ConnectionManager._registry_lock
    proxy = _InterruptingRegistryLock(
        real_lock,
        lambda: len(peer._active_acquires) == 2,
    )
    monkeypatch.setattr(ConnectionManager, "_registry_lock", proxy)

    with pytest.raises(KeyboardInterrupt):
        ConnectionManager.get_manager(BackendType.REDIS, settings)

    assert proxy.fired is True
    assert peer._users == 1
    assert len(peer._active_acquires) == 1
    assert peer._retired is False

    monkeypatch.setattr(ConnectionManager, "_registry_lock", real_lock)
    peer.close()
    assert peer._retired is True


def test_retirement_lock_exit_interrupt_does_not_skip_backend_disconnect() -> None:
    manager = ConnectionManager(BackendType.REDIS, {"retry_attempts": 0})
    backend = Mock(name="round6-lock-exit-backend")
    manager._backend = backend
    gap_lock = _StateLock(manager._lock)
    gap_lock.fail_next_exit = True
    manager._lock = gap_lock  # type: ignore[assignment]

    with pytest.raises(KeyboardInterrupt):
        manager.close()

    assert backend.disconnect.call_count == 0
    assert manager._retiring_backend is backend
    assert manager._retirement_disconnect_started is False
    assert manager in ConnectionManager._pending_release_managers

    manager.close()

    backend.disconnect.assert_called_once_with()
    assert manager._retirement_complete is True
    assert manager._retirement_disconnect_started is True
    assert manager._retiring_backend is None
    assert manager not in ConnectionManager._pending_release_managers


def test_repeated_publication_interruption_remains_repairable() -> None:
    lease = _InterruptingPublicationManager.acquire_lease(
        BackendType.REDIS,
        {"host": "round6-double-publication"},
    )
    manager = lease.manager
    assert type(manager) is _InterruptingPublicationManager
    backend = Mock(name="round6-publication-backend")
    manager._backend = backend
    manager._publication_interrupts_remaining = 2

    with pytest.raises(KeyboardInterrupt):
        lease.release()

    assert manager._retirement_complete is False
    assert manager._retirement_finalizing is True
    assert manager._retiring_backend is backend
    assert not manager._retirement_finalization_event.is_set()
    assert lease in ConnectionManager._pending_release_leases
    assert backend.disconnect.call_count == 1

    lease.release()

    assert manager._retirement_complete is True
    assert manager._retirement_finalizing is False
    assert manager._retirement_finalizer_thread_id is None
    assert manager._retirement_finalizer_token is None
    assert manager._retirement_finalization_event.is_set()
    assert manager._retiring_backend is None
    assert manager._retiring_adapter is None
    assert manager._retiring_set_backend is None
    assert manager._retiring_storage_backend is None
    assert lease not in ConnectionManager._pending_release_leases
    assert backend.disconnect.call_count == 1


def test_completion_without_event_repairs_on_later_release() -> None:
    class _InterruptingEvent(threading.Event):
        def __init__(self) -> None:
            super().__init__()
            self.interrupts_remaining = 0

        def set(self) -> None:
            if self.interrupts_remaining > 0:
                self.interrupts_remaining -= 1
                raise KeyboardInterrupt("event publication interrupted")
            super().set()

    lease = ConnectionManager.acquire_lease(
        BackendType.REDIS,
        {"host": "round6-event-publication"},
    )
    manager = lease.manager
    backend = Mock(name="round6-event-backend")
    manager._backend = backend
    interrupting_event = _InterruptingEvent()
    interrupting_event.interrupts_remaining = 2
    manager._retirement_finalization_event = interrupting_event

    with pytest.raises(KeyboardInterrupt):
        lease.release()

    assert manager._retirement_complete is True
    assert not interrupting_event.is_set()
    assert manager._retiring_backend is None
    assert lease in ConnectionManager._pending_release_leases
    assert backend.disconnect.call_count == 1

    lease.release()

    assert interrupting_event.is_set()
    assert manager._retirement_complete is True
    assert lease not in ConnectionManager._pending_release_leases
    assert backend.disconnect.call_count == 1
