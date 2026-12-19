"""Regression tests for backend infrastructure refinement (round 7)."""

from __future__ import annotations

import threading
import weakref

import pytest

from scrapy_extension.backends.base import SetBackend, StorageBackend
from scrapy_extension.backends.circuit_breaker import BreakerState, CircuitBreaker
from scrapy_extension.backends.connectors import ConnectionManager


@pytest.fixture(autouse=True)
def _clear_manager_registry():
    ConnectionManager.clear_registry()
    yield
    ConnectionManager.clear_registry()


def _noop(*args: object, **kwargs: object) -> None:
    del args, kwargs


def _probe_lock(manager: ConnectionManager, events: list[str]) -> None:
    acquired = manager._lock.acquire(blocking=False)
    events.append("lock-free" if acquired else "lock-held")
    if acquired:
        manager._lock.release()


class _LockProbeDescriptor:
    """Plugin descriptor that checks the manager lock on attribute access."""

    def __get__(self, instance: object, owner: type[object]) -> object:
        if instance is None:
            return self
        _probe_lock(instance.manager, instance.events)  # type: ignore[attr-defined]
        return _noop


class _ProbeSetBackend(SetBackend):
    add = _LockProbeDescriptor()

    def __init__(self, manager: ConnectionManager, events: list[str]) -> None:
        self.manager = manager
        self.events = events

    def remove(self, set_name: str, item: bytes) -> bool:
        del set_name, item
        return True

    def contains(self, set_name: str, item: bytes) -> bool:
        del set_name, item
        return False

    def set_len(self, set_name: str) -> int:
        del set_name
        return 0

    def clear_set(self, set_name: str) -> None:
        del set_name


class _ProbeStorageBackend(StorageBackend):
    store = _LockProbeDescriptor()

    def __init__(self, manager: ConnectionManager, events: list[str]) -> None:
        self.manager = manager
        self.events = events

    def retrieve(self, key: str) -> bytes | None:
        del key
        return None

    def delete(self, key: str) -> bool:
        del key
        return False

    def exists(self, key: str) -> bool:
        del key
        return False

    def ttl(self, key: str) -> int | None:
        del key
        return None

    def clear_storage(self, prefix: str | None = None) -> None:
        del prefix


class _DestructorProbeSetBackend(SetBackend):
    def __init__(self, manager: ConnectionManager, events: list[str]) -> None:
        self.manager = manager
        self.events = events

    def add(self, set_name: str, item: bytes) -> bool:
        del set_name, item
        return True

    def remove(self, set_name: str, item: bytes) -> bool:
        del set_name, item
        return True

    def contains(self, set_name: str, item: bytes) -> bool:
        del set_name, item
        return False

    def set_len(self, set_name: str) -> int:
        del set_name
        return 0

    def clear_set(self, set_name: str) -> None:
        del set_name

    def __del__(self) -> None:
        manager = getattr(self, "manager", None)
        if manager is not None:
            _probe_lock(manager, self.events)


class _DestructorProbeStorageBackend(StorageBackend):
    def __init__(self, manager: ConnectionManager, events: list[str]) -> None:
        self.manager = manager
        self.events = events

    def store(self, key: str, data: bytes, ttl: int | None = None) -> None:
        del key, data, ttl

    def retrieve(self, key: str) -> bytes | None:
        del key
        return None

    def delete(self, key: str) -> bool:
        del key
        return False

    def exists(self, key: str) -> bool:
        del key
        return False

    def ttl(self, key: str) -> int | None:
        del key
        return None

    def clear_storage(self, prefix: str | None = None) -> None:
        del prefix

    def __del__(self) -> None:
        manager = getattr(self, "manager", None)
        if manager is not None:
            _probe_lock(manager, self.events)


class _PlainSetBackend(SetBackend):
    def add(self, set_name: str, item: bytes) -> bool:
        del set_name, item
        return True

    def remove(self, set_name: str, item: bytes) -> bool:
        del set_name, item
        return True

    def contains(self, set_name: str, item: bytes) -> bool:
        del set_name, item
        return False

    def set_len(self, set_name: str) -> int:
        del set_name
        return 0

    def clear_set(self, set_name: str) -> None:
        del set_name


class _PlainStorageBackend(StorageBackend):
    def store(self, key: str, data: bytes, ttl: int | None = None) -> None:
        del key, data, ttl

    def retrieve(self, key: str) -> bytes | None:
        del key
        return None

    def delete(self, key: str) -> bool:
        del key
        return False

    def exists(self, key: str) -> bool:
        del key
        return False

    def ttl(self, key: str) -> int | None:
        del key
        return None

    def clear_storage(self, prefix: str | None = None) -> None:
        del prefix


def _breaker(name: str) -> CircuitBreaker:
    return CircuitBreaker(name, failure_threshold=2)


@pytest.mark.parametrize("kind", ["set", "storage"])
def test_interface_proxy_construction_runs_outside_manager_lock(kind: str) -> None:
    manager = ConnectionManager("redis", {"retry_attempts": 0})
    manager._breaker = _breaker("construction-probe")
    manager._breaker_configured = True
    events: list[str] = []
    if kind == "set":
        backend = _ProbeSetBackend(manager, events)
        manager._backend = backend
        accessor = manager.get_set_backend
    else:
        storage = _ProbeStorageBackend(manager, events)
        manager._backend = storage
        accessor = manager.get_storage_backend

    proxy = accessor()

    assert proxy is not None
    assert events == ["lock-free"]
    assert accessor() is proxy


@pytest.mark.parametrize("kind", ["set", "storage"])
def test_interface_proxy_cache_replacement_drops_retired_proxy_outside_lock(
    kind: str,
) -> None:
    manager = ConnectionManager("redis", {"retry_attempts": 0})
    manager._breaker = _breaker("first-generation")
    manager._breaker_configured = True
    events: list[str] = []
    if kind == "set":
        retired_backend: object = _DestructorProbeSetBackend(manager, events)
        replacement: object = _PlainSetBackend()
        accessor = manager.get_set_backend
    else:
        retired_backend = _DestructorProbeStorageBackend(manager, events)
        replacement = _PlainStorageBackend()
        accessor = manager.get_storage_backend
    manager._backend = retired_backend  # type: ignore[assignment]
    retired_ref = weakref.ref(retired_backend)
    accessor()
    del retired_backend

    replacement_breaker = _breaker("second-generation")
    with manager._lock:
        manager._backend = replacement  # type: ignore[assignment]
        manager._breaker = replacement_breaker

    second_proxy = accessor()

    assert retired_ref() is None
    assert events == ["lock-free"]
    if kind == "set":
        assert manager._set_backend is second_proxy
    else:
        assert manager._storage_backend is second_proxy


class _LockProbeMonitor:
    def __init__(
        self, manager: ConnectionManager, events: list[tuple[str, str]]
    ) -> None:
        self.manager = manager
        self.events = events

    def on_breaker_state(self, name: str, state: str) -> None:
        del name
        acquired = self.manager._lock.acquire(blocking=False)
        self.events.append((state, "lock-free" if acquired else "lock-held"))
        if acquired:
            self.manager._lock.release()


def test_retirement_breaker_reset_notifies_monitor_outside_manager_lock() -> None:
    manager = ConnectionManager("redis", {"retry_attempts": 0})
    breaker = CircuitBreaker(
        "redis-backend",
        failure_threshold=1,
        on_state_change=manager._notify_breaker_state,
    )
    with pytest.raises(RuntimeError):
        breaker.call(lambda: (_ for _ in ()).throw(RuntimeError("boom")))
    assert breaker.state is BreakerState.OPEN
    manager._breaker = breaker
    manager._breaker_configured = True
    events: list[tuple[str, str]] = []
    manager.set_monitor(_LockProbeMonitor(manager, events))

    manager.close()

    assert breaker.state is BreakerState.CLOSED
    assert events == [("closed", "lock-free")]


def test_lazy_backend_preserves_monitor_control_exception() -> None:
    class _Backend:
        def __init__(self) -> None:
            self.connected = False

        def connect(self) -> None:
            self.connected = True

        def disconnect(self) -> None:
            self.connected = False

    interrupt = KeyboardInterrupt("monitor control flow")

    class _Monitor:
        def on_connect(self, backend_type: str) -> None:
            del backend_type
            raise interrupt

        def on_disconnect(self, backend_type: str, reason: object) -> None:
            del backend_type, reason

        def on_retry(self, backend_type: str, attempt: int) -> None:
            del backend_type, attempt

    manager = ConnectionManager("redis", {"retry_attempts": 0})
    backend = _Backend()
    manager._create_backend = lambda: backend  # type: ignore[assignment,method-assign]
    manager.set_monitor(_Monitor())  # type: ignore[arg-type]

    with pytest.raises(KeyboardInterrupt) as exc_info:
        _ = manager.backend

    assert exc_info.value is interrupt
    assert manager._backend is backend
    assert backend.connected is True


def test_reentrant_observer_preserves_batched_transition_order() -> None:
    events: list[str] = []
    triggered = False
    holder: dict[str, CircuitBreaker] = {}

    def observer(name: str, state: str) -> None:
        nonlocal triggered
        del name
        events.append(state)
        if state == "open" and not triggered:
            triggered = True
            with pytest.raises(RuntimeError):
                holder["breaker"].call(
                    lambda: (_ for _ in ()).throw(RuntimeError("boom"))
                )

    breaker = CircuitBreaker(
        "reentrant-order",
        failure_threshold=1,
        on_state_change=observer,
    )
    holder["breaker"] = breaker
    original_notify = breaker._notify_pending
    worker_ids: list[int] = []
    worker_paused = False
    paused = threading.Event()
    release = threading.Event()

    def coordinated_notify() -> None:
        nonlocal worker_paused
        if worker_ids and threading.get_ident() == worker_ids[0] and not worker_paused:
            worker_paused = True
            paused.set()
            assert release.wait(timeout=5)
        original_notify()

    breaker._notify_pending = coordinated_notify  # type: ignore[method-assign]
    errors: list[BaseException] = []

    def trip() -> None:
        worker_ids.append(threading.get_ident())
        try:
            breaker.call(lambda: (_ for _ in ()).throw(RuntimeError("boom")))
        except BaseException as error:  # noqa: BLE001 - asserted below
            errors.append(error)

    worker = threading.Thread(target=trip)
    worker.start()
    try:
        assert paused.wait(timeout=3)

        breaker.reset()

        release.set()
        worker.join(timeout=3)
        assert not worker.is_alive()
    finally:
        release.set()
        worker.join(timeout=3)

    assert len(errors) == 1
    assert isinstance(errors[0], RuntimeError)
    assert breaker.state is BreakerState.OPEN
    assert events == ["open", "closed", "open"]
