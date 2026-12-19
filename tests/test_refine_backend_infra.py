"""Focused backend-infrastructure lifecycle and contract regressions."""

from __future__ import annotations

import gc
import threading
import warnings
import weakref
from pathlib import Path
from unittest.mock import Mock

import pytest

from scrapy_extension.backends import registry
from scrapy_extension.backends.base import (
    Backend,
    SetBackend,
    StorageBackend,
)
from scrapy_extension.backends.circuit_breaker import CircuitBreaker
from scrapy_extension.backends.connectors import ConnectionManager


class _SettingsHolder:
    """Weak-referenceable stand-in for a credential-bearing settings object."""


class _ProxyBackend(Backend, SetBackend, StorageBackend):
    """Minimal backend for exercising manager interface-proxy caches."""

    def __init__(self) -> None:
        self.settings = _SettingsHolder()
        self.connected = True
        self.disconnect_calls = 0

    @property
    def backend_type(self) -> str:
        return "redis"

    def connect(self) -> None:
        self.connected = True

    def disconnect(self) -> None:
        self.disconnect_calls += 1
        self.connected = False

    def is_connected(self) -> bool:
        return self.connected

    def ping(self) -> bool:
        return self.connected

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


def test_json_codec_source_has_no_invalid_escape_warning() -> None:
    """The codec module must compile cleanly under warning-as-error builds."""
    source_path = (
        Path(__file__).resolve().parents[1]
        / "src"
        / "scrapy_extension"
        / "backends"
        / "_json_codec.py"
    )
    source = source_path.read_text(encoding="utf-8")
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        compile(source, str(source_path), "exec")
    invalid_escapes = [
        warning
        for warning in caught
        if "invalid escape sequence" in str(warning.message)
    ]
    assert invalid_escapes == []


def test_clear_registry_repairs_pending_lease_backlog(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lease = ConnectionManager.acquire_lease("redis", {"host": "pending-lease-clear"})
    manager = lease.manager
    backend = Mock(name="pending-lease-backend")
    manager._backend = backend
    original_finalize = manager._finalize_retirement
    attempts = 0

    def interrupted_finalize() -> None:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise KeyboardInterrupt("first retirement attempt interrupted")
        original_finalize()

    monkeypatch.setattr(manager, "_finalize_retirement", interrupted_finalize)
    with pytest.raises(KeyboardInterrupt):
        lease.release()

    assert manager._retirement_complete is False
    assert lease in ConnectionManager._pending_release_leases

    ConnectionManager.clear_registry()

    assert manager._retirement_complete is True
    backend.disconnect.assert_called_once_with()
    assert ConnectionManager._pending_release_leases == []


def test_clear_registry_repairs_pending_manager_backlog(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manager = ConnectionManager.get_manager("redis", {"host": "pending-manager-clear"})
    backend = Mock(name="pending-manager-backend")
    manager._backend = backend
    original_finalize = manager._finalize_retirement
    attempts = 0

    def interrupted_finalize() -> None:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise KeyboardInterrupt("first retirement attempt interrupted")
        original_finalize()

    monkeypatch.setattr(manager, "_finalize_retirement", interrupted_finalize)
    with pytest.raises(KeyboardInterrupt):
        manager.close()

    assert manager._retirement_complete is False
    assert manager in ConnectionManager._pending_release_managers

    ConnectionManager.clear_registry()

    assert manager._retirement_complete is True
    backend.disconnect.assert_called_once_with()
    assert ConnectionManager._pending_release_managers == []


def test_clear_registry_drops_repair_records_that_fail_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lease = ConnectionManager.acquire_lease("redis", {"host": "clear-retry-fails"})
    manager = lease.manager
    monkeypatch.setattr(
        manager,
        "_release_acquire",
        Mock(side_effect=RuntimeError("release still failing")),
    )
    with pytest.raises(RuntimeError, match="release still failing"):
        lease.release()
    assert lease in ConnectionManager._pending_release_leases

    with ConnectionManager._registry_lock:
        ConnectionManager._pending_release_cap_warned = True

    ConnectionManager.clear_registry()

    assert ConnectionManager._pending_release_leases == []
    assert ConnectionManager._pending_release_cap_warned is False
    assert manager._retired is True
    assert manager._retirement_complete is True


@pytest.mark.parametrize("teardown", ["close", "clear_registry"])
def test_retirement_releases_cached_interface_proxy_backend(
    teardown: str,
) -> None:
    backend = _ProxyBackend()
    backend_ref = weakref.ref(backend)
    settings_ref = weakref.ref(backend.settings)
    if teardown == "close":
        manager = ConnectionManager("redis", {"retry_attempts": 0})
    else:
        manager = ConnectionManager.get_manager(
            "redis", {"host": "cached-proxy-teardown"}
        )
    manager._backend = backend
    manager._breaker = CircuitBreaker("cached-proxy-teardown")
    manager._breaker_configured = True

    set_proxy = manager.get_set_backend()
    storage_proxy = manager.get_storage_backend()
    assert manager._set_backend is set_proxy
    assert manager._storage_backend is storage_proxy

    del set_proxy, storage_proxy, backend
    if teardown == "close":
        manager.close()
    else:
        ConnectionManager.clear_registry()
    gc.collect()

    assert backend_ref() is None
    assert settings_ref() is None
    assert manager._backend is None
    assert manager._set_backend is None
    assert manager._set_backend_source is None
    assert manager._storage_backend is None
    assert manager._storage_backend_source is None


def test_reconnect_releases_cached_interface_proxy_backend(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manager = ConnectionManager("redis", {"retry_attempts": 0})
    stale = _ProxyBackend()
    stale_ref = weakref.ref(stale)
    settings_ref = weakref.ref(stale.settings)
    manager._backend = stale
    manager._breaker = CircuitBreaker("cached-proxy-reconnect")
    manager._breaker_configured = True
    assert manager.get_set_backend() is not None
    assert manager.get_storage_backend() is not None

    replacement = _ProxyBackend()
    stale.connected = False
    del stale
    monkeypatch.setattr(manager, "_create_backend", lambda: replacement)

    manager.connect()
    gc.collect()

    assert manager._backend is replacement
    assert stale_ref() is None
    assert settings_ref() is None
    assert manager._set_backend is None
    assert manager._set_backend_source is None
    assert manager._storage_backend is None
    assert manager._storage_backend_source is None


def test_registry_owner_is_released_when_publication_is_interrupted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _InterruptingCondition(threading.Condition):
        def __init__(self, lock: threading.Lock) -> None:
            super().__init__(lock)
            self.entries = 0

        def __enter__(self) -> _InterruptingCondition:
            self.entries += 1
            if self.entries == 2:
                raise KeyboardInterrupt("publication lock acquisition interrupted")
            return super().__enter__()

    registry._reset_registry_cache()
    monkeypatch.setattr(
        registry.importlib.metadata,
        "entry_points",
        lambda *, group: [],
    )
    condition = _InterruptingCondition(registry._registry_lock)
    monkeypatch.setattr(registry, "_registry_condition", condition)
    try:
        with pytest.raises(KeyboardInterrupt):
            registry.get_registry()

        assert registry._registry_discovery_owner is None
        assert registry._registry_discovery_in_progress is False

        discovered = registry.get_registry()
        assert "redis" in discovered
    finally:
        registry._reset_registry_cache()
