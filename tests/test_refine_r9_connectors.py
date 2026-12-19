"""Round-9 refinement regressions for ConnectionManager and CircuitBreaker.

Covers hostile breaker validation, redacted monitor/error graphs, lazy-attempt
single-flight recovery after a partial override, retirement-during-backoff
error attribution, reconnect-generation atomicity, and BaseException rollback
around registry-lock publication windows.
"""

from __future__ import annotations

import threading
import traceback
from typing import Any
from unittest.mock import Mock

import pytest

import scrapy_extension.backends.connectors._manager as manager_module
from scrapy_extension.backends.base import (
    Backend,
    BackendType,
    QueueBackend,
    SetBackend,
    StorageBackend,
)
from scrapy_extension.backends.circuit_breaker import CircuitBreaker
from scrapy_extension.backends.connectors import ConnectionManager
from scrapy_extension.exceptions import BackendConnectionError, ConfigurationError
from tests._package_frames import is_package_frame

_MARKER = "AKIA-R9-CONNECTORS-SECRET-MARKER"


@pytest.fixture(autouse=True)
def _clear_registry() -> Any:
    ConnectionManager.clear_registry()
    yield
    ConnectionManager.clear_registry()


class _Backend(Backend):
    def __init__(
        self,
        *,
        connected: bool = False,
        connect_error: BaseException | None = None,
    ) -> None:
        self.connected = connected
        self.connect_error = connect_error
        self.connect_calls = 0
        self.disconnect_calls = 0

    @property
    def backend_type(self) -> str:
        return "redis"

    def connect(self) -> None:
        self.connect_calls += 1
        if self.connect_error is not None:
            raise self.connect_error
        self.connected = True

    def disconnect(self) -> None:
        self.disconnect_calls += 1
        self.connected = False

    def is_connected(self) -> bool:
        return self.connected

    def ping(self) -> bool:
        return self.connected


class _FullBackend(_Backend, QueueBackend, SetBackend, StorageBackend):
    def push(self, queue_name: str, item: bytes, priority: float = 0.0) -> None:
        del queue_name, item, priority

    def pop(self, queue_name: str, timeout: float = 0.0) -> bytes | None:
        del queue_name, timeout
        return None

    def queue_len(self, queue_name: str) -> int:
        del queue_name
        return 0

    def clear_queue(self, queue_name: str) -> None:
        del queue_name

    def add(self, set_name: str, item: bytes) -> bool:
        del set_name, item
        return True

    def remove(self, set_name: str, item: bytes) -> bool:
        del set_name, item
        return False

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


# ---------------------------------------------------------------------------
# CircuitBreaker validation / hostile metadata
# ---------------------------------------------------------------------------


class _HostileRepr:
    def __init__(self) -> None:
        self.repr_calls = 0

    def __repr__(self) -> str:
        self.repr_calls += 1
        return _MARKER


class _HostileFloat(float):
    def __repr__(self) -> str:
        return _MARKER


def _assert_clean_error(error: BaseException, marker: str) -> None:
    assert marker not in str(error)
    assert marker not in repr(error.args)
    assert marker not in repr(error.__dict__)
    assert marker not in "".join(traceback.format_exception(error))
    assert error.__cause__ is None
    assert error.__context__ is None
    trace = error.__traceback__
    while trace is not None:
        frame = trace.tb_frame
        if is_package_frame(frame.f_code.co_filename):
            assert marker not in repr(frame.f_locals)
        trace = trace.tb_next


def test_circuit_breaker_validation_rejects_hostile_values_without_echo() -> None:
    hostile_threshold = _HostileRepr()
    for kwargs in (
        {"failure_threshold": _MARKER},
        {"failure_threshold": hostile_threshold},
        {"failure_threshold": True},
        {"failure_threshold": 1.0},
        {"reset_timeout": _MARKER},
        {"reset_timeout": _HostileFloat("nan")},
        {"reset_timeout": None},
        {"reset_timeout": 10**5000},
        {"failure_exceptions": [_MARKER]},
        {"failure_exceptions": (object(),)},
        {"time_fn": object()},
        {"on_state_change": object()},
    ):
        with pytest.raises(ValueError) as exc_info:
            CircuitBreaker("x", **kwargs)  # type: ignore[arg-type]
        _assert_clean_error(exc_info.value, _MARKER)
    assert hostile_threshold.repr_calls == 0


def test_circuit_breaker_validation_accepts_exact_numeric_values() -> None:
    breaker = CircuitBreaker("x", failure_threshold=2, reset_timeout=30)
    assert breaker.failure_threshold == 2
    assert breaker.reset_timeout == 30.0

    with pytest.raises(ValueError, match="reset_timeout"):
        CircuitBreaker("x", reset_timeout=1e308)
    with pytest.raises(ValueError, match="reset_timeout"):
        CircuitBreaker("x", reset_timeout=float("inf"))


def test_circuit_breaker_new_generation_revalidates_mutated_config() -> None:
    breaker = CircuitBreaker("x", failure_threshold=1, reset_timeout=1.0)
    breaker.failure_threshold = 0  # type: ignore[assignment]
    with pytest.raises(ValueError, match="failure_threshold"):
        breaker.new_generation()


# ---------------------------------------------------------------------------
# ConnectionManager hostile numeric timeout / redaction
# ---------------------------------------------------------------------------


class _HostileNumeric:
    def __float__(self) -> float:
        raise RuntimeError(_MARKER)


def test_manager_reactor_timeout_error_releases_input_and_cause() -> None:
    manager = ConnectionManager("redis", {"reactor_io_timeout": _MARKER})
    with pytest.raises(ConfigurationError) as exc_info:
        manager._reactor_io_timeout()
    error = exc_info.value
    assert (
        str(error) == "reactor_io_timeout must be finite and between 0 and 60 seconds"
    )
    assert error.setting_name == "SCRAPY_REACTOR_IO_TIMEOUT"
    _assert_clean_error(error, _MARKER)

    for raw_value in (_HostileNumeric(), 10**400, True, float("nan"), 0):
        hostile_manager = ConnectionManager("redis", {"reactor_io_timeout": raw_value})
        with pytest.raises(ConfigurationError) as hostile_info:
            hostile_manager._reactor_io_timeout()
        _assert_clean_error(hostile_info.value, _MARKER)


# ---------------------------------------------------------------------------
# Lazy single-flight: partial override must not latch _connecting
# ---------------------------------------------------------------------------


def test_lazy_attempt_partial_event_wake_clears_connecting_and_recovers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manager = ConnectionManager(
        BackendType.REDIS, {"retry_attempts": 0, "retry_delay": 0.0}
    )

    def partial_connect() -> None:
        assert manager._connect_attempt is not None
        manager._connect_attempt.event.set()

    monkeypatch.setattr(manager, "connect", partial_connect)
    with pytest.raises(BackendConnectionError) as exc_info:
        _ = manager.backend
    assert str(exc_info.value) == "connect() did not produce a backend"
    attempt = manager._connect_attempt
    assert attempt is not None
    assert attempt.published is True
    assert manager._connecting is False

    backend = _Backend()
    monkeypatch.setattr(manager, "_create_backend", lambda: backend)
    monkeypatch.delattr(manager, "connect")
    assert manager.backend is backend
    assert manager._connecting is False
    assert backend.connect_calls == 1


def test_lazy_attempt_external_error_is_sanitized_and_clears_connecting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manager = ConnectionManager(
        BackendType.REDIS, {"retry_attempts": 0, "retry_delay": 0.0}
    )

    def failing_override() -> None:
        attempt = manager._connect_attempt
        assert attempt is not None
        attempt.error = ValueError(_MARKER)
        attempt.event.set()

    monkeypatch.setattr(manager, "connect", failing_override)
    with pytest.raises(ConfigurationError) as exc_info:
        _ = manager.backend

    error = exc_info.value
    assert str(error) == "Connection manager configuration is invalid."
    _assert_clean_error(error, _MARKER)
    attempt = manager._connect_attempt
    assert attempt is not None
    assert attempt.published is True
    assert manager._connecting is False
    assert isinstance(attempt.error, ConfigurationError)
    assert _MARKER not in repr(attempt.error.__dict__)


# ---------------------------------------------------------------------------
# Monitor on_error telemetry must not receive the raised error's traceback
# ---------------------------------------------------------------------------


def test_connect_monitor_on_error_gets_distinct_traceback_free_error() -> None:
    manager = ConnectionManager(
        BackendType.REDIS,
        {"api_key": _MARKER, "retry_attempts": 0, "retry_delay": 0.0},
    )
    manager._attempt_connection = Mock(  # type: ignore[method-assign]
        side_effect=RuntimeError(_MARKER)
    )
    captured: list[tuple[str, BaseException]] = []

    class _Monitor:
        def on_connect(self, backend_type: str) -> None:
            del backend_type

        def on_disconnect(self, backend_type: str, reason: object) -> None:
            del backend_type, reason

        def on_retry(self, backend_type: str, attempt: int) -> None:
            del backend_type, attempt

        def on_error(self, operation: str, error: BaseException) -> None:
            captured.append((operation, error))

    manager.set_monitor(_Monitor())  # type: ignore[arg-type]
    with pytest.raises(BackendConnectionError) as exc_info:
        manager.connect()

    public_error = exc_info.value
    assert len(captured) == 1
    operation, event_error = captured[0]
    assert operation == "connect"
    assert event_error is not public_error
    assert type(event_error) is BackendConnectionError
    assert str(event_error) == "Failed to connect after 1 attempt."
    assert event_error.__traceback__ is None
    assert event_error.__cause__ is None
    assert event_error.__context__ is None
    _assert_clean_error(event_error, _MARKER)
    _assert_clean_error(public_error, _MARKER)


def test_lazy_connect_monitor_on_error_gets_traceback_free_error() -> None:
    manager = ConnectionManager(
        BackendType.REDIS,
        {"api_key": _MARKER, "retry_attempts": 0, "retry_delay": 0.0},
    )
    manager._attempt_connection = Mock(  # type: ignore[method-assign]
        side_effect=RuntimeError(_MARKER)
    )
    captured: list[BaseException] = []

    class _Monitor:
        def on_connect(self, backend_type: str) -> None:
            del backend_type

        def on_disconnect(self, backend_type: str, reason: object) -> None:
            del backend_type, reason

        def on_retry(self, backend_type: str, attempt: int) -> None:
            del backend_type, attempt

        def on_error(self, operation: str, error: BaseException) -> None:
            del operation
            captured.append(error)

    manager.set_monitor(_Monitor())  # type: ignore[arg-type]
    with pytest.raises(BackendConnectionError) as exc_info:
        _ = manager.backend

    assert len(captured) == 1
    assert captured[0] is not exc_info.value
    assert captured[0].__traceback__ is None
    _assert_clean_error(captured[0], _MARKER)
    _assert_clean_error(exc_info.value, _MARKER)


# ---------------------------------------------------------------------------
# Retirement during retry backoff attribution
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("mode", ["direct", "lazy"])
def test_retirement_during_backoff_reports_release_not_attempt_exhaustion(
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
) -> None:
    manager = ConnectionManager(
        BackendType.REDIS,
        {"host": f"backoff-{mode}", "retry_attempts": 3, "retry_delay": 60.0},
    )
    backend = _Backend(connect_error=OSError("temporary"))
    monkeypatch.setattr(manager, "_create_backend", lambda: backend)
    wait_entered = threading.Event()

    def observed_wait(retirement_event: threading.Event, delay: float) -> bool:
        del delay
        wait_entered.set()
        return retirement_event.wait(timeout=3.0)

    monkeypatch.setattr(manager_module, "_wait_for_retry_backoff", observed_wait)
    monkeypatch.setattr(
        manager_module,
        "compute_full_jitter_backoff",
        lambda _attempt, _delay: 1.0,
    )
    outcomes: list[BaseException] = []

    def run() -> None:
        try:
            if mode == "direct":
                manager.connect()
            else:
                _ = manager.backend
        except BaseException as error:  # noqa: BLE001 - asserted below
            outcomes.append(error)

    worker = threading.Thread(target=run, daemon=True)
    worker.start()
    assert wait_entered.wait(timeout=3.0)
    manager.close()
    worker.join(timeout=3.0)

    assert not worker.is_alive()
    assert len(outcomes) == 1
    error = outcomes[0]
    assert isinstance(error, BackendConnectionError)
    assert str(error) == "Connection manager was released while connecting"
    assert backend.connect_calls == 1
    _assert_clean_error(error, _MARKER)


def test_direct_connect_reports_release_when_close_wins_after_publish(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manager = ConnectionManager(
        BackendType.REDIS, {"host": "direct-publish-close", "retry_attempts": 0}
    )
    backend = _Backend()
    monkeypatch.setattr(manager, "_create_backend", lambda: backend)
    published = threading.Event()
    release = threading.Event()

    def blocking_debug(message: str, *args: Any, **kwargs: Any) -> None:
        del args, kwargs
        if message == "Connected to %s":
            published.set()
            assert release.wait(timeout=3.0)

    monkeypatch.setattr(manager_module.logger, "debug", blocking_debug)
    outcomes: list[BaseException] = []

    def run() -> None:
        try:
            manager.connect()
        except BaseException as error:  # noqa: BLE001 - asserted below
            outcomes.append(error)

    worker = threading.Thread(target=run, daemon=True)
    worker.start()
    assert published.wait(timeout=3.0)
    manager.close()
    release.set()
    worker.join(timeout=3.0)

    assert not worker.is_alive()
    assert len(outcomes) == 1
    assert isinstance(outcomes[0], BackendConnectionError)
    assert str(outcomes[0]) == "Connection manager was released while connecting"
    assert backend.connect_calls == 1
    assert backend.disconnect_calls == 1
    assert manager._backend is None
    assert manager.is_connected() is False


def test_is_connected_reports_false_for_retired_manager() -> None:
    manager = ConnectionManager(BackendType.REDIS)
    backend = _Backend(connected=True)
    manager._backend = backend  # type: ignore[assignment]
    assert manager.is_connected() is True
    manager._retired = True
    assert manager.is_connected() is False


def test_non_retired_interrupted_backoff_keeps_attempt_tail(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manager = ConnectionManager(
        BackendType.REDIS,
        {"host": "backoff-interrupted", "retry_attempts": 2, "retry_delay": 1.0},
    )
    backend = _Backend(connect_error=OSError("temporary"))
    monkeypatch.setattr(manager, "_create_backend", lambda: backend)
    monkeypatch.setattr(
        manager_module,
        "_wait_for_retry_backoff",
        lambda _event, _delay: True,
    )
    with pytest.raises(BackendConnectionError) as exc_info:
        manager.connect()
    assert str(exc_info.value) == "Failed to connect after 1 attempt."
    assert backend.connect_calls == 1


# ---------------------------------------------------------------------------
# Stale generation / cache publication atomicity
# ---------------------------------------------------------------------------


def test_stale_detach_breaker_generation_failure_leaves_state_intact(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manager = ConnectionManager(BackendType.REDIS, {"retry_attempts": 0})
    stale = _Backend(connected=False)
    breaker = CircuitBreaker("redis-backend")
    sentinel_adapter = object()
    manager._backend = stale  # type: ignore[assignment]
    manager._breaker = breaker
    manager._breaker_configured = True
    manager._plugin_queue_backend = sentinel_adapter  # type: ignore[assignment]
    manager._plugin_queue_backend_source = (stale, breaker)  # type: ignore[assignment]
    generation = manager._connection_generation
    monkeypatch.setattr(
        breaker,
        "new_generation",
        Mock(side_effect=KeyboardInterrupt("breaker generation interrupted")),
    )

    with pytest.raises(KeyboardInterrupt):
        manager._detach_stale_backend()

    assert manager._backend is stale
    assert manager._breaker is breaker
    assert manager._connection_generation == generation
    assert manager._plugin_queue_backend is sentinel_adapter
    assert manager._plugin_queue_backend_source == (stale, breaker)
    assert stale.disconnect_calls == 0

    replacement_breaker = CircuitBreaker("replacement")
    monkeypatch.setattr(breaker, "new_generation", lambda: replacement_breaker)
    detached, detached_generation = manager._detach_stale_backend()
    assert detached is stale
    assert detached_generation == generation + 1
    assert manager._backend is None
    assert manager._breaker is replacement_breaker
    assert manager._plugin_queue_backend is None


def test_legacy_lease_adoption_restores_token_after_interrupted_remove() -> None:
    manager = ConnectionManager.get_manager(
        BackendType.REDIS, {"host": "adopt-interrupt"}
    )
    tokens = list(manager._legacy_acquires)
    assert len(tokens) == 1
    token = tokens[0]

    class _InterruptingRemoveList(list[object]):
        fail = True

        def remove(self, value: object) -> None:
            super().remove(value)
            if self.fail:
                self.fail = False
                raise KeyboardInterrupt("legacy remove interrupted")

    interrupting = _InterruptingRemoveList(manager._legacy_acquires)
    manager._legacy_acquires = interrupting
    with pytest.raises(KeyboardInterrupt, match="legacy remove interrupted"):
        ConnectionManager._adopt_latest_legacy_lease(manager)

    assert token in manager._legacy_acquires
    assert token in manager._active_acquires
    assert manager._users == 1

    manager.close()
    assert manager._retired is True
    assert manager._users == 0
    assert token not in manager._active_acquires


class _InterruptingCacheManager(ConnectionManager):
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        object.__setattr__(self, "_interrupt_target", None)
        super().__init__(*args, **kwargs)

    def __setattr__(self, name: str, value: Any) -> None:
        if name == object.__getattribute__(self, "_interrupt_target"):
            object.__setattr__(self, "_interrupt_target", None)
            raise KeyboardInterrupt(f"interrupted {name}")
        super().__setattr__(name, value)


@pytest.mark.parametrize("kind", ["set", "storage"])
def test_interface_proxy_cache_publishes_source_last(kind: str) -> None:
    manager = _InterruptingCacheManager(BackendType.REDIS, {"retry_attempts": 0})
    backend = _FullBackend(connected=True)
    breaker = CircuitBreaker(f"{kind}-generation")
    manager._backend = backend  # type: ignore[assignment]
    manager._breaker = breaker
    manager._breaker_configured = True
    attribute = "_set_backend" if kind == "set" else "_storage_backend"
    object.__setattr__(manager, "_interrupt_target", attribute)

    with pytest.raises(KeyboardInterrupt, match=f"interrupted {attribute}"):
        if kind == "set":
            manager.get_set_backend()
        else:
            manager.get_storage_backend()

    assert getattr(manager, f"_{kind}_backend_source") is None
    assert getattr(manager, f"_{kind}_backend") is None
    if kind == "set":
        proxy = manager.get_set_backend()
    else:
        proxy = manager.get_storage_backend()
    assert getattr(manager, f"_{kind}_backend") is proxy
    assert getattr(manager, f"_{kind}_backend_source") == (backend, breaker)
    assert proxy._backend is backend  # type: ignore[attr-defined]


def test_plugin_adapter_detach_clears_source_before_adapter() -> None:
    manager = _InterruptingCacheManager(BackendType.REDIS, {"retry_attempts": 0})
    adapter = object()
    source = (Mock(), None)
    manager._plugin_queue_backend = adapter  # type: ignore[assignment]
    manager._plugin_queue_backend_source = source  # type: ignore[assignment]
    original_setattr = _InterruptingCacheManager.__setattr__

    def interrupt_source_clear(_self: Any, name: str, value: Any) -> None:
        if name == "_plugin_queue_backend_source" and value is None:
            raise KeyboardInterrupt("source clear interrupted")
        original_setattr(manager, name, value)

    manager.__class__.__setattr__ = interrupt_source_clear  # type: ignore[method-assign]
    try:
        with pytest.raises(KeyboardInterrupt, match="source clear interrupted"):
            manager._detach_plugin_queue_backend_under_lock()
    finally:
        manager.__class__.__setattr__ = original_setattr  # type: ignore[method-assign]

    assert manager._plugin_queue_backend is adapter
    assert manager._plugin_queue_backend_source is source


# ---------------------------------------------------------------------------
# BaseException rollback around registry lock windows
# ---------------------------------------------------------------------------


def test_forced_disconnect_survives_interrupted_registry_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manager = ConnectionManager(BackendType.REDIS)
    backend = _Backend(connected=True)
    manager._backend = backend  # type: ignore[assignment]

    class _InterruptOnceLock:
        def __init__(self, inner: Any) -> None:
            self._inner = inner
            self._remaining = 1

        def __enter__(self) -> Any:
            if self._remaining:
                self._remaining -= 1
                raise KeyboardInterrupt("lock interrupted")
            return self._inner.__enter__()

        def __exit__(self, *exc: Any) -> Any:
            return self._inner.__exit__(*exc)

    monkeypatch.setattr(
        ConnectionManager,
        "_registry_lock",
        _InterruptOnceLock(ConnectionManager._registry_lock),
    )
    ConnectionManager._disconnect_backend_safely(manager)

    assert manager._retired is True
    assert manager._backend is None
    assert manager._retirement_complete is True
    assert manager._users == 0
    assert backend.disconnect_calls == 1


def test_registry_rollback_survives_interrupted_rollback_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original_lock = ConnectionManager._registry_lock

    class _RollbackInterruptLock:
        def __init__(self, inner: Any) -> None:
            self._inner = inner
            self.raise_next = False

        def __enter__(self) -> Any:
            if self.raise_next:
                self.raise_next = False
                raise KeyboardInterrupt("rollback lock interrupted")
            return self._inner.__enter__()

        def __exit__(self, *exc: Any) -> Any:
            return self._inner.__exit__(*exc)

    proxy = _RollbackInterruptLock(original_lock)
    monkeypatch.setattr(ConnectionManager, "_registry_lock", proxy)
    original_init = ConnectionManager.__init__
    failed = [False]

    def failing_init(self: ConnectionManager, *args: Any, **kwargs: Any) -> None:
        if not failed[0]:
            failed[0] = True
            proxy.raise_next = True
            raise RuntimeError("construction failed")
        original_init(self, *args, **kwargs)

    monkeypatch.setattr(ConnectionManager, "__init__", failing_init)
    with pytest.raises(RuntimeError, match="construction failed"):
        ConnectionManager.get_manager("redis", {"host": "rollback-lock"})

    assert ConnectionManager._manager_constructions == {}
    assert ConnectionManager._manager_construction_owners == set()
    assert ConnectionManager._managers == {}

    manager = ConnectionManager.get_manager("redis", {"host": "rollback-lock"})
    assert manager._users == 1
    manager.close()


def test_clear_registry_finishes_teardown_after_lock_exit_interrupt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manager = ConnectionManager.get_manager("redis", {"host": "clear-interrupt"})
    backend = _Backend(connected=True)
    manager._backend = backend  # type: ignore[assignment]
    original_lock = ConnectionManager._registry_lock

    class _ExitInterruptLock:
        def __init__(self, inner: Any) -> None:
            self._inner = inner
            self.armed = False
            self.fired = False

        def __enter__(self) -> Any:
            return self._inner.__enter__()

        def __exit__(self, *exc: Any) -> Any:
            result = self._inner.__exit__(*exc)
            if self.armed and not self.fired:
                self.fired = True
                raise KeyboardInterrupt("clear lock exit interrupted")
            return result

    proxy = _ExitInterruptLock(original_lock)
    monkeypatch.setattr(ConnectionManager, "_registry_lock", proxy)
    proxy.armed = True
    with pytest.raises(KeyboardInterrupt, match="clear lock exit interrupted"):
        ConnectionManager.clear_registry()

    assert ConnectionManager._managers == {}
    assert manager._retired is True
    assert manager._backend is None
    assert manager._retirement_complete is True
    assert backend.disconnect_calls == 1
