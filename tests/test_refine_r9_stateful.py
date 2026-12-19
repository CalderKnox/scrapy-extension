"""Round-9 cross-component stateful, property, and fuzz verification tests.

These complement the round-8 stateful suites with machines that compose
components whose isolated contracts are already tested:

* ``ConnectionManager`` leases/retirement + reconnect generations + the shared
  circuit breaker + monitor lifecycle callbacks;
* ``BackendScheduler`` admission through ``BackendDupeFilter`` reservations into
  a durable ``BackendQueue``, including push/serialization rollback and retry;
* deferred-ack ``BackendQueue`` delivery, scheduler response/error signal
  settlement, and broker token retry/fencing;
* batched storage + pipeline + monitor with close drain retry;
* queue snapshot persistence combined with repository GC/maintenance;
* strategy snapshot/restore across clock downtime and all strategies;
* bundled settings model validation across sources.
"""

from __future__ import annotations

import hashlib
import json
import os
from collections import OrderedDict, deque
from types import SimpleNamespace
from typing import Any

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from hypothesis.stateful import (
    RuleBasedStateMachine,
    invariant,
    precondition,
    rule,
    run_state_machine_as_test,
)
from pydantic import ValidationError
from scrapy.http import Request

from scrapy_extension.backends.base import (
    BackendType,
    QueueBackend,
    _QueuePushReceipt,
)
from scrapy_extension.backends.circuit_breaker import (
    BreakerState,
    CircuitBreakerOpenError,
)
from scrapy_extension.backends.connectors import ConnectionManager
from scrapy_extension.dupefilter.dupefilter import BackendDupeFilter
from scrapy_extension.dupefilter.filters.memory_filter import MemoryMembershipFilter
from scrapy_extension.exceptions import (
    BackendConnectionError,
    BackendError,
    ConfigurationError,
    QueueError,
    StorageBackpressureError,
)
from scrapy_extension.monitor import ScrapyStatsMonitor
from scrapy_extension.pipeline.pipeline import BackendPipeline
from scrapy_extension.queue.queue import BACKEND_ACK_TOKEN_META_KEY, BackendQueue
from scrapy_extension.queue.snapshot import SnapshotRepository
from scrapy_extension.queue.strategies.base import (
    _BoundQueueAckToken,
)
from scrapy_extension.queue.strategies.delay import DelayQueueStrategy
from scrapy_extension.queue.strategies.passthrough import PassthroughQueueStrategy
from scrapy_extension.queue.strategies.priority import PriorityQueueStrategy
from scrapy_extension.queue.strategies.ring_buffer import RingBufferQueueStrategy
from scrapy_extension.queue.strategies.round_robin import RoundRobinQueueStrategy
from scrapy_extension.queue.strategies.time_wheel import TimeWheelQueueStrategy
from scrapy_extension.schedule.scheduler import BackendScheduler
from scrapy_extension.settings import Settings
from scrapy_extension.storage.strategies.batched import BatchedStorageStrategy

_STATE_SETTINGS = settings(
    max_examples=25,
    stateful_step_count=10,
    deadline=None,
    derandomize=True,
    suppress_health_check=list(HealthCheck),
)

_HIGH_STATE_SETTINGS = settings(
    max_examples=60,
    stateful_step_count=15,
    deadline=None,
    derandomize=True,
    suppress_health_check=list(HealthCheck),
)


class _RecordingStats:
    """Minimal StatsCollector double retaining counters and gauges separately."""

    def __init__(self) -> None:
        self.counters: dict[str, int] = {}
        self.values: dict[str, int | float] = {}

    def inc_value(self, key: str, **kwargs: object) -> None:
        del kwargs
        self.counters[key] = self.counters.get(key, 0) + 1

    def set_value(self, key: str, value: int | float, **kwargs: object) -> None:
        del kwargs
        self.values[key] = value

    def count(self, key: str) -> int:
        return self.counters.get(key, 0)

    def value(self, key: str, default: int | float = 0) -> int | float:
        return self.values.get(key, default)


class _MemoryStorage:
    """In-memory StorageBackend shape used by queue snapshots."""

    def __init__(self) -> None:
        self.values: dict[str, bytes] = {}

    def store(self, key: str, data: bytes, ttl: int | None = None) -> None:
        del ttl
        self.values[key] = bytes(data)

    def retrieve(self, key: str) -> bytes | None:
        return self.values.get(key)

    def delete(self, key: str) -> bool:
        return self.values.pop(key, None) is not None

    def exists(self, key: str) -> bool:
        return key in self.values

    def ttl(self, key: str) -> int | None:
        del key
        return None

    def list_storage_keys(self, prefix: str = "", *, limit: int = 1_000) -> list[str]:
        return [key for key in self.values if key.startswith(prefix)][:limit]

    def clear_storage(self, prefix: str | None = None) -> None:
        if prefix is None:
            self.values.clear()
        else:
            for key in list(self.values):
                if key.startswith(prefix):
                    del self.values[key]


class _QueueBackendStub(QueueBackend):
    """In-memory FIFO queue backend with optional failure injection."""

    _push_is_durable = True

    def __init__(self) -> None:
        self.queues: dict[str, list[tuple[bytes, float]]] = {}
        self.fail_next_push = False
        self.push_calls = 0
        self.pop_calls = 0
        self.queue_len_calls = 0
        self.clear_calls = 0

    def push(self, queue_name: str, item: bytes, priority: float = 0.0) -> None:
        if self.fail_next_push:
            self.fail_next_push = False
            raise QueueError(
                "injected backend push failure",
                queue_name=queue_name,
                operation="push",
            )
        self.push_calls += 1
        self.queues.setdefault(queue_name, []).append((bytes(item), float(priority)))

    def pop(self, queue_name: str, timeout: float = 0.0) -> bytes | None:
        del timeout
        self.pop_calls += 1
        entries = self.queues.get(queue_name)
        if not entries:
            return None
        item, _priority = entries.pop(0)
        if not entries:
            self.queues.pop(queue_name, None)
        return item

    def queue_len(self, queue_name: str) -> int:
        self.queue_len_calls += 1
        return len(self.queues.get(queue_name, ()))

    def clear_queue(self, queue_name: str) -> None:
        self.clear_calls += 1
        self.queues.pop(queue_name, None)

    def entries(self, queue_name: str) -> list[tuple[str, float]]:
        return [
            (json.loads(item)["url"], priority)
            for item, priority in self.queues.get(queue_name, ())
        ]

    def raw_entries(self, queue_name: str) -> list[tuple[bytes, float]]:
        return list(self.queues.get(queue_name, ()))


class _QueueManagerStub:
    """ConnectionManager surface used by BackendQueue/strategies/tests."""

    backend_type = None

    def __init__(self) -> None:
        self.queue_backend = _QueueBackendStub()
        self.storage = _MemoryStorage()
        self.push_durable = True

    def get_queue_backend(self) -> _QueueBackendStub:
        return self.queue_backend

    def get_storage_backend(self) -> _MemoryStorage:
        return self.storage

    def _push_queue_with_durability(
        self,
        queue_name: str,
        item: bytes,
        priority: float = 0.0,
        *,
        require_durable: bool = False,
    ) -> _QueuePushReceipt:
        durable = self.push_durable is True
        if require_durable and not durable:
            raise QueueError(
                "selected queue route is not worker-crash durable",
                queue_name=queue_name,
                operation="push",
            )
        self.queue_backend.push(queue_name, item, priority)
        return _QueuePushReceipt(worker_crash_durable=durable)


def _url(index: int) -> str:
    return f"https://example.test/r9/{index}"


# ---------------------------------------------------------------------------
# ConnectionManager leases/reconnect + circuit breaker + monitor callbacks
# ---------------------------------------------------------------------------


class _ManagerBackend(_QueueBackendStub):
    """Queue-capable fake backend tracking connection lifecycle and probe fails."""

    def __init__(
        self,
        harness: _ManagerHarness,
        *,
        connect_ok: bool,
    ) -> None:
        super().__init__()
        self.harness = harness
        self.connect_ok = connect_ok
        self.connected = False
        self.connect_calls = 0
        self.disconnect_calls = 0
        self.disconnect_fail_next = False
        self.is_connected_calls = 0

    def connect(self) -> None:
        self.connect_calls += 1
        if not self.connect_ok:
            raise ConnectionError("injected connect failure")
        self.connected = True

    def disconnect(self) -> None:
        self.disconnect_calls += 1
        self.connected = False
        if self.disconnect_fail_next:
            self.disconnect_fail_next = False
            raise RuntimeError("injected disconnect failure")

    def is_connected(self) -> bool:
        self.is_connected_calls += 1
        return self.connected

    def ping(self) -> bool:
        return self.connected


class _LifecycleMonitor:
    """Records manager lifecycle and circuit-breaker callbacks in order."""

    def __init__(self) -> None:
        self.events: list[tuple[Any, ...]] = []

    def on_connect(self, backend_type: str) -> None:
        self.events.append(("connect", backend_type))

    def on_disconnect(self, backend_type: str, reason: object) -> None:
        del reason
        self.events.append(("disconnect", backend_type))

    def on_disconnect_result(self, backend_type: str, succeeded: bool) -> None:
        self.events.append(("disconnect_result", backend_type, succeeded))

    def on_retry(self, backend_type: str, attempt: int) -> None:
        self.events.append(("retry", backend_type, attempt))

    def on_error(self, operation: str, error: BaseException) -> None:
        del error
        self.events.append(("error", operation))

    def on_breaker_state(self, name: str, state: str) -> None:
        self.events.append(("breaker", name, state))


class _ManagerHarness:
    """Installs fake backend creation and scripted connect outcomes."""

    def __init__(self, monitor: _LifecycleMonitor) -> None:
        self.monitor = monitor
        self.connect_outcomes: deque[bool] = deque()
        self.created_backends: list[_ManagerBackend] = []

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        harness = self

        def fake_create_backend(manager: ConnectionManager) -> _ManagerBackend:
            del manager
            outcome = (
                harness.connect_outcomes.popleft() if harness.connect_outcomes else True
            )
            backend = _ManagerBackend(harness, connect_ok=outcome)
            harness.created_backends.append(backend)
            return backend

        original_init = ConnectionManager.__init__

        def patched_init(
            manager: ConnectionManager,
            backend_type: str,
            settings: dict[str, Any] | None = None,
        ) -> None:
            original_init(manager, backend_type, settings)
            manager.set_monitor(harness.monitor)  # type: ignore[arg-type]

        monkeypatch.setattr(ConnectionManager, "_create_backend", fake_create_backend)
        monkeypatch.setattr(ConnectionManager, "__init__", patched_init)


_MANAGER_SETTINGS: dict[str, Any] = {
    "host": "stateful-r9-host",
    "retry_attempts": 1,
    "retry_delay": 0,
    "__connection_manager_retry_attempts": 1,
    "__connection_manager_retry_delay": 0,
    "__connection_manager_circuit_breaker_enabled": True,
    "__connection_manager_circuit_breaker_failure_threshold": 2,
    "__connection_manager_circuit_breaker_reset_timeout": 3.0,
}


class _ManagerLifecycleMachine(RuleBasedStateMachine):
    """Model leases, reconnect generations, breaker state and monitor events."""

    def __init__(self, harness: _ManagerHarness) -> None:
        super().__init__()
        ConnectionManager.clear_registry()
        self.harness = harness
        self.harness.created_backends.clear()
        self.harness.connect_outcomes.clear()
        self.harness.monitor.events.clear()
        self.clock_now = 0.0
        self.records: list[dict[str, Any]] = []
        self.leases: list[dict[str, Any]] = []
        self.current: dict[str, Any] | None = None
        self.model_events: list[tuple[Any, ...]] = []
        self.proxies: list[dict[str, Any]] = []
        self.backends: list[dict[str, Any]] = []
        self.next_failures = 0
        self.event_label = ""

    # -- model helpers -----------------------------------------------------

    def _new_breaker_model(self) -> dict[str, Any]:
        return {"state": "closed", "failures": 0, "last": None}

    def _record_backend(
        self, created_index: int, *, connect_ok: bool
    ) -> dict[str, Any]:
        backend = self.harness.created_backends[created_index]
        entry = {
            "backend": backend,
            "connect_ok": connect_ok,
            "connect_calls": 0,
            "disconnect_calls": 0,
            "connected": False,
            "current": False,
            "retired": False,
        }
        self.backends.append(entry)
        return entry

    def _active_count(self, record: dict[str, Any]) -> int:
        lease_count = sum(
            1 for entry in self.leases if entry["rec"] is record and entry["active"]
        )
        return lease_count + len(record["legacy"])

    def _new_record(self, manager: ConnectionManager) -> dict[str, Any]:
        label = str(manager._backend_type_for_operations())
        if not self.event_label:
            self.event_label = label
        record = {
            "manager": manager,
            "legacy": [],
            "retired": False,
            "current_backend": None,
            "breaker_model": None,
            "breaker_obj": None,
        }
        self.records.append(record)
        return record

    def _retire_record(
        self,
        record: dict[str, Any],
        *,
        disconnect_fail: bool = False,
    ) -> None:
        manager = record["manager"]
        for entry in self.leases:
            if entry["rec"] is record:
                entry["active"] = False
        record["legacy"].clear()
        # Reset the live breaker generation before wiring teardown.
        breaker_model = record["breaker_model"]
        if breaker_model is not None and breaker_model["state"] != "closed":
            breaker_model["state"] = "closed"
            breaker_model["failures"] = 0
            breaker_model["last"] = None
            self.model_events.append(("breaker", manager._breaker.name, "closed"))
        elif breaker_model is not None:
            breaker_model["failures"] = 0
            breaker_model["last"] = None
        backend_entry = record["current_backend"]
        if backend_entry is not None:
            backend_entry["current"] = False
            backend_entry["retired"] = True
            backend_entry["connected"] = False
            backend_entry["disconnect_calls"] += 1
            self.model_events.append(("disconnect", self.event_label))
            self.model_events.append(
                ("disconnect_result", self.event_label, not disconnect_fail)
            )
            record["current_backend"] = None
        record["retired"] = True
        if self.current is record:
            self.current = None

    def _assert_breaker_matches(self, record: dict[str, Any]) -> None:
        model = record["breaker_model"]
        actual = record["breaker_obj"]
        if model is None:
            assert record["manager"]._breaker is None
            return
        assert actual is not None
        assert record["manager"]._breaker is actual
        assert actual.state is BreakerState(model["state"])
        assert actual.failure_count == model["failures"]
        assert actual.last_failure_time == model["last"]

    def _run_connect(self) -> None:
        record = self.current
        assert record is not None
        manager = record["manager"]
        stale_entry = record["current_backend"]
        stale = stale_entry is not None and not stale_entry["backend"].connected
        if stale_entry is not None and stale_entry["backend"].connected:
            manager.connect()
            for _ in range(20):
                # Normalize any fake probe side effects and verify no lifecycle
                # event was emitted for an already-connected manager.
                pass
            assert record["current_backend"] is stale_entry
            return
        # Precompute scripted connect outcomes consumed by _create_backend.
        if stale:
            # Stale disconnect happens before the new connection attempts.
            self.model_events.append(("disconnect", self.event_label))
            stale_entry["current"] = False
            stale_entry["retired"] = True
            stale_entry["connected"] = False
            stale_entry["disconnect_calls"] += 1
            record["current_backend"] = None
            if record["breaker_model"] is not None:
                record["breaker_model"] = self._new_breaker_model()
                record["breaker_obj"] = None

        scripted_outcomes = []
        attempts_planned = 2
        for _attempt_index in range(attempts_planned):
            outcome = True
            if self.next_failures > 0:
                self.next_failures -= 1
                outcome = False
            scripted_outcomes.append(outcome)
            # Stop planning if first success.
            if outcome:
                break
        # Place outcomes into the harness queue; parent constructor may read
        # them lazily during the actual call.
        self.harness.connect_outcomes.extend(scripted_outcomes)
        created_before = len(self.harness.created_backends)
        failure: BaseException | None = None
        try:
            manager.connect()
        except BackendConnectionError as error:
            failure = error

        created_after = len(self.harness.created_backends)
        assert created_after - created_before == len(scripted_outcomes)
        for index, outcome in enumerate(scripted_outcomes):
            entry = self._record_backend(created_before + index, connect_ok=outcome)
            entry["connect_calls"] = 1
            if not outcome:
                # Failed candidates are disconnected for cleanup; no monitor
                # event is emitted for candidate construction/cleanup.
                entry["disconnect_calls"] = 1
                entry["current"] = False
                entry["retired"] = True
                if index < len(scripted_outcomes) - 1:
                    self.model_events.append(("retry", self.event_label, 1))
            else:
                assert entry["backend"].connected is True
                entry["connected"] = True
                entry["current"] = True
                record["current_backend"] = entry
                self.model_events.append(("connect", self.event_label))
        if failure is not None:
            self.model_events.append(("error", "connect"))
            assert record["current_backend"] is None
            assert scripted_outcomes
            assert not scripted_outcomes[-1]
        else:
            assert record["current_backend"] is not None
        if record["breaker_model"] is not None:
            assert manager._breaker is not None
            record["breaker_obj"] = manager._breaker

    def _new_breaker_and_track(self, record: dict[str, Any]) -> None:
        manager = record["manager"]
        breaker = manager._breaker
        assert breaker is not None
        # Pin injected clock on the breaker (and any future generation copies it).
        breaker._time_fn = self._clock
        record["breaker_obj"] = breaker
        record["breaker_model"] = self._new_breaker_model()

    def _clock(self) -> float:
        return self.clock_now

    # -- rules -------------------------------------------------------------

    def _acquire(self, *, legacy: bool) -> None:
        if legacy:
            manager = ConnectionManager.get_manager(
                BackendType.REDIS, dict(_MANAGER_SETTINGS)
            )
            lease = None
        else:
            lease = ConnectionManager.acquire_lease(
                BackendType.REDIS, dict(_MANAGER_SETTINGS)
            )
            manager = lease.manager
        if self.current is None:
            record = self._new_record(manager)
            self.current = record
        else:
            record = self.current
            assert manager is record["manager"]
        if legacy:
            record["legacy"].append(object())
        else:
            assert lease is not None
            self.leases.append({"lease": lease, "rec": record, "active": True})

    @rule()
    def acquire_lease(self) -> None:
        self._acquire(legacy=False)

    @rule()
    def acquire_legacy(self) -> None:
        self._acquire(legacy=True)

    @precondition(lambda self: bool(self.leases))
    @rule(index=st.integers(0, 20))
    def release_lease(self, index: int) -> None:
        entry = self.leases[index % len(self.leases)]
        record = entry["rec"]
        lease = entry["lease"]
        was_active = entry["active"]
        retires = was_active and self._active_count(record) == 1
        backend_entry = record["current_backend"]
        disconnect_fail = bool(
            retires
            and backend_entry is not None
            and backend_entry["backend"].disconnect_fail_next
        )
        lease.release()
        assert lease.released is True
        if was_active:
            entry["active"] = False
            if retires:
                self._retire_record(record, disconnect_fail=disconnect_fail)

    @precondition(lambda self: self.current is not None)
    @rule()
    def close_legacy_hold(self) -> None:
        record = self.current
        assert record is not None
        consumes_legacy = bool(record["legacy"])
        retires = consumes_legacy and self._active_count(record) == 1
        backend_entry = record["current_backend"]
        disconnect_fail = bool(
            retires
            and backend_entry is not None
            and backend_entry["backend"].disconnect_fail_next
        )
        record["manager"].close()
        if consumes_legacy:
            record["legacy"].pop(0)
        if retires:
            self._retire_record(record, disconnect_fail=disconnect_fail)

    @rule(failures=st.integers(0, 2))
    def arm_connect_failures(self, failures: int) -> None:
        self.next_failures = failures

    @precondition(lambda self: self.current is not None)
    @rule()
    def connect(self) -> None:
        self._run_connect()

    @precondition(
        lambda self: (
            self.current is not None and self.current["current_backend"] is not None
        )
    )
    @rule()
    def toggle_backend_health(self) -> None:
        record = self.current
        assert record is not None
        entry = record["current_backend"]
        assert entry is not None
        entry["backend"].connected = not entry["backend"].connected
        entry["connected"] = entry["backend"].connected

    @precondition(
        lambda self: (
            self.current is not None and self.current["current_backend"] is not None
        )
    )
    @rule()
    def get_breaker_proxy(self) -> None:
        record = self.current
        assert record is not None
        manager = record["manager"]
        proxy = manager.get_queue_backend()
        if record["breaker_model"] is None:
            self._new_breaker_and_track(record)
        assert isinstance(proxy, QueueBackend)
        assert proxy._breaker is record["breaker_obj"]
        assert manager._breaker is record["breaker_obj"]
        self.proxies.append(
            {
                "proxy": proxy,
                "rec": record,
                "backend": record["current_backend"],
                "breaker": record["breaker_model"],
            }
        )

    @precondition(lambda self: bool(self.proxies))
    @rule(index=st.integers(0, 20), fail=st.booleans())
    def proxy_push(self, index: int, fail: bool) -> None:
        entry = self.proxies[index % len(self.proxies)]
        proxy = entry["proxy"]
        backend_entry = entry["backend"]
        assert backend_entry is not None
        backend = backend_entry["backend"]
        model = entry["breaker"]
        if fail:
            backend.fail_next_push = True
        admitted_state: str | None = None
        if model["state"] == "open":
            if model["last"] is not None and self.clock_now - model["last"] >= 3.0:
                model["state"] = "half_open"
                self.model_events.append(("breaker", proxy._breaker.name, "half_open"))
                admitted_state = "half_open"
            else:
                with pytest.raises(CircuitBreakerOpenError):
                    proxy.push("q", b"item", 0.0)
                assert backend.fail_next_push is fail
                return
        else:
            admitted_state = model["state"]
        assert admitted_state is not None
        if fail:
            with pytest.raises(BackendError):
                proxy.push("q", b"item", 0.0)
            assert backend.fail_next_push is False
            model["last"] = self.clock_now
            if admitted_state == "half_open":
                model["state"] = "open"
                model["failures"] = 0
                self.model_events.append(("breaker", proxy._breaker.name, "open"))
            else:
                model["failures"] += 1
                if model["failures"] >= 2:
                    model["state"] = "open"
                    self.model_events.append(("breaker", proxy._breaker.name, "open"))
            return
        assert proxy.push("q", b"item", 0.0) is None
        model["failures"] = 0
        model["last"] = None
        if admitted_state == "half_open":
            model["state"] = "closed"
            self.model_events.append(("breaker", proxy._breaker.name, "closed"))

    @rule(delta=st.integers(0, 4))
    def advance_clock(self, delta: int) -> None:
        self.clock_now += delta

    @rule()
    def arm_disconnect_failure(self) -> None:
        if self.current is not None and self.current["current_backend"] is not None:
            backend = self.current["current_backend"]["backend"]
            backend.disconnect_fail_next = True

    @invariant()
    def matches_reference_model(self) -> None:
        assert self.current is None or not self.current["retired"]
        assert len(ConnectionManager._managers) == (0 if self.current is None else 1)
        for record in self.records:
            manager = record["manager"]
            active = self._active_count(record)
            assert manager._users == active
            assert len(manager._active_acquires) == active
            assert len(manager._legacy_acquires) == len(record["legacy"])
            assert manager._retired is record["retired"]
            self._assert_breaker_matches(record)
            if record["retired"]:
                assert record["current_backend"] is None
        assert len(self.harness.created_backends) == len(self.backends)
        for entry in self.backends:
            backend = entry["backend"]
            assert backend.connect_calls == entry["connect_calls"]
            assert backend.disconnect_calls == entry["disconnect_calls"]
            assert backend.connected is entry["connected"]
            if entry["current"]:
                assert backend.disconnect_calls == 0
            else:
                assert backend.disconnect_calls == entry["disconnect_calls"]
        for entry in self.leases:
            assert entry["lease"].released is (not entry["active"])
        assert self.harness.monitor.events == self.model_events, (
            self.harness.monitor.events,
            self.model_events,
        )
        assert self.next_failures >= 0
        assert not self.harness.connect_outcomes
        for proxy_entry in self.proxies:
            model = proxy_entry["breaker"]
            actual = proxy_entry["proxy"]._breaker
            assert actual.state is BreakerState(model["state"])
            assert actual.failure_count == model["failures"]
            assert actual.last_failure_time == model["last"]


def test_connection_manager_lease_reconnect_breaker_monitor_state_machine(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ConnectionManager.clear_registry()
    monitor = _LifecycleMonitor()
    harness = _ManagerHarness(monitor)
    harness.install(monkeypatch)
    try:
        run_state_machine_as_test(
            lambda: _ManagerLifecycleMachine(harness),
            settings=_STATE_SETTINGS,
        )
    finally:
        ConnectionManager.clear_registry()


# ---------------------------------------------------------------------------
# Scheduler + BackendDupeFilter reservations + durable BackendQueue admission
# ---------------------------------------------------------------------------


class _SchedulerAdmissionMachine(RuleBasedStateMachine):
    """Model enqueue/pop/restart admission through reservation rollback/commit."""

    queue_name = "admission-queue"

    def __init__(self) -> None:
        super().__init__()
        self.manager = _QueueManagerStub()
        self.backend = self.manager.queue_backend
        self.stats = _RecordingStats()
        self.monitor = ScrapyStatsMonitor(self.stats)
        self.membership = MemoryMembershipFilter(maxsize=None)
        self.dupefilter = BackendDupeFilter(
            None,
            membership_filter=self.membership,
            owns_connection_manager=False,
            monitor=self.monitor,
        )
        self.scheduler = BackendScheduler(
            connection_manager=self.manager,
            stats=self.stats,
            dupefilter=self.dupefilter,
            owns_connection_manager=False,
        )
        self.queue = self._new_queue()
        self.scheduler._queue = self.queue
        self.old_queues: list[BackendQueue] = []
        self.markers: set[int] = set()
        self.queued: list[int] = []
        self.fail_armed = False
        self.enqueued = 0
        self.dequeued = 0
        self.hits = 0
        self.misses = 0
        self.pushes = 0
        self.push_errors = 0
        self.serialization_errors = 0
        self.pop_attempts = 0

    def _new_queue(self) -> BackendQueue:
        return BackendQueue(
            self.manager,
            self.queue_name,
            monitor=self.monitor,
        )

    def _request(
        self,
        url_index: int,
        *,
        dont_filter: bool = False,
        bad: bool = False,
    ) -> Request:
        meta = {"bad": object()} if bad else None
        return Request(
            _url(url_index),
            dont_filter=dont_filter,
            meta=meta,
        )

    @rule()
    def arm_push_failure(self) -> None:
        self.backend.fail_next_push = True
        self.fail_armed = True

    @rule(
        url_index=st.integers(0, 4),
        dont_filter=st.booleans(),
        bad=st.booleans(),
    )
    def enqueue(self, url_index: int, dont_filter: bool, bad: bool) -> None:
        reserving = not dont_filter
        seen = reserving and url_index in self.markers
        if seen:
            # Duplicate hits never reach serialization or the queue.
            request = self._request(url_index, bad=True)
            assert self.scheduler.enqueue_request(request) is False
            self.hits += 1
            assert self.backend.fail_next_push is self.fail_armed
            return
        if reserving:
            self.misses += 1
        request = self._request(
            url_index,
            dont_filter=dont_filter,
            bad=bad,
        )
        if bad:
            # Serialization rejection rolls back any reservation and returns False.
            assert self.scheduler.enqueue_request(request) is False
            self.serialization_errors += 1
            assert self.backend.fail_next_push is self.fail_armed
            return
        if self.fail_armed:
            self.fail_armed = False
            with pytest.raises(QueueError, match="not dropped"):
                self.scheduler.enqueue_request(request)
            self.push_errors += 1
            assert self.backend.fail_next_push is False
            return
        assert self.scheduler.enqueue_request(request) is True
        self.enqueued += 1
        self.pushes += 1
        self.queued.append(url_index)
        if reserving:
            self.markers.add(url_index)

    @rule()
    def pop_request(self) -> None:
        expected = self.queued.pop(0) if self.queued else None
        result = self.scheduler.next_request()
        self.pop_attempts += 1
        if expected is None:
            assert result is None
        else:
            assert result is not None
            assert result.url == _url(expected)
            self.dequeued += 1

    @rule()
    def clear_filter(self) -> None:
        self.dupefilter.clear()
        self.markers.clear()

    @rule()
    def clear_queue(self) -> None:
        self.queue.clear()
        self.queued.clear()

    @rule()
    def restart_queue(self) -> None:
        self.queue.close()
        assert self.queue._close_complete is True
        self.old_queues.append(self.queue)
        self.queue = self._new_queue()
        self.scheduler._queue = self.queue

    @invariant()
    def matches_reference_model(self) -> None:
        assert self.backend.entries(self.queue_name) == [
            (_url(index), 0.0) for index in self.queued
        ]
        assert self.backend.fail_next_push is self.fail_armed
        for index in range(5):
            fingerprint = self.dupefilter.request_fingerprint(
                Request(_url(index))
            ).encode()
            assert (fingerprint in self.membership) is (index in self.markers)
        assert len(self.membership) == len(self.markers)
        assert self.stats.count("scheduler/enqueued") == self.enqueued
        assert self.stats.count("scheduler/dequeued") == self.dequeued
        assert self.stats.count("scheduler/serialization_errors") == (
            self.serialization_errors
        )
        assert self.stats.count("scheduler/queue_error") == self.push_errors
        assert self.stats.count("dupefilter/hit_count") == self.hits
        assert self.stats.count("dupefilter/miss_count") == self.misses
        assert self.stats.count("queue/push_count") == self.pushes
        assert self.stats.count("queue/pop_attempt_count") == self.pop_attempts
        assert self.stats.count("errors/push") == (
            self.push_errors + self.serialization_errors
        )
        assert self.dupefilter._active_reservations == {}
        assert self.dupefilter._reservations_by_owner == {}
        assert self.queue._active_operations == 0
        assert self.queue._active_operation_threads == {}
        assert self.queue._close_complete is False
        for old in self.old_queues:
            assert old._close_complete is True
            assert old._active_operations == 0
            assert old._active_operation_threads == {}


def test_scheduler_dupefilter_queue_admission_state_machine() -> None:
    run_state_machine_as_test(
        _SchedulerAdmissionMachine,
        settings=_STATE_SETTINGS,
    )


# ---------------------------------------------------------------------------
# Broker deferred-ack settlement through scheduler signals
# ---------------------------------------------------------------------------


class _BrokerBackend(QueueBackend):
    """Deferred-ack backend with per-message tokens and requeue-on-nack."""

    requires_ack = True
    supports_concurrent_ack = True
    _push_is_durable = True

    def __init__(self) -> None:
        self.queues: dict[str, deque[bytes]] = {}
        self.inflight: set[str] = set()
        self.acked: list[str] = []
        self.nacked: list[str] = []
        self.pop_with_ack_calls = 0
        self._next_token = 0
        self._token_data: dict[str, tuple[str, bytes]] = {}
        self.fail_next_ack = False
        self.fail_next_nack = False
        self.fail_next_push = False

    def push(self, queue_name: str, item: bytes, priority: float = 0.0) -> None:
        del priority
        if self.fail_next_push:
            self.fail_next_push = False
            raise QueueError(
                "injected broker push failure",
                queue_name=queue_name,
                operation="push",
            )
        self.queues.setdefault(queue_name, deque()).append(bytes(item))

    def pop(self, queue_name: str, timeout: float = 0.0) -> bytes | None:
        data, _token = self.pop_with_ack(queue_name, timeout)
        return data

    def pop_with_ack(
        self,
        queue_name: str,
        timeout: float = 0.0,
    ) -> tuple[bytes | None, Any | None]:
        del timeout
        self.pop_with_ack_calls += 1
        entries = self.queues.get(queue_name)
        if not entries:
            return None, None
        data = entries.popleft()
        if not entries:
            self.queues.pop(queue_name, None)
        self._next_token += 1
        token = f"broker-token-{self._next_token}"
        self.inflight.add(token)
        self._token_data[token] = (queue_name, data)
        return data, token

    def ack(self, queue_name: str, *, token: Any | None = None) -> None:
        if self.fail_next_ack:
            self.fail_next_ack = False
            raise QueueError(
                "injected ack failure",
                queue_name=queue_name,
                operation="ack",
            )
        assert isinstance(token, str)
        assert token in self.inflight
        self.inflight.remove(token)
        self._token_data.pop(token, None)
        self.acked.append(token)

    def nack(self, queue_name: str, *, token: Any | None = None) -> None:
        if self.fail_next_nack:
            self.fail_next_nack = False
            raise QueueError(
                "injected nack failure",
                queue_name=queue_name,
                operation="nack",
            )
        assert isinstance(token, str)
        assert token in self.inflight
        self.inflight.remove(token)
        queued_name, data = self._token_data.pop(token)
        assert queued_name == queue_name
        self.nacked.append(token)
        # Requeue at the front: the delivery is redelivered on a later pop.
        self.queues.setdefault(queue_name, deque()).appendleft(data)

    def queue_len(self, queue_name: str) -> int:
        return len(self.queues.get(queue_name, ()))

    def clear_queue(self, queue_name: str) -> None:
        self.queues.pop(queue_name, None)

    def entries(self, queue_name: str) -> list[str]:
        return [json.loads(item)["url"] for item in self.queues.get(queue_name, ())]


class _BrokerAckManager:
    backend_type = None

    def __init__(self) -> None:
        self.queue_backend = _BrokerBackend()

    def get_queue_backend(self) -> _BrokerBackend:
        return self.queue_backend

    def get_storage_backend(self) -> Any:
        raise NotImplementedError("queue only")

    def _push_queue_with_durability(
        self,
        queue_name: str,
        item: bytes,
        priority: float = 0.0,
        *,
        require_durable: bool = False,
    ) -> _QueuePushReceipt:
        del require_durable
        self.queue_backend.push(queue_name, item, priority)
        return _QueuePushReceipt(worker_crash_durable=True)


@st.composite
def _delivery_index(draw: Any, machine: _BrokerAckMachine) -> int:
    del machine
    return draw(st.integers(0, 20))


class _BrokerAckMachine(RuleBasedStateMachine):
    """Pop broker deliveries and settle them via scheduler response/error signals."""

    queue_name = "broker-queue"

    def __init__(self) -> None:
        super().__init__()
        self.manager = _BrokerAckManager()
        self.backend = self.manager.queue_backend
        self.stats = _RecordingStats()
        self.monitor = ScrapyStatsMonitor(self.stats)
        self.scheduler = BackendScheduler(
            connection_manager=self.manager,
            stats=self.stats,
            owns_connection_manager=False,
        )
        self.queue = BackendQueue(
            self.manager,
            self.queue_name,
            monitor=self.monitor,
        )
        self.scheduler._queue = self.queue
        self.queued: deque[int] = deque()
        self.deliveries: list[dict[str, Any]] = []
        self.enqueued = 0
        self.dequeued = 0
        self.pop_attempts = 0
        self.ack_failures = 0
        self.nack_failures = 0
        self.acked_tokens: list[str] = []
        self.nacked_tokens: list[str] = []
        self.fail_ack_armed = False
        self.fail_nack_armed = False

    @rule(url_index=st.integers(0, 4))
    def enqueue(self, url_index: int) -> None:
        request = Request(_url(url_index))
        assert self.scheduler.enqueue_request(request) is True
        self.queued.append(url_index)
        self.enqueued += 1

    @rule()
    def pop_delivery(self) -> None:
        expected = self.queued.popleft() if self.queued else None
        result = self.scheduler.next_request()
        self.pop_attempts += 1
        if expected is None:
            assert result is None
            return
        assert result is not None
        assert result.url == _url(expected)
        token = result.meta.get(BACKEND_ACK_TOKEN_META_KEY)
        assert isinstance(token, _BoundQueueAckToken)
        assert token.state == "pending"
        raw_token = token.token
        assert isinstance(raw_token, str)
        assert raw_token in self.backend.inflight
        assert token.queue_name == self.queue_name
        self.dequeued += 1
        self.deliveries.append(
            {
                "request": result,
                "token": token,
                "raw": raw_token,
                "url_index": expected,
                "state": "pending",
            }
        )

    @rule()
    def arm_ack_failure(self) -> None:
        self.backend.fail_next_ack = True
        self.fail_ack_armed = True

    @rule()
    def arm_nack_failure(self) -> None:
        self.backend.fail_next_nack = True
        self.fail_nack_armed = True

    def _settle(self, entry: dict[str, Any], *, kind: str) -> None:
        request = entry["request"]
        token = entry["token"]
        raw = entry["raw"]
        if entry["state"] != "pending":
            # Terminal deliveries ignore later signals entirely.
            if kind == "ack":
                assert self.scheduler._on_response_received(None, request, None) is None
            else:
                response = SimpleNamespace(request=request)
                assert self.scheduler._on_spider_error(None, response, None) is None
            assert BACKEND_ACK_TOKEN_META_KEY not in request.meta
            return
        if kind == "ack":
            failed = self.backend.fail_next_ack
            assert self.scheduler._on_response_received(None, request, None) is None
            if failed:
                assert self.backend.fail_next_ack is False
                self.fail_ack_armed = False
                self.ack_failures += 1
                assert token.state == "pending"
                assert request.meta.get(BACKEND_ACK_TOKEN_META_KEY) is token
                assert raw in self.backend.inflight
                return
            self.acked_tokens.append(raw)
            entry["state"] = "acked"
            assert token.state == "acked"
            assert BACKEND_ACK_TOKEN_META_KEY not in request.meta
            assert raw not in self.backend.inflight
            return
        failed = self.backend.fail_next_nack
        response = SimpleNamespace(request=request)
        assert self.scheduler._on_spider_error(None, response, None) is None
        if failed:
            assert self.backend.fail_next_nack is False
            self.fail_nack_armed = False
            self.nack_failures += 1
            assert token.state == "pending"
            assert request.meta.get(BACKEND_ACK_TOKEN_META_KEY) is token
            assert raw in self.backend.inflight
            return
        self.nacked_tokens.append(raw)
        entry["state"] = "nacked"
        assert token.state == "nacked"
        assert BACKEND_ACK_TOKEN_META_KEY not in request.meta
        assert raw not in self.backend.inflight
        # Requeued at the front by the broker backend.
        self.queued.appendleft(entry["url_index"])

    @precondition(lambda self: bool(self.deliveries))
    @rule(index=st.integers(0, 20))
    def ack_signal(self, index: int) -> None:
        entry = self.deliveries[index % len(self.deliveries)]
        self._settle(entry, kind="ack")

    @precondition(lambda self: bool(self.deliveries))
    @rule(index=st.integers(0, 20))
    def nack_signal(self, index: int) -> None:
        entry = self.deliveries[index % len(self.deliveries)]
        self._settle(entry, kind="nack")

    @invariant()
    def matches_reference_model(self) -> None:
        assert self.backend.entries(self.queue_name) == [
            _url(index) for index in self.queued
        ]
        assert self.backend.fail_next_ack is self.fail_ack_armed
        assert self.backend.fail_next_nack is self.fail_nack_armed
        pending_tokens = {
            entry["raw"] for entry in self.deliveries if entry["state"] == "pending"
        }
        assert self.backend.inflight == pending_tokens
        assert self.backend.acked == self.acked_tokens
        assert self.backend.nacked == self.nacked_tokens
        for entry in self.deliveries:
            request = entry["request"]
            token = entry["token"]
            if entry["state"] == "pending":
                assert token.state == "pending"
                assert request.meta.get(BACKEND_ACK_TOKEN_META_KEY) is token
            else:
                assert token.state == entry["state"]
                assert BACKEND_ACK_TOKEN_META_KEY not in request.meta
        assert self.stats.count("scheduler/enqueued") == self.enqueued
        assert self.stats.count("scheduler/dequeued") == self.dequeued
        assert self.stats.count("queue/push_count") == self.enqueued
        assert self.stats.count("queue/pop_attempt_count") == self.pop_attempts
        assert self.stats.count("errors/ack") == self.ack_failures
        assert self.stats.count("errors/nack") == self.nack_failures
        assert self.stats.count("scheduler/ack_error") == self.ack_failures
        assert self.stats.count("scheduler/nack_error") == self.nack_failures
        assert self.scheduler._settlement_claims == set()
        assert self.scheduler._pending_settlements == set()
        assert self.queue._active_operations == 0
        assert self.queue._active_operation_threads == {}
        assert self.queue._close_complete is False


def test_scheduler_broker_ack_settlement_state_machine(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import scrapy_extension.schedule.scheduler as scheduler_module

    monkeypatch.setattr(scheduler_module, "reactor_is_running", lambda: False)
    run_state_machine_as_test(
        _BrokerAckMachine,
        settings=_STATE_SETTINGS,
    )


# ---------------------------------------------------------------------------
# Batched storage + pipeline + monitor lifecycle and close drain retry
# ---------------------------------------------------------------------------


class _BatchBackend:
    """Storage backend with scripted consecutive store failures."""

    def __init__(self) -> None:
        self.stored: list[tuple[str, bytes, int | None]] = []
        self.fail_remaining = 0
        self.store_attempts = 0

    def store(self, key: str, data: bytes, ttl: int | None = None) -> None:
        self.store_attempts += 1
        if self.fail_remaining > 0:
            self.fail_remaining -= 1
            raise RuntimeError("injected storage failure")
        self.stored.append((key, bytes(data), ttl))

    def decoded_values(self) -> list[dict[str, Any]]:
        return [json.loads(data) for _key, data, _ttl in self.stored]


class _BatchManager:
    def __init__(self) -> None:
        self.backend = _BatchBackend()
        self.close_calls = 0

    def get_storage_backend(self) -> _BatchBackend:
        return self.backend

    def close(self) -> None:
        self.close_calls += 1


class _BatchedPipelineCloseMachine(RuleBasedStateMachine):
    """Drive batched stores, flushes, close failures/retries and gauges."""

    threshold = 2
    max_pending = 3

    def __init__(self) -> None:
        super().__init__()
        self.manager = _BatchManager()
        self.backend = self.manager.backend
        self.stats = _RecordingStats()
        self.monitor = ScrapyStatsMonitor(self.stats)
        self.strategy = BatchedStorageStrategy(
            threshold=self.threshold,
            max_pending=self.max_pending,
            monitor=self.monitor,
        )
        self.spider = SimpleNamespace(name="r9-batched", crawler=None)
        self.pipeline = BackendPipeline(
            self.manager,
            ttl=321,
            storage_strategy=self.strategy,
            max_storage_errors=None,
            monitor=self.monitor,
        )
        self.pipeline.open_spider(self.spider)
        self.accepted_values: list[int] = []
        self.next_value = 0
        self.closed = False
        self.closing_error = False
        self.store_failures = 0

    @property
    def pending(self) -> int:
        return len(self.accepted_values) - len(self.backend.stored)

    @rule(failures=st.integers(0, 3))
    def arm_store_failures(self, failures: int) -> None:
        self.backend.fail_remaining = failures

    @rule()
    def store_item(self) -> None:
        value = self.next_value
        item = {"value": value}
        if self.closed or self.closing_error:
            with pytest.raises(RuntimeError):
                self.pipeline.process_item(item, self.spider)
            return
        if self.pending >= self.max_pending:
            with pytest.raises(StorageBackpressureError):
                self.pipeline.process_item(item, self.spider)
            return
        self.next_value += 1
        # The strategy admits the item before an automatic threshold flush.
        self.accepted_values.append(value)
        threshold_flush = (
            len(self.accepted_values) - len(self.backend.stored)
        ) >= self.threshold
        failures_before = self.backend.fail_remaining
        result = self.pipeline.process_item(item, self.spider)
        assert result is item
        if threshold_flush and failures_before > 0:
            assert self.backend.fail_remaining == failures_before - 1
            self.store_failures += 1
        elif threshold_flush:
            assert self.backend.fail_remaining == 0
        else:
            assert self.backend.fail_remaining == failures_before
        assert self.pending <= self.max_pending

    @rule()
    def flush(self) -> None:
        pending_before = self.pending
        failures_before = self.backend.fail_remaining
        try:
            self.pipeline.storage_strategy.flush()
        except Exception:
            assert pending_before > 0
            assert failures_before > 0
            assert self.backend.fail_remaining == failures_before - 1
            assert self.pending == pending_before
            return
        assert pending_before == 0 or failures_before == 0
        assert self.backend.fail_remaining == failures_before
        assert self.pending == 0

    @rule()
    def close_spider(self) -> None:
        if self.closed:
            self.pipeline.close_spider(self.spider)
            assert self.manager.close_calls == 1
            return
        pending_before = self.pending
        failures_before = self.backend.fail_remaining
        remaining_failures = failures_before
        pending_after = pending_before
        failed = False
        # The strategy close performs one drain and retries once only when the
        # first failure left an unattempted buffer tail.
        for _attempt in range(2):
            if pending_after == 0:
                break
            if remaining_failures > 0:
                remaining_failures -= 1
                failed = True
                continue
            pending_after = 0
            failed = False
        if failed:
            pending_after = pending_before
        raised = False
        try:
            self.pipeline.close_spider(self.spider)
        except Exception:
            raised = True
        if raised:
            assert pending_before > 0
            assert failed is True
            assert self.backend.fail_remaining == remaining_failures
            assert self.pending == pending_after > 0
            assert self.manager.close_calls == 0
            assert self.pipeline._closed is False
            self.closing_error = True
            return
        # Success: all accepted items are persisted and teardown is terminal.
        assert pending_after == 0
        assert self.pending == 0
        assert self.backend.fail_remaining == remaining_failures
        assert self.manager.close_calls == 1
        assert self.pipeline._closed is True
        self.closed = True
        self.closing_error = False

    @invariant()
    def matches_reference_model(self) -> None:
        assert self.backend.decoded_values() == [
            {"value": value}
            for value in self.accepted_values[: len(self.backend.stored)]
        ]
        assert len({key for key, _data, _ttl in self.backend.stored}) == len(
            self.backend.stored
        )
        assert all(ttl == 321 for _key, _data, ttl in self.backend.stored)
        assert self.pending <= self.max_pending
        assert self.strategy.pending == self.pending
        assert self.strategy._in_flight_count == 0
        assert self.stats.count("pipeline/store_count") == len(self.backend.stored)
        assert self.stats.value("pipeline/buffer_depth", 0) == self.pending
        assert self.stats.count("errors/store") == self.store_failures
        assert self.pipeline._closed is self.closed
        assert self.pipeline._active_store_count == 0
        assert self.manager.close_calls == (1 if self.closed else 0)
        assert self.pipeline._manager_released is self.closed
        if self.closing_error:
            assert self.pipeline._pending_close_error is not None
            assert self.strategy._closed is True


def test_batched_pipeline_close_retry_monitor_state_machine() -> None:
    run_state_machine_as_test(
        _BatchedPipelineCloseMachine,
        settings=_STATE_SETTINGS,
    )


# ---------------------------------------------------------------------------
# Queue snapshot persistence + repository GC/maintenance
# ---------------------------------------------------------------------------


class _QueuePersistenceMachine(RuleBasedStateMachine):
    """Restart a delayed queue across clock downtime and repository GC."""

    queue_name = "persist-queue"
    max_bytes = 4096
    chunk_bytes = 64

    def __init__(self) -> None:
        super().__init__()
        self.manager = _QueueManagerStub()
        self.backend = self.manager.queue_backend
        self.storage = self.manager.storage
        self.clock = 100.0
        self.wall = 1_000.0
        self.repository = SnapshotRepository(
            self.storage,
            max_bytes=self.max_bytes,
            chunk_bytes=self.chunk_bytes,
        )
        self.sentinel_key = "queue:snapshot:v3:0::1:other-r9"
        self.sentinel_state = b"sentinel-state-" * 8
        self.repository.commit(self.sentinel_key, self.sentinel_state)
        self.strategy = self._new_strategy()
        self.queue = self._new_queue()
        self.old_queues: list[BackendQueue] = []
        self.held: list[tuple[float, int, int, float]] = []
        self.live: deque[tuple[int, float]] = deque()
        self.next_seq = 0

    def _new_strategy(self) -> DelayQueueStrategy:
        return DelayQueueStrategy(
            self.manager,
            clock=lambda: self.clock,
            wall_clock=lambda: self.wall,
        )

    def _new_queue(self) -> BackendQueue:
        return BackendQueue(
            self.manager,
            self.queue_name,
            queue_strategy=self.strategy,
            snapshot_max_bytes=self.max_bytes,
            snapshot_chunk_bytes=self.chunk_bytes,
            depth_sample_every=1,
        )

    def _chunk_prefix(self, key: str) -> str:
        digest = hashlib.sha256(key.encode("utf-8")).hexdigest()
        return f"queue:snapshot-chunk:v2:{digest}:"

    @rule(
        url_index=st.integers(0, 4),
        delay=st.integers(0, 3),
        priority=st.integers(-1, 1),
    )
    def push(self, url_index: int, delay: int, priority: int) -> None:
        request = Request(_url(url_index), meta={"delay": delay})
        self.queue.push(request, priority=float(priority))
        if delay > 0:
            self.held.append(
                (self.clock + delay, self.next_seq, url_index, float(priority))
            )
            self.next_seq += 1
        else:
            self.live.append((url_index, float(priority)))

    @rule()
    def pop(self) -> None:
        due = sorted(
            (entry for entry in self.held if entry[0] <= self.clock),
            key=lambda entry: (entry[0], entry[1]),
        )
        for entry in due:
            self.held.remove(entry)
            self.live.append((entry[2], entry[3]))
        expected = self.live.popleft() if self.live else None
        result = self.queue.pop()
        if expected is None:
            assert result is None
        else:
            assert result is not None
            assert result.url == _url(expected[0])

    @rule(mono_delta=st.integers(0, 3), wall_delta=st.integers(-2, 4))
    def advance_clock(self, mono_delta: int, wall_delta: int) -> None:
        self.clock += mono_delta
        self.wall += wall_delta

    @rule()
    def clear(self) -> None:
        self.queue.clear()
        self.held.clear()
        self.live.clear()

    @rule(
        mode=st.sampled_from(["none", "gc", "maintenance"]),
        mono_gap=st.integers(0, 3),
        wall_gap=st.integers(0, 4),
        max_generations=st.integers(1, 3),
        max_deletions=st.integers(1, 8),
    )
    def restart_with_gc(
        self,
        mode: str,
        mono_gap: int,
        wall_gap: int,
        max_generations: int,
        max_deletions: int,
    ) -> None:
        snapshot_clock = self.clock
        snapshot_wall = self.wall
        snapshot_entries = sorted(self.held, key=lambda entry: (entry[0], entry[1]))
        expected_state = self.strategy.snapshot()
        snapshot_key = self.queue._snapshot_key()
        self.queue.close()
        assert self.queue._close_complete is True
        self.old_queues.append(self.queue)
        stored = self.repository.read(snapshot_key)
        assert stored.found is True
        assert stored.manifest is True
        assert stored.state == expected_state

        prefix = self._chunk_prefix(snapshot_key)
        chunks_before = {key for key in self.storage.values if key.startswith(prefix)}
        sentinel_chunks_before = {
            key
            for key in self.storage.values
            if key.startswith(self._chunk_prefix(self.sentinel_key))
        }
        if mode != "none":
            call = self.repository.gc if mode == "gc" else self.repository.maintenance
            deleted = call(
                snapshot_key,
                quiescent=True,
                max_generations=max_generations,
                max_deletions=max_deletions,
            )
            assert 0 <= deleted <= max_deletions
            chunks_after = {
                key for key in self.storage.values if key.startswith(prefix)
            }
            assert chunks_before - chunks_after <= chunks_before
            assert len(chunks_after) == len(chunks_before) - deleted
            # The current manifest's chunks must survive every collection pass.
            after_read = self.repository.read(snapshot_key)
            assert after_read.found is True
            assert after_read.manifest is True
            assert after_read.state == expected_state
            assert stored.generation == after_read.generation
        else:
            deleted = 0
        assert {
            key
            for key in self.storage.values
            if key.startswith(self._chunk_prefix(self.sentinel_key))
        } == sentinel_chunks_before
        sentinel = self.repository.read(self.sentinel_key)
        assert sentinel.found is True
        assert sentinel.state == self.sentinel_state

        # Simulate a process restart with monotonic/wall clock gaps.
        self.clock += mono_gap
        self.wall += wall_gap
        self.held = []
        self.strategy = self._new_strategy()
        self.queue = self._new_queue()

        downtime = max(0.0, self.wall - snapshot_wall)
        staged: list[tuple[float, float, int, int, float]] = []
        for input_order, (
            ready_at,
            _seq,
            url_index,
            priority,
        ) in enumerate(snapshot_entries):
            remaining = max(0.0, ready_at - snapshot_clock)
            new_ready = self.clock + max(0.0, remaining - downtime)
            staged.append((new_ready, remaining, input_order, url_index, priority))
        staged.sort(key=lambda entry: (entry[0], entry[1], entry[2]))
        self.held = [
            (new_ready, seq, url_index, priority)
            for seq, (new_ready, _remaining, _order, url_index, priority) in enumerate(
                staged
            )
        ]
        self.next_seq = len(self.held)

    @rule()
    def gc_requires_quiescence(self) -> None:
        snapshot_key = self.queue._snapshot_key()
        before = dict(self.storage.values)
        with pytest.raises(ValueError):
            self.repository.gc(snapshot_key)
        with pytest.raises(ValueError):
            self.repository.maintenance(snapshot_key)
        assert self.storage.values == before

    @invariant()
    def matches_reference_model(self) -> None:
        assert len(self.queue) == len(self.live) + len(self.held)
        assert self.backend.entries(self.queue_name) == [
            (_url(index), priority) for index, priority in self.live
        ]
        decoded_held = []
        for ready_at, seq, item, priority in self.strategy._holding:
            decoded_held.append((ready_at, seq, json.loads(item)["url"], priority))
        expected_held = [
            (ready_at, seq, _url(index), priority)
            for ready_at, seq, index, priority in self.held
        ]
        assert sorted(decoded_held, key=lambda entry: entry[1]) == sorted(
            expected_held, key=lambda entry: entry[1]
        )
        assert self.queue._snapshot_persistence_fenced is False
        assert self.queue._close_complete is False
        assert self.queue._active_operations == 0
        for old in self.old_queues:
            assert old._close_complete is True
            assert old._active_operations == 0
        sentinel = self.repository.read(self.sentinel_key)
        assert sentinel.found is True
        assert sentinel.state == self.sentinel_state


def test_queue_snapshot_persistence_gc_state_machine() -> None:
    run_state_machine_as_test(
        _QueuePersistenceMachine,
        settings=_STATE_SETTINGS,
    )


# ---------------------------------------------------------------------------
# Strategy snapshot/restore with clock downtime: delay vs time-wheel differential
# ---------------------------------------------------------------------------


class _StrategyDowntimeMachine(RuleBasedStateMachine):
    """Compare Delay and TimeWheel across snapshot/restore clock gaps."""

    def __init__(self) -> None:
        super().__init__()
        self.clock = 0.0
        self.wall = 100.0
        self.delay_manager = _QueueManagerStub()
        self.wheel_manager = _QueueManagerStub()
        self.delay = self._new_delay()
        self.wheel = self._new_wheel()
        # (ready_at, seq, item, priority) in model heap order
        self.held: list[tuple[float, int, bytes, float]] = []
        self.live: deque[tuple[bytes, float]] = deque()
        self.next_seq = 0
        self.next_item = 0

    def _new_delay(self) -> DelayQueueStrategy:
        return DelayQueueStrategy(
            self.delay_manager,
            clock=lambda: self.clock,
            wall_clock=lambda: self.wall,
        )

    def _new_wheel(self) -> TimeWheelQueueStrategy:
        return TimeWheelQueueStrategy(
            self.wheel_manager,
            wheel_size=4,
            ticks_per_second=1.0,
            clock=lambda: self.clock,
            wall_clock=lambda: self.wall,
        )

    @rule(
        delay=st.integers(0, 5),
        priority=st.integers(-2, 2),
        item_index=st.integers(0, 5),
    )
    def push(self, delay: int, priority: int, item_index: int) -> None:
        item = f"item-{item_index}".encode()
        self.delay.push("q", item, priority=float(priority), delay=float(delay))
        self.wheel.push("q", item, priority=float(priority), delay=float(delay))
        if delay > 0:
            self.held.append((self.clock + delay, self.next_seq, item, float(priority)))
            self.next_seq += 1
        else:
            self.live.append((item, float(priority)))

    @rule(mono_delta=st.integers(0, 4), wall_delta=st.integers(-2, 3))
    def advance_clock(self, mono_delta: int, wall_delta: int) -> None:
        self.clock += mono_delta
        self.wall += wall_delta

    @rule()
    def pop(self) -> None:
        due = sorted(
            (entry for entry in self.held if entry[0] <= self.clock),
            key=lambda entry: (entry[0], entry[1]),
        )
        for entry in due:
            self.held.remove(entry)
            self.live.append((entry[2], entry[3]))
        expected = self.live.popleft() if self.live else None
        delay_result = self.delay.pop("q")
        wheel_result = self.wheel.pop("q")
        assert delay_result == wheel_result
        if expected is None:
            assert delay_result is None
        else:
            assert delay_result == expected[0]
        assert self.delay_manager.queue_backend.raw_entries("q") == list(self.live)
        assert self.wheel_manager.queue_backend.raw_entries("q") == list(self.live)

    @rule()
    def clear(self) -> None:
        self.delay.clear("q")
        self.wheel.clear("q")
        self.held.clear()
        self.live.clear()

    @rule(
        mono_shift=st.integers(-10, 12),
        wall_shift=st.integers(-5, 8),
    )
    def snapshot_restore_with_downtime(self, mono_shift: int, wall_shift: int) -> None:
        snapshot_clock = self.clock
        snapshot_wall = self.wall
        expected_state = (self.delay.snapshot(), self.wheel.snapshot())
        if not self.held:
            assert expected_state == (None, None)
        else:
            assert expected_state[0] is not None
            assert expected_state[1] is not None
        # Simulate a restart with a fresh monotonic base and wall-clock gap
        # (including a backward wall jump -> zero downtime).
        self.clock += mono_shift
        self.wall += wall_shift
        self.delay = self._new_delay()
        self.wheel = self._new_wheel()
        self.delay.restore(expected_state[0])
        self.wheel.restore(expected_state[1])
        downtime = max(0.0, self.wall - snapshot_wall)
        staged: list[tuple[float, float, int, int, bytes, float]] = []
        for input_order, (
            ready_at,
            seq,
            item,
            priority,
        ) in enumerate(sorted(self.held, key=lambda entry: (entry[0], entry[1]))):
            remaining = max(0.0, ready_at - snapshot_clock)
            new_ready = self.clock + max(0.0, remaining - downtime)
            staged.append((new_ready, ready_at, seq, input_order, item, priority))
        staged.sort(key=lambda entry: (entry[0], entry[1], entry[2], entry[3]))
        self.held = [
            (new_ready, new_seq, item, priority)
            for new_seq, (
                new_ready,
                _old_ready,
                _old_seq,
                _order,
                item,
                priority,
            ) in enumerate(staged)
        ]
        self.next_seq = len(self.held)

    @invariant()
    def matches_reference_model(self) -> None:
        assert self.delay.queue_len("q") == len(self.live) + len(self.held)
        assert self.wheel.queue_len("q") == len(self.live) + len(self.held)
        expected_live = list(self.live)
        assert self.delay_manager.queue_backend.raw_entries("q") == expected_live
        assert self.wheel_manager.queue_backend.raw_entries("q") == expected_live
        assert self.delay_manager.push_durable is True
        assert self.wheel_manager.push_durable is True


def test_strategy_snapshot_restore_clock_downtime_state_machine() -> None:
    run_state_machine_as_test(
        _StrategyDowntimeMachine,
        settings=_STATE_SETTINGS,
    )


# ---------------------------------------------------------------------------
# All strategies snapshot/restore round-trip (in-memory and backend delegating)
# ---------------------------------------------------------------------------


class _StatelessStrategySnapshotMachine(RuleBasedStateMachine):
    """Snapshot/restore portability for round-robin, ring-buffer and passthrough."""

    def __init__(self) -> None:
        super().__init__()
        self.manager = _QueueManagerStub()
        self.backend = self.manager.queue_backend
        self.round_robin = RoundRobinQueueStrategy(self.manager)
        self.ring = RingBufferQueueStrategy(
            self.manager, capacity=3, full_policy="drop_oldest"
        )
        self.priority = PriorityQueueStrategy(self.manager, levels=3)
        self.passthrough = PassthroughQueueStrategy(self.manager)
        self.sources: OrderedDict[str, deque[bytes]] = OrderedDict()
        self.ring_items: deque[bytes] = deque()
        self.ring_dropped = 0
        self.priority_items = {0: deque(), 1: deque(), 2: deque()}
        self.passthrough_items: deque[tuple[bytes, float]] = deque()

    @rule(
        item_index=st.integers(0, 4),
        source=st.sampled_from(["a", "b", "c"]),
        priority=st.integers(-2, 2),
    )
    def push_all(self, item_index: int, source: str, priority: int) -> None:
        item = f"round9-{item_index}".encode()
        self.round_robin.push("q", item, source=source)
        self.sources.setdefault(source, deque()).append(item)

        self.ring.push("q", item)
        if len(self.ring_items) >= 3:
            self.ring_items.popleft()
            self.ring_dropped += 1
        self.ring_items.append(item)

        self.priority.push("q", item, priority=priority)
        level = min(2, max(0, 1 - priority))
        self.priority_items[level].append(item)

        self.passthrough.push("q", item, priority=float(priority))
        self.passthrough_items.append((item, float(priority)))

    @rule()
    def pop_all(self) -> None:
        if self.sources:
            source = next(iter(self.sources))
            expected_rr = self.sources[source].popleft()
            if self.sources[source]:
                self.sources.move_to_end(source)
            else:
                del self.sources[source]
        else:
            expected_rr = None
        assert self.round_robin.pop("q") == expected_rr

        expected_ring = self.ring_items.popleft() if self.ring_items else None
        assert self.ring.pop("q") == expected_ring

        expected_priority = None
        for level in range(3):
            bucket = self.priority_items[level]
            if bucket:
                expected_priority = bucket.popleft()
                break
        assert self.priority.pop("q") == expected_priority

        expected_pass, _expected_prio = (
            self.passthrough_items.popleft() if self.passthrough_items else (None, None)
        )
        assert self.passthrough.pop("q") == expected_pass
        assert self.backend.raw_entries("q") == list(self.passthrough_items)

    @rule()
    def snapshot_restore(self) -> None:
        rr_state = self.round_robin.snapshot()
        ring_state = self.ring.snapshot()
        assert self.priority.snapshot() is None
        assert self.passthrough.snapshot() is None

        self.round_robin = RoundRobinQueueStrategy(self.manager)
        self.round_robin.restore(rr_state)
        self.ring = RingBufferQueueStrategy(
            self.manager, capacity=3, full_policy="drop_oldest"
        )
        self.ring.restore(ring_state)
        self.priority = PriorityQueueStrategy(self.manager, levels=3)
        self.priority.restore(b"ignored")
        self.passthrough = PassthroughQueueStrategy(self.manager)
        self.passthrough.restore(b"ignored")

    @rule()
    def clear_all(self) -> None:
        self.round_robin.clear("q")
        self.ring.clear("q")
        self.priority.clear("q")
        self.passthrough.clear("q")
        self.sources.clear()
        self.ring_items.clear()
        self.priority_items = {0: deque(), 1: deque(), 2: deque()}
        self.passthrough_items.clear()

    @invariant()
    def matches_reference_model(self) -> None:
        assert self.round_robin.queue_len("q") == sum(
            len(items) for items in self.sources.values()
        )
        assert self.ring.queue_len("q") == len(self.ring_items)
        assert self.ring._dropped == self.ring_dropped
        assert self.priority.queue_len("q") == sum(
            len(bucket) for bucket in self.priority_items.values()
        )
        assert self.passthrough.queue_len("q") == len(self.passthrough_items)
        assert self.backend.raw_entries("q") == list(self.passthrough_items)


def test_all_strategies_snapshot_restore_state_machine() -> None:
    run_state_machine_as_test(
        _StatelessStrategySnapshotMachine,
        settings=_STATE_SETTINGS,
    )


# ---------------------------------------------------------------------------
# Settings model validation across simultaneous sources and precedence
# ---------------------------------------------------------------------------


_SOURCE_NAMES = ("init", "env", "dotenv", "secrets")

_FIELD_SPECS: tuple[tuple[str, str, Any, Any, str, str, Any], ...] = (
    ("retry_attempts", "SCRAPY_RETRY_ATTEMPTS", 7, "7", "7", "07", 7),
    ("retry_delay", "SCRAPY_RETRY_DELAY", 2.5, "2.5", "2.5", "2.5 ", 2.5),
    ("dedup_strict", "SCRAPY_DEDUP_STRICT", True, "true", "TrUe", "yes", True),
)
_FIELD_DEFAULTS_R9: dict[str, Any] = {
    "retry_attempts": 3,
    "retry_delay": 1.0,
    "dedup_strict": False,
}


@st.composite
def _source_tokens(draw: Any) -> dict[str, str]:
    tokens: dict[str, str] = {}
    for source in _SOURCE_NAMES:
        tokens[source] = draw(st.sampled_from(("absent", "valid", "invalid")))
    return tokens


def _source_values_for_field(
    tokens_by_field: dict[str, dict[str, str]],
) -> tuple[dict[str, Any], dict[str, str], str, dict[str, Any], dict[str, bool]]:
    init_kwargs: dict[str, Any] = {}
    env_values: dict[str, str] = {}
    dotenv_lines: list[str] = []
    secrets_values: dict[str, str] = {}
    expected: dict[str, Any] = {}
    invalid_fields: dict[str, bool] = {}
    for (
        field_name,
        env_name,
        init_valid,
        init_invalid,
        env_valid,
        env_invalid,
        expected_value,
    ) in _FIELD_SPECS:
        tokens = tokens_by_field[field_name]
        for source in _SOURCE_NAMES:
            token = tokens[source]
            if token == "absent":
                continue
            if source == "init":
                init_kwargs[field_name] = (
                    init_valid if token == "valid" else init_invalid
                )
            elif source == "env":
                env_values[env_name] = env_valid if token == "valid" else env_invalid
            elif source == "dotenv":
                dotenv_lines.append(
                    f"{env_name}={env_valid if token == 'valid' else env_invalid}"
                )
            else:
                secrets_values[env_name] = (
                    env_valid if token == "valid" else env_invalid
                )
        chosen: str | None = None
        for source in _SOURCE_NAMES:
            token = tokens[source]
            if token != "absent":
                chosen = token
                break
        if chosen is None:
            expected[field_name] = _FIELD_DEFAULTS_R9[field_name]
            invalid_fields[field_name] = False
        elif chosen == "valid":
            expected[field_name] = expected_value
            invalid_fields[field_name] = False
        else:
            invalid_fields[field_name] = True
    return (
        init_kwargs,
        env_values,
        "\n".join(dotenv_lines),
        expected,
        invalid_fields,
    )


@settings(
    max_examples=40,
    deadline=None,
    derandomize=True,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
@given(
    tokens=st.fixed_dictionaries(
        {
            "retry_attempts": _source_tokens(),
            "retry_delay": _source_tokens(),
            "dedup_strict": _source_tokens(),
        }
    )
)
def test_settings_multi_source_precedence_and_shadowing(
    tokens: dict[str, dict[str, str]],
    tmp_path: Any,
) -> None:
    """init > env > dotenv > secrets, ignoring shadowed lower invalid values."""
    init_kwargs, env_values, dotenv_text, expected, invalid_fields = (
        _source_values_for_field(tokens)
    )
    # Secrets files use the environment-variable names (matching the model's
    # file source naming) and are written with the same tokens as dotenv.
    secrets_values: dict[str, str] = {}
    for field_name, env_name, _iv, _ii, env_valid, env_invalid, _ev in _FIELD_SPECS:
        token = tokens[field_name]["secrets"]
        if token != "absent":
            secrets_values[env_name] = env_valid if token == "valid" else env_invalid
    dotenv_path = tmp_path / "settings.env"
    dotenv_path.write_text(
        dotenv_text + ("\n" if dotenv_text else ""), encoding="utf-8"
    )
    secrets_dir = tmp_path / "secrets"
    if secrets_dir.exists():
        for child in secrets_dir.iterdir():
            child.unlink()
    else:
        secrets_dir.mkdir()
    for key, value in secrets_values.items():
        (secrets_dir / key).write_text(value, encoding="utf-8")

    saved = {
        key: value
        for key, value in os.environ.items()
        if key.upper().startswith("SCRAPY_")
    }
    for key in list(saved):
        del os.environ[key]
    os.environ.update(env_values)
    try:
        should_fail = any(invalid_fields.values())
        if should_fail:
            with pytest.raises((ConfigurationError, ValidationError)):
                Settings(
                    _env_file=dotenv_path,
                    _secrets_dir=secrets_dir,
                    **init_kwargs,
                )
            return
        model = Settings(
            _env_file=dotenv_path,
            _secrets_dir=secrets_dir,
            **init_kwargs,
        )
        for field_name, _env_name, *_rest in _FIELD_SPECS:
            assert getattr(model, field_name) == expected[field_name]
    finally:
        for key in list(os.environ):
            if key.upper().startswith("SCRAPY_"):
                del os.environ[key]
        os.environ.update(saved)


# ---------------------------------------------------------------------------
# Confirmed defects (minimal repros, xfail until source is fixed)
# ---------------------------------------------------------------------------


def test_ring_buffer_pop_rolls_back_interrupted_removal() -> None:
    class _EffectThenInterruptDeque(deque):
        armed = False

        def popleft(self) -> bytes:
            item = super().popleft()
            if type(self).armed:
                raise KeyboardInterrupt("interrupted after head removal")
            return item

    manager = _QueueManagerStub()
    strategy = RingBufferQueueStrategy(manager, capacity=2)
    strategy.push("q", b"first")
    strategy._buffer = _EffectThenInterruptDeque(strategy._buffer)
    _EffectThenInterruptDeque.armed = True

    with pytest.raises(KeyboardInterrupt, match="interrupted after head removal"):
        strategy.pop("q")

    _EffectThenInterruptDeque.armed = False
    assert strategy.queue_len("q") == 1
    assert strategy.pop("q") == b"first"


def test_atomic_pop_monitor_control_exception_preserves_delivery() -> None:
    from scrapy_extension.monitor import Monitor

    class _ControlRaisingMonitor(Monitor):
        def on_pop(self, queue_name: str) -> None:
            del queue_name
            raise KeyboardInterrupt("monitor interrupted")

    manager = _QueueManagerStub()
    queue = BackendQueue(
        manager,
        "q",
        monitor=_ControlRaisingMonitor(),
    )
    queue.push(Request(_url(1)))

    with pytest.raises(KeyboardInterrupt, match="monitor interrupted"):
        queue.pop()

    assert manager.queue_backend.entries("q") == [(_url(1), 0.0)]


def test_atomic_pop_preserves_delivery_when_identity_unavailable() -> None:
    class _UnavailableSpider:
        @property
        def name(self) -> str:
            raise RuntimeError("spider name unavailable")

    manager = _BrokerAckManager()
    manager.queue_backend = _QueueBackendStub()
    backend = manager.queue_backend
    producer = BackendQueue(
        manager,
        "identity-queue",
        spider=SimpleNamespace(name="owner-spider"),  # type: ignore[arg-type]
        project_name="project",
    )
    producer.push(Request(_url(3)))
    consumer = BackendQueue(
        manager,
        "identity-queue",
        spider=_UnavailableSpider(),  # type: ignore[arg-type]
        project_name="project",
    )

    with pytest.raises(QueueError, match="identity is unavailable"):
        consumer.pop()

    assert backend.entries("identity-queue") == [(_url(3), 0.0)]


def test_foreign_envelope_repush_failure_does_not_lose_atomic_delivery() -> None:
    manager = _BrokerAckManager()
    manager.queue_backend = _QueueBackendStub()
    backend = manager.queue_backend
    producer = BackendQueue(
        manager,
        "foreign-queue",
        spider=SimpleNamespace(name="other-spider"),  # type: ignore[arg-type]
        project_name="project",
    )
    producer.push(Request(_url(4)))
    consumer = BackendQueue(
        manager,
        "foreign-queue",
        spider=SimpleNamespace(name="my-spider"),  # type: ignore[arg-type]
        project_name="project",
    )
    backend.fail_next_push = True

    with pytest.raises(QueueError, match="Unable to return a foreign"):
        consumer.pop()

    assert backend.entries("foreign-queue") == [(_url(4), 0.0)]
