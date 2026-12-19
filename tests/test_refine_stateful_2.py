"""Stateful Hypothesis tests for lifecycle and integration invariants.

These machines complement ``test_refine_stateful.py`` by modeling stateful
contracts that were not yet exercised: acquire-specific connection-manager
leases, pipeline lifecycle/admissions, queue operation leases and ack-token
settlement, circuit-breaker proxy forwarding, and settings source precedence
with scalar normalization/redaction.  Each machine drives the real
implementation and asserts documented invariants against a small Python
reference model.
"""

from __future__ import annotations

import math
import os
import threading
import time
import traceback
from collections import deque
from types import SimpleNamespace
from typing import Any

import pytest
from hypothesis import HealthCheck, settings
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
from twisted.internet.defer import Deferred
from twisted.python.failure import Failure

import scrapy_extension.pipeline.pipeline as pipeline_module
from scrapy_extension.backends.base import BackendType, QueueBackend
from scrapy_extension.backends.circuit_breaker import (
    BreakerState,
    CircuitBreaker,
    CircuitBreakerOpenError,
    wrap_queue_backend,
)
from scrapy_extension.backends.connectors import ConnectionManager
from scrapy_extension.exceptions import (
    BackendError,
    ConfigurationError,
    QueueError,
)
from scrapy_extension.pipeline.pipeline import BackendPipeline
from scrapy_extension.queue.queue import BackendQueue
from scrapy_extension.settings import KafkaSettings, RedisSettings, Settings
from scrapy_extension.storage.strategies import StorageStrategy
from tests._package_frames import is_package_frame

_STATE_SETTINGS = settings(
    max_examples=70,
    stateful_step_count=12,
    deadline=None,
    derandomize=True,
    suppress_health_check=list(HealthCheck),
)

_SETTINGS_STATE_SETTINGS = settings(
    max_examples=45,
    stateful_step_count=10,
    deadline=None,
    derandomize=True,
    suppress_health_check=list(HealthCheck),
)


# ---------------------------------------------------------------------------
# ConnectionManager leases: acquire / reuse / refcount / retirement / clear
# ---------------------------------------------------------------------------


class _ManagerFakeBackend:
    def __init__(self) -> None:
        self.connect_calls = 0
        self.disconnect_calls = 0
        self.connected = False

    def connect(self) -> None:
        self.connect_calls += 1
        self.connected = True

    def disconnect(self) -> None:
        self.disconnect_calls += 1
        self.connected = False

    def is_connected(self) -> bool:
        return self.connected


class _ManagerHarness:
    """Fake backend factory plus a one-shot construction gate for single-flight."""

    def __init__(self) -> None:
        self.construction_count = 0
        self.created_backends: list[_ManagerFakeBackend] = []
        self.block_next_construction = False
        self.entered = threading.Event()
        self.release = threading.Event()

    def reset(self) -> None:
        self.construction_count = 0
        self.created_backends.clear()
        self.block_next_construction = False
        self.entered.clear()
        self.release.clear()

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        harness = self
        original_init = ConnectionManager.__init__

        def patched_init(
            manager: ConnectionManager,
            backend_type: str,
            settings: dict[str, Any] | None = None,
        ) -> None:
            harness.construction_count += 1
            if harness.block_next_construction:
                harness.block_next_construction = False
                harness.entered.set()
                if not harness.release.wait(timeout=5.0):
                    raise TimeoutError("single-flight test gate timed out")
            original_init(manager, backend_type, settings)

        def fake_create_backend(manager: ConnectionManager) -> _ManagerFakeBackend:
            del manager
            backend = _ManagerFakeBackend()
            harness.created_backends.append(backend)
            return backend

        monkeypatch.setattr(ConnectionManager, "__init__", patched_init)
        monkeypatch.setattr(ConnectionManager, "_create_backend", fake_create_backend)


_LEASE_SETTINGS = {"host": "stateful-leases"}


class _ManagerLeaseMachine(RuleBasedStateMachine):
    def __init__(self, harness: _ManagerHarness) -> None:
        super().__init__()
        ConnectionManager.clear_registry()
        harness.reset()
        self.harness = harness
        self.records: list[dict[str, Any]] = []
        self.leases: list[dict[str, Any]] = []
        self.current: dict[str, Any] | None = None
        self.single_flight_tested = False

    def _new_record(self, manager: ConnectionManager) -> dict[str, Any]:
        record = {"manager": manager, "backend": None, "retired": False, "legacy": []}
        self.records.append(record)
        return record

    def _active_count(self, record: dict[str, Any]) -> int:
        lease_count = sum(
            1 for entry in self.leases if entry["rec"] is record and entry["active"]
        )
        return lease_count + len(record["legacy"])

    def _retire(self, record: dict[str, Any]) -> None:
        for entry in self.leases:
            if entry["rec"] is record:
                entry["active"] = False
        record["legacy"].clear()
        record["retired"] = True
        if self.current is record:
            self.current = None

    def _acquire(self, *, legacy: bool) -> None:
        before = self.harness.construction_count
        lease = None
        if legacy:
            manager = ConnectionManager.get_manager(
                BackendType.REDIS, dict(_LEASE_SETTINGS)
            )
        else:
            lease = ConnectionManager.acquire_lease(
                BackendType.REDIS, dict(_LEASE_SETTINGS)
            )
            manager = lease.manager
        if self.current is None:
            assert self.harness.construction_count == before + 1
            record = self._new_record(manager)
            self.current = record
        else:
            record = self.current
            assert manager is record["manager"]
            assert self.harness.construction_count == before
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

    @precondition(lambda self: self.current is not None)
    @rule()
    def connect_current_manager(self) -> None:
        assert self.current is not None
        if self.current["backend"] is not None:
            return
        manager = self.current["manager"]
        manager.connect()
        backend = manager._backend
        assert isinstance(backend, _ManagerFakeBackend)
        assert backend.is_connected()
        assert backend in self.harness.created_backends
        self.current["backend"] = backend

    @rule()
    def single_flight_acquire(self) -> None:
        if self.current is not None or self.single_flight_tested:
            return
        self.single_flight_tested = True
        before_count = self.harness.construction_count
        self.harness.entered.clear()
        self.harness.release.clear()
        self.harness.block_next_construction = True
        results: list[Any] = []
        errors: list[BaseException] = []

        def acquire() -> None:
            try:
                results.append(
                    ConnectionManager.acquire_lease(
                        BackendType.REDIS, dict(_LEASE_SETTINGS)
                    )
                )
            except BaseException as exc:  # noqa: BLE001 - asserted below
                errors.append(exc)

        first = threading.Thread(target=acquire, name="stateful-sf-first")
        second: threading.Thread | None = None
        saw_waiter = False
        try:
            first.start()
            assert self.harness.entered.wait(timeout=2.0)
            second = threading.Thread(target=acquire, name="stateful-sf-second")
            second.start()
            deadline = time.monotonic() + 1.0
            while time.monotonic() < deadline:
                attempts = list(ConnectionManager._manager_constructions.values())
                if any(attempt.waiters >= 1 for attempt in attempts):
                    saw_waiter = True
                    break
                time.sleep(0.001)
        finally:
            self.harness.release.set()
            first.join(timeout=2.0)
            if second is not None:
                second.join(timeout=2.0)
            self.harness.block_next_construction = False
        assert not first.is_alive()
        assert second is not None
        assert not second.is_alive()
        assert saw_waiter, "second acquire did not wait on the construction gate"
        assert errors == []
        assert len(results) == 2
        lease_a, lease_b = results
        assert lease_a.manager is lease_b.manager
        assert self.harness.construction_count == before_count + 1
        record = self._new_record(lease_a.manager)
        self.current = record
        self.leases.append({"lease": lease_a, "rec": record, "active": True})
        self.leases.append({"lease": lease_b, "rec": record, "active": True})

    @precondition(lambda self: bool(self.leases))
    @rule(index=st.integers(0, 20))
    def release_lease(self, index: int) -> None:
        entry = self.leases[index % len(self.leases)]
        record = entry["rec"]
        lease = entry["lease"]
        was_active = entry["active"]
        lease.release()
        assert lease.released is True
        if was_active:
            entry["active"] = False
            if self._active_count(record) == 0:
                self._retire(record)
        else:
            assert entry["active"] is False

    @precondition(lambda self: self.current is not None)
    @rule()
    def close_legacy_hold(self) -> None:
        record = self.current
        assert record is not None
        record["manager"].close()
        if record["legacy"]:
            record["legacy"].pop(0)
        if self._active_count(record) == 0:
            self._retire(record)

    @rule()
    def clear_registry(self) -> None:
        ConnectionManager.clear_registry()
        for record in self.records:
            if not record["retired"]:
                self._retire(record)
        self.current = None

    @invariant()
    def matches_reference_model(self) -> None:
        assert self.harness.construction_count == len(self.records)
        assert len(ConnectionManager._managers) == (0 if self.current is None else 1)
        for record in self.records:
            manager = record["manager"]
            active = self._active_count(record)
            assert manager._users == active
            assert len(manager._active_acquires) == active
            assert len(manager._legacy_acquires) == len(record["legacy"])
            assert manager._retired is record["retired"]
            if record["retired"]:
                assert manager._retirement_complete is True
                assert (
                    ConnectionManager._managers.get(manager._registry_token)
                    is not manager
                )
            else:
                assert (
                    ConnectionManager._managers.get(manager._registry_token) is manager
                )
            backend = record["backend"]
            if backend is not None:
                expected_disconnects = 1 if record["retired"] else 0
                assert backend.disconnect_calls == expected_disconnects
        for entry in self.leases:
            assert entry["lease"].released is (not entry["active"])
        if self.current is None:
            assert all(record["retired"] for record in self.records)
            assert all(self._active_count(record) == 0 for record in self.records)
        else:
            assert not self.current["retired"]
            assert self._active_count(self.current) >= 1
        assert not ConnectionManager._pending_release_leases
        assert not ConnectionManager._pending_release_managers


@pytest.fixture
def manager_harness(monkeypatch: pytest.MonkeyPatch):
    ConnectionManager.clear_registry()
    harness = _ManagerHarness()
    harness.install(monkeypatch)
    yield harness
    ConnectionManager.clear_registry()


def test_connection_manager_lease_state_machine(
    manager_harness: _ManagerHarness,
) -> None:
    run_state_machine_as_test(
        lambda: _ManagerLeaseMachine(manager_harness),
        settings=_STATE_SETTINGS,
    )


# ---------------------------------------------------------------------------
# Pipeline lifecycle: sync open/process/close, retry, re-entrant close
# ---------------------------------------------------------------------------


class _PipelineFakeBackend:
    def __init__(self) -> None:
        self.stored: dict[str, bytes] = {}
        self.fail_next_store = False
        self.on_store: Any = None

    def store(self, key: str, data: bytes, ttl: int | None = None) -> None:
        del ttl
        if self.fail_next_store:
            self.fail_next_store = False
            raise RuntimeError("injected store failure")
        callback = self.on_store
        if callback is not None:
            self.on_store = None
            callback()
        self.stored[key] = data


class _PipelineFakeStrategy(StorageStrategy):
    def __init__(self) -> None:
        self.open_calls = 0
        self.close_calls = 0
        self.fail_close_next = False

    def open(self) -> None:
        self.open_calls += 1

    def store(
        self,
        storage_backend: Any,
        key: str,
        value: bytes,
        ttl: int | None = None,
    ) -> None:
        storage_backend.store(key, value, ttl=ttl)

    def flush(self) -> None:
        return None

    def close(self) -> None:
        self.close_calls += 1
        if self.fail_close_next:
            self.fail_close_next = False
            raise RuntimeError("injected close failure")


class _PipelineFakeManager:
    def __init__(self) -> None:
        self.backend = _PipelineFakeBackend()
        self.close_calls = 0
        self.fail_next_get_storage = False

    def get_storage_backend(self) -> _PipelineFakeBackend:
        if self.fail_next_get_storage:
            self.fail_next_get_storage = False
            raise RuntimeError("injected manager failure")
        return self.backend

    def close(self) -> None:
        self.close_calls += 1


class _PipelineFakeLease:
    def __init__(self) -> None:
        self.release_calls = 0

    def release(self) -> None:
        self.release_calls += 1


class _SyncPipelineMachine(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        self.manager = _PipelineFakeManager()
        self.backend = self.manager.backend
        self.strategy = _PipelineFakeStrategy()
        self.spider = SimpleNamespace(name="stateful-sync-spider", crawler=None)
        self.pipeline = BackendPipeline(
            self.manager,
            storage_strategy=self.strategy,
            max_storage_errors=None,
            owns_connection_manager=True,
        )
        self.opened = False
        self.closed = False
        self.closing = False
        self.pending_error = False
        self.stored_count = 0
        self.strategy_open_calls = 0
        self.strategy_close_calls = 0
        self.manager_close_calls = 0

    @rule()
    def open_spider(self) -> None:
        if self.closed:
            with pytest.raises(RuntimeError):
                self.pipeline.open_spider(self.spider)
            return
        if self.pending_error:
            with pytest.raises(RuntimeError):
                self.pipeline.open_spider(self.spider)
            return
        self.pipeline.open_spider(self.spider)
        if self.opened:
            assert self.strategy.open_calls == self.strategy_open_calls
        else:
            self.opened = True
            self.strategy_open_calls += 1
            assert self.strategy.open_calls == self.strategy_open_calls

    @precondition(
        lambda self: self.opened or self.closed or self.pending_error or self.closing
    )
    @rule(item_index=st.integers(0, 4), fail=st.booleans())
    def process_item(self, item_index: int, fail: bool) -> None:
        item = {"index": item_index}
        if self.closed or self.pending_error or self.closing:
            with pytest.raises(RuntimeError):
                self.pipeline.process_item(item, self.spider)
            return
        self.backend.fail_next_store = fail
        result = self.pipeline.process_item(item, self.spider)
        assert result is item
        assert self.backend.fail_next_store is False
        if not fail:
            self.stored_count += 1
        assert len(self.backend.stored) == self.stored_count

    @precondition(
        lambda self: (
            not self.opened
            and not self.closed
            and not self.closing
            and not self.pending_error
        )
    )
    @rule()
    def open_spider_fails_and_releases_manager(self) -> None:
        self.manager.fail_next_get_storage = True
        with pytest.raises(RuntimeError, match="injected manager failure"):
            self.pipeline.open_spider(self.spider)
        assert self.manager.fail_next_get_storage is False
        self.strategy_open_calls += 1
        self.strategy_close_calls += 1
        self.manager_close_calls += 1
        self.opened = False
        self.closed = True
        self.closing = False
        self.pending_error = False

    @rule(arm_failure=st.booleans())
    def close_spider(self, arm_failure: bool) -> None:
        if self.closed:
            self.pipeline.close_spider(self.spider)
            assert self.manager.close_calls == self.manager_close_calls
            assert self.strategy.close_calls == self.strategy_close_calls
            return
        self.strategy.fail_close_next = arm_failure
        if arm_failure:
            with pytest.raises(RuntimeError, match="injected close failure"):
                self.pipeline.close_spider(self.spider)
            self.strategy_close_calls += 1
            self.closing = True
            self.pending_error = True
            assert self.strategy.fail_close_next is False
            assert self.manager.close_calls == self.manager_close_calls
            assert not self.pipeline._closed
        else:
            self.pipeline.close_spider(self.spider)
            self.strategy_close_calls += 1
            self.manager_close_calls += 1
            self.opened = False
            self.closed = True
            self.closing = False
            self.pending_error = False
            assert self.manager.close_calls == self.manager_close_calls

    @precondition(
        lambda self: (
            self.opened
            and not self.closed
            and not self.closing
            and not self.pending_error
        )
    )
    @rule(item_index=st.integers(0, 4))
    def reentrant_close_during_store(self, item_index: int) -> None:
        item = {"index": item_index}

        def close_now() -> None:
            self.pipeline.close_spider(self.spider)

        self.backend.on_store = close_now
        result = self.pipeline.process_item(item, self.spider)
        assert result is item
        assert self.backend.on_store is None
        self.stored_count += 1
        self.strategy_close_calls += 1
        self.manager_close_calls += 1
        self.opened = False
        self.closed = True
        self.closing = False
        self.pending_error = False

    @invariant()
    def matches_reference_model(self) -> None:
        pipeline = self.pipeline
        assert pipeline._opened is self.opened
        assert pipeline._closed is self.closed
        assert pipeline._closing is self.closing
        assert (pipeline._pending_close_error is not None) is self.pending_error
        assert pipeline._manager_released is self.closed
        assert pipeline._active_store_count == 0
        assert not pipeline._pending_item_admissions
        assert not pipeline._active_store_threads
        assert self.strategy.open_calls == self.strategy_open_calls
        assert self.strategy.close_calls == self.strategy_close_calls
        assert self.manager.close_calls == self.manager_close_calls
        assert self.manager_close_calls <= 1
        assert len(self.backend.stored) == self.stored_count
        assert len(self.backend.stored) == len(set(self.backend.stored))


def test_pipeline_sync_lifecycle_state_machine() -> None:
    run_state_machine_as_test(
        _SyncPipelineMachine,
        settings=_STATE_SETTINGS,
    )


# ---------------------------------------------------------------------------
# Pipeline async admissions via a fake ordered thread adapter
# ---------------------------------------------------------------------------


class _AsyncWork:
    def __init__(
        self,
        function: Any,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        operation: Deferred[Any],
        bounded: Deferred[Any],
    ) -> None:
        self.function = function
        self.args = args
        self.kwargs = kwargs
        self.operation = operation
        self.bounded = bounded


class _AsyncHarness:
    def __init__(self) -> None:
        self.reactor_running = False
        self.operations: list[_AsyncWork] = []

    def reset(self) -> None:
        self.reactor_running = False
        self.operations.clear()

    def ordered(
        self,
        function: Any,
        *args: Any,
        timeout: float = 0.0,
        operation: str = "",
        **kwargs: Any,
    ) -> tuple[Deferred[Any], Deferred[Any]]:
        del timeout, operation
        operation_deferred: Deferred[Any] = Deferred()
        bounded: Deferred[Any] = Deferred()
        self.operations.append(
            _AsyncWork(function, args, kwargs, operation_deferred, bounded)
        )
        return operation_deferred, bounded


class _AsyncPipelineMachine(RuleBasedStateMachine):
    def __init__(self, harness: _AsyncHarness) -> None:
        super().__init__()
        harness.reset()
        self.harness = harness
        self.manager = _PipelineFakeManager()
        self.backend = self.manager.backend
        self.strategy = _PipelineFakeStrategy()
        self.lease = _PipelineFakeLease()
        self.spider = SimpleNamespace(name="stateful-async-spider", crawler=None)
        self.pipeline = BackendPipeline(
            self.manager,
            storage_strategy=self.strategy,
            max_storage_errors=None,
            owns_connection_manager=True,
            connection_manager_lease=self.lease,
            reactor_io_timeout=5.0,
        )
        self.pipeline.open_spider(self.spider)
        assert self.pipeline._opened
        harness.reactor_running = True
        self.admitted: list[dict[str, Any]] = []
        self.opened = True
        self.closed = False
        self.closing = False
        self.stored_count = 0
        self.lease_releases = 0
        self.close_deferred: Deferred[Any] | None = None

    @rule(item_index=st.integers(0, 4))
    def process_item(self, item_index: int) -> None:
        item = {"index": item_index}
        if self.closed or self.closing:
            with pytest.raises(RuntimeError):
                self.pipeline.process_item(item, self.spider)
            return
        deferred = self.pipeline.process_item(item, self.spider)
        assert isinstance(deferred, Deferred)
        assert not deferred.called
        self.admitted.append({"item": item, "deferred": deferred})

    @rule()
    def close_spider(self) -> None:
        if self.closed:
            result = self.pipeline.close_spider()
            assert isinstance(result, Deferred)
            assert result.called
            assert self.lease_releases == 1
            return
        if self.closing:
            with pytest.raises(RuntimeError):
                self.pipeline.close_spider()
            return
        result = self.pipeline.close_spider()
        assert isinstance(result, Deferred)
        self.close_deferred = result
        self.closing = True

    @precondition(lambda self: bool(self.harness.operations))
    @rule()
    def resolve_next(self) -> None:
        work = self.harness.operations.pop(0)
        try:
            result = work.function(*work.args, **work.kwargs)
        except BaseException as exc:  # noqa: BLE001 - surfaced as failure below
            error = Failure(exc)
            work.operation.errback(Failure(exc))
            work.bounded.errback(error)
            pytest.fail(f"unexpected async worker failure: {exc!r}")
        work.operation.callback(result)
        work.bounded.callback(result)
        name = getattr(work.function, "__name__", "")
        if name == "run_admitted":
            assert self.admitted
            entry = self.admitted.pop(0)
            assert work.args[0] is entry["item"]
            assert entry["deferred"].called
            assert entry["deferred"].result is entry["item"]
            self.stored_count += 1
            assert len(self.backend.stored) == self.stored_count
        elif name == "run_reserved_close":
            assert not self.admitted
            assert self.closing
            assert self.pipeline._closed
            assert self.lease.release_calls == 1
            assert self.manager.close_calls == 0
            assert self.close_deferred is not None
            assert self.close_deferred.called
            self.closing = False
            self.closed = True
            self.opened = False
            self.lease_releases = 1
            self.close_deferred = None
        else:
            pytest.fail(f"unexpected async operation: {name!r}")

    @invariant()
    def matches_reference_model(self) -> None:
        pipeline = self.pipeline
        assert pipeline._opened is self.opened
        assert pipeline._closed is self.closed
        assert pipeline._closing is self.closing
        assert pipeline._pending_close_error is None
        assert pipeline._active_store_count == 0
        assert not pipeline._active_store_threads
        assert len(pipeline._pending_item_admissions) == len(self.admitted)
        assert len(self.harness.operations) <= 1
        assert len(self.backend.stored) == self.stored_count
        assert len(self.backend.stored) == len(set(self.backend.stored))
        assert self.manager.close_calls == 0
        assert self.lease.release_calls == self.lease_releases
        if self.closed:
            assert not self.admitted
            assert not self.harness.operations
            assert self.close_deferred is None
            assert self.lease_releases == 1
        else:
            assert self.lease_releases == 0


def test_pipeline_async_lifecycle_state_machine(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    harness = _AsyncHarness()
    monkeypatch.setattr(
        pipeline_module, "reactor_is_running", lambda: harness.reactor_running
    )
    monkeypatch.setattr(pipeline_module, "defer_to_thread_ordered", harness.ordered)
    run_state_machine_as_test(
        lambda: _AsyncPipelineMachine(harness),
        settings=_STATE_SETTINGS,
    )


# ---------------------------------------------------------------------------
# BackendQueue operation leases, pop/ack settlement, and close rejection
# ---------------------------------------------------------------------------


class _QueueFakeBackend(QueueBackend):
    requires_ack = True
    supports_concurrent_ack = True

    def __init__(self) -> None:
        self.messages: deque[tuple[bytes, tuple[str, int]]] = deque()
        self.next_token = 0
        self.ack_calls: list[tuple[str, Any]] = []
        self.nack_calls: list[tuple[str, Any]] = []
        self.fail_next_push = False
        self.fail_next_pop = False
        self.reentrant_queue: BackendQueue | None = None
        self.reentrant_error: BaseException | None = None
        self.block_next_pop = False
        self.pop_entered = threading.Event()
        self.pop_release = threading.Event()

    def push(self, queue_name: str, item: bytes, priority: float = 0.0) -> None:
        del priority
        if self.reentrant_queue is not None:
            target = self.reentrant_queue
            self.reentrant_queue = None
            try:
                target.close()
            except BaseException as exc:  # noqa: BLE001 - recorded for assertion
                self.reentrant_error = exc
        if self.fail_next_push:
            self.fail_next_push = False
            raise QueueError(
                "injected queue push failure",
                queue_name=queue_name,
                operation="push",
            )
        self.next_token += 1
        self.messages.append((item, ("token", self.next_token)))

    def pop(self, queue_name: str, timeout: float = 0.0) -> bytes | None:
        del queue_name, timeout
        raise AssertionError("pop_with_ack override must be used")

    def pop_with_ack(
        self, queue_name: str, timeout: float = 0.0
    ) -> tuple[bytes | None, Any | None]:
        del timeout
        if self.block_next_pop:
            self.block_next_pop = False
            self.pop_entered.set()
            if not self.pop_release.wait(timeout=5.0):
                raise RuntimeError("pop block timed out")
        if self.fail_next_pop:
            self.fail_next_pop = False
            raise QueueError(
                "injected queue pop failure",
                queue_name=queue_name,
                operation="pop",
            )
        if not self.messages:
            return None, None
        return self.messages.popleft()

    def ack(self, queue_name: str, *, token: Any | None = None) -> None:
        self.ack_calls.append((queue_name, token))

    def nack(self, queue_name: str, *, token: Any | None = None) -> None:
        self.nack_calls.append((queue_name, token))

    def queue_len(self, queue_name: str) -> int:
        del queue_name
        return len(self.messages)

    def clear_queue(self, queue_name: str) -> None:
        del queue_name
        self.messages.clear()


class _QueueFakeManager:
    def __init__(self) -> None:
        self.backend = _QueueFakeBackend()

    def get_queue_backend(self) -> _QueueFakeBackend:
        return self.backend

    def get_storage_backend(self) -> Any:
        raise NotImplementedError("queue only")

    def _push_queue_with_durability(
        self,
        queue_name: str,
        item: bytes,
        priority: float = 0.0,
        *,
        require_durable: bool = False,
    ) -> Any:
        del require_durable
        self.backend.push(queue_name, item, priority)
        return SimpleNamespace(worker_crash_durable=False)


class _QueueOperationMachine(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        self.manager = _QueueFakeManager()
        self.backend = self.manager.backend
        self.queue = BackendQueue(self.manager, "stateful-queue")
        self.backend.reentrant_queue = None
        self.items: list[tuple[str, tuple[str, int]]] = []
        self.next_token = 0
        self.outstanding: list[dict[str, Any]] = []
        self.model_ack_calls: list[tuple[str, Any]] = []
        self.model_nack_calls: list[tuple[str, Any]] = []
        self.closed = False
        self.drain_tested = False
        self.backend.pop_entered.clear()
        self.backend.pop_release.clear()

    @precondition(lambda self: not self.closed)
    @rule(item_index=st.integers(0, 4), fail=st.booleans())
    def push(self, item_index: int, fail: bool) -> None:
        url = f"https://example.test/stateful-{item_index}"
        self.backend.fail_next_push = fail
        if fail:
            with pytest.raises(QueueError):
                self.queue.push(Request(url))
            assert self.backend.fail_next_push is False
            assert len(self.backend.messages) == len(self.items)
            return
        self.queue.push(Request(url))
        self.next_token += 1
        self.items.append((url, ("token", self.next_token)))
        assert len(self.backend.messages) == len(self.items)

    @precondition(lambda self: not self.closed)
    @rule(fail=st.booleans())
    def pop(self, fail: bool) -> None:
        self.backend.fail_next_pop = fail
        if fail:
            with pytest.raises(QueueError):
                self.queue.pop()
            assert self.backend.fail_next_pop is False
            return
        request = self.queue.pop()
        if not self.items:
            assert request is None
            return
        expected_url, expected_raw = self.items.pop(0)
        assert request is not None
        assert request.url == expected_url
        bound = request.meta["_backend_ack_token"]
        assert bound.token == expected_raw
        assert bound.state == "pending"
        self.outstanding.append(
            {"bound": bound, "raw": expected_raw, "state": "pending"}
        )

    @precondition(lambda self: not self.closed and bool(self.outstanding))
    @rule(
        index=st.integers(0, 20),
        kind=st.sampled_from(["ack", "nack"]),
    )
    def settle(self, index: int, kind: str) -> None:
        entry = self.outstanding[index % len(self.outstanding)]
        bound = entry["bound"]
        raw = entry["raw"]
        if kind == "ack":
            self.queue.ack(token=bound)
            if entry["state"] == "pending":
                self.model_ack_calls.append(("stateful-queue", raw))
                entry["state"] = "acked"
        else:
            self.queue.nack(token=bound)
            if entry["state"] == "pending":
                self.model_nack_calls.append(("stateful-queue", raw))
                entry["state"] = "nacked"

    @precondition(lambda self: not self.closed)
    @rule()
    def clear(self) -> None:
        self.queue.clear()
        self.items.clear()
        assert len(self.backend.messages) == 0

    @precondition(lambda self: not self.closed)
    @rule(item_index=st.integers(0, 4))
    def reentrant_close_during_push(self, item_index: int) -> None:
        url = f"https://example.test/reentrant-{item_index}"
        self.backend.reentrant_error = None
        self.backend.reentrant_queue = self.queue
        self.queue.push(Request(url))
        error = self.backend.reentrant_error
        self.backend.reentrant_error = None
        assert isinstance(error, QueueError)
        assert self.queue._accepting_operations is True
        assert not self.queue._close_complete
        self.next_token += 1
        self.items.append((url, ("token", self.next_token)))

    @precondition(
        lambda self: not self.closed and not self.items and not self.drain_tested
    )
    @rule()
    def close_waits_for_active_operation(self) -> None:
        self.drain_tested = True
        self.backend.pop_entered.clear()
        self.backend.pop_release.clear()
        self.backend.block_next_pop = True
        pop_results: list[Any] = []
        pop_errors: list[BaseException] = []

        def run_pop() -> None:
            try:
                pop_results.append(self.queue.pop())
            except BaseException as exc:  # noqa: BLE001 - asserted below
                pop_errors.append(exc)

        pop_thread = threading.Thread(target=run_pop, name="stateful-queue-pop")
        close_thread: threading.Thread | None = None
        close_errors: list[BaseException] = []
        close_done = threading.Event()

        def run_close() -> None:
            try:
                self.queue.close()
            except BaseException as exc:  # noqa: BLE001 - asserted below
                close_errors.append(exc)
            finally:
                close_done.set()

        try:
            pop_thread.start()
            assert self.backend.pop_entered.wait(timeout=2.0)
            close_thread = threading.Thread(
                target=run_close, name="stateful-queue-closer"
            )
            close_thread.start()
            deadline = time.monotonic() + 1.0
            while time.monotonic() < deadline and not self.queue._close_in_progress:
                time.sleep(0.001)
            assert self.queue._close_in_progress
            assert not self.queue._close_complete
            time.sleep(0.01)
            assert not close_done.is_set()
            assert self.queue._active_operations == 1
        finally:
            self.backend.pop_release.set()
            pop_thread.join(timeout=2.0)
            if close_thread is not None:
                close_thread.join(timeout=2.0)
        assert not pop_thread.is_alive()
        assert close_thread is not None
        assert not close_thread.is_alive()
        assert pop_errors == []
        assert close_errors == []
        assert pop_results == [None]
        assert self.queue._close_complete
        self.closed = True

    @rule()
    def close_queue(self) -> None:
        self.queue.close()
        if not self.closed:
            self.closed = True
            assert self.queue._close_complete
        else:
            assert self.queue._close_complete

    @precondition(lambda self: self.closed)
    @rule(operation=st.sampled_from(["push", "pop", "len", "clear", "ack", "nack"]))
    def closed_operation_rejected(self, operation: str) -> None:
        before_messages = list(self.backend.messages)
        before_ack = list(self.backend.ack_calls)
        before_nack = list(self.backend.nack_calls)
        if operation == "push":
            with pytest.raises(QueueError):
                self.queue.push(Request("https://example.test/closed"))
        elif operation == "pop":
            with pytest.raises(QueueError):
                self.queue.pop()
        elif operation == "len":
            with pytest.raises(QueueError):
                len(self.queue)
        elif operation == "clear":
            with pytest.raises(QueueError):
                self.queue.clear()
        elif operation == "ack":
            token = self.outstanding[0]["bound"] if self.outstanding else None
            with pytest.raises(QueueError):
                self.queue.ack(token=token)
        else:
            token = self.outstanding[0]["bound"] if self.outstanding else None
            with pytest.raises(QueueError):
                self.queue.nack(token=token)
        assert list(self.backend.messages) == before_messages
        assert list(self.backend.ack_calls) == before_ack
        assert list(self.backend.nack_calls) == before_nack

    @invariant()
    def matches_reference_model(self) -> None:
        queue = self.queue
        assert queue._active_operations == 0
        assert queue._active_operation_threads == {}
        assert queue._accepting_operations is (not self.closed)
        assert queue._close_complete is self.closed
        assert self.backend.fail_next_push is False
        assert self.backend.fail_next_pop is False
        assert self.backend.reentrant_queue is None
        assert self.backend.reentrant_error is None
        assert self.backend.block_next_pop is False
        assert len(self.backend.messages) == len(self.items)
        decoded_items = []
        for payload, token in self.backend.messages:
            decoded = queue._serializer.deserialize(payload)
            assert isinstance(decoded, dict)
            decoded_items.append((decoded["url"], token))
        assert decoded_items == self.items
        assert self.backend.ack_calls == self.model_ack_calls
        assert self.backend.nack_calls == self.model_nack_calls
        settled_raw = [raw for _q, raw in self.model_ack_calls] + [
            raw for _q, raw in self.model_nack_calls
        ]
        for entry in self.outstanding:
            assert entry["bound"].state == entry["state"]
            assert settled_raw.count(entry["raw"]) == (
                0 if entry["state"] == "pending" else 1
            )


def test_queue_operation_lease_state_machine() -> None:
    run_state_machine_as_test(
        _QueueOperationMachine,
        settings=_STATE_SETTINGS,
    )


# ---------------------------------------------------------------------------
# Circuit breaker proxy forwarding and ack/nack settlement
# ---------------------------------------------------------------------------


_PROXY_OPS = (
    "push",
    "pop",
    "pop_with_ack",
    "ack",
    "nack",
    "queue_len",
    "clear_queue",
    "ping",
)


class _ProxyFakeBackend(QueueBackend):
    requires_ack = True
    supports_concurrent_ack = True

    def __init__(self) -> None:
        self.flags = dict.fromkeys(_PROXY_OPS, False)
        self.q: deque[bytes] = deque()
        self.push_calls: list[tuple[str, bytes, float]] = []
        self.pop_calls: list[tuple[str, float]] = []
        self.pop_with_ack_calls: list[tuple[str, float]] = []
        self.ack_calls: list[tuple[str, Any]] = []
        self.nack_calls: list[tuple[str, Any]] = []
        self.queue_len_calls = 0
        self.clear_queue_calls = 0
        self.ping_calls = 0
        self.pop_with_ack_successes = 0

    def _maybe_fail(self, operation: str) -> None:
        if self.flags[operation]:
            self.flags[operation] = False
            raise RuntimeError(f"injected {operation} failure")

    def push(self, queue_name: str, item: bytes, priority: float = 0.0) -> None:
        self.push_calls.append((queue_name, item, priority))
        self._maybe_fail("push")
        self.q.append(item)

    def pop(self, queue_name: str, timeout: float = 0.0) -> bytes | None:
        self.pop_calls.append((queue_name, timeout))
        self._maybe_fail("pop")
        return self.q.popleft() if self.q else None

    def pop_with_ack(
        self, queue_name: str, timeout: float = 0.0
    ) -> tuple[bytes | None, Any | None]:
        self.pop_with_ack_calls.append((queue_name, timeout))
        self._maybe_fail("pop_with_ack")
        if not self.q:
            return None, None
        data = self.q.popleft()
        self.pop_with_ack_successes += 1
        return data, f"tok-{self.pop_with_ack_successes}"

    def ack(self, queue_name: str, *, token: Any | None = None) -> None:
        self.ack_calls.append((queue_name, token))
        self._maybe_fail("ack")

    def nack(self, queue_name: str, *, token: Any | None = None) -> None:
        self.nack_calls.append((queue_name, token))
        self._maybe_fail("nack")

    def queue_len(self, queue_name: str) -> int:
        del queue_name
        self.queue_len_calls += 1
        self._maybe_fail("queue_len")
        return len(self.q)

    def clear_queue(self, queue_name: str) -> None:
        del queue_name
        self.clear_queue_calls += 1
        self._maybe_fail("clear_queue")
        self.q.clear()

    def ping(self) -> bool:
        self.ping_calls += 1
        self._maybe_fail("ping")
        return True


class _ProxyClock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now

    def advance(self, delta: int) -> None:
        self.now += delta


class _BreakerProxyMachine(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        self.clock = _ProxyClock()
        self.backend = _ProxyFakeBackend()
        self.events: list[str] = []
        self.breaker = CircuitBreaker(
            "stateful-proxy",
            failure_threshold=2,
            reset_timeout=3.0,
            time_fn=self.clock,
            on_state_change=lambda _name, state: self.events.append(state),
        )
        self.proxy = wrap_queue_backend(self.backend, self.breaker)
        self.state = "closed"
        self.failures = 0
        self.last_failure_time: float | None = None
        self.model_events: list[str] = []
        self.flags = dict.fromkeys(_PROXY_OPS, False)
        self.q: deque[bytes] = deque()
        self.push_calls: list[tuple[str, bytes, float]] = []
        self.pop_calls: list[tuple[str, float]] = []
        self.pop_with_ack_calls: list[tuple[str, float]] = []
        self.ack_calls: list[tuple[str, Any]] = []
        self.nack_calls: list[tuple[str, Any]] = []
        self.queue_len_calls = 0
        self.clear_queue_calls = 0
        self.ping_calls = 0
        self.pop_with_ack_successes = 0

    def _admit(self) -> tuple[bool, str | None]:
        if self.state == "open":
            if (
                self.last_failure_time is not None
                and self.clock.now - self.last_failure_time
                >= self.breaker.reset_timeout
            ):
                self.state = "half_open"
                self.model_events.append("half_open")
                return True, "half_open"
            return False, None
        return True, self.state

    def _record_success(self, admitted_state: str) -> None:
        self.failures = 0
        self.last_failure_time = None
        if admitted_state == "half_open":
            self.state = "closed"
            self.model_events.append("closed")

    def _record_failure(self, admitted_state: str) -> None:
        if admitted_state == "half_open":
            self.state = "open"
            self.failures = 0
            self.last_failure_time = self.clock.now
            self.model_events.append("open")
            return
        self.failures += 1
        self.last_failure_time = self.clock.now
        if self.failures >= self.breaker.failure_threshold:
            self.state = "open"
            self.model_events.append("open")

    @rule(delta=st.integers(0, 4))
    def advance_time(self, delta: int) -> None:
        self.clock.advance(delta)

    @rule(operation=st.sampled_from(_PROXY_OPS))
    def arm_failure(self, operation: str) -> None:
        self.flags[operation] = True
        self.backend.flags[operation] = True

    @rule(item=st.sampled_from([b"item-0", b"item-1", b"item-2"]))
    def push(self, item: bytes) -> None:
        admitted, admitted_state = self._admit()
        if not admitted:
            with pytest.raises(CircuitBreakerOpenError):
                self.proxy.push("q", item, 0.0)
            return
        assert admitted_state is not None
        failed = self.flags["push"]
        self.push_calls.append(("q", item, 0.0))
        if failed:
            self.flags["push"] = False
            with pytest.raises(QueueError, match="Backend operation failed."):
                self.proxy.push("q", item, 0.0)
            self._record_failure(admitted_state)
            return
        assert self.proxy.push("q", item, 0.0) is None
        self.q.append(item)
        self._record_success(admitted_state)

    @rule()
    def pop(self) -> None:
        admitted, admitted_state = self._admit()
        if not admitted:
            with pytest.raises(CircuitBreakerOpenError):
                self.proxy.pop("q")
            return
        assert admitted_state is not None
        failed = self.flags["pop"]
        self.pop_calls.append(("q", 0.0))
        if failed:
            self.flags["pop"] = False
            with pytest.raises(QueueError, match="Backend operation failed."):
                self.proxy.pop("q")
            self._record_failure(admitted_state)
            return
        expected = self.q.popleft() if self.q else None
        assert self.proxy.pop("q") == expected
        self._record_success(admitted_state)

    @rule()
    def pop_with_ack(self) -> None:
        admitted, admitted_state = self._admit()
        if not admitted:
            with pytest.raises(CircuitBreakerOpenError):
                self.proxy.pop_with_ack("q")
            return
        assert admitted_state is not None
        failed = self.flags["pop_with_ack"]
        self.pop_with_ack_calls.append(("q", 0.0))
        if failed:
            self.flags["pop_with_ack"] = False
            with pytest.raises(QueueError, match="Backend operation failed."):
                self.proxy.pop_with_ack("q")
            self._record_failure(admitted_state)
            return
        if self.q:
            expected_data = self.q.popleft()
            expected_token = f"tok-{self.pop_with_ack_successes + 1}"
            expected: tuple[bytes | None, Any] = (expected_data, expected_token)
        else:
            expected_data = None
            expected = (None, None)
        assert self.proxy.pop_with_ack("q") == expected
        if expected_data is not None:
            self.pop_with_ack_successes += 1
        self._record_success(admitted_state)

    @rule(
        kind=st.sampled_from(["ack", "nack"]), token=st.sampled_from(["t0", "t1", None])
    )
    def settle(self, kind: str, token: Any) -> None:
        admitted, admitted_state = self._admit()
        if not admitted:
            with pytest.raises(CircuitBreakerOpenError):
                if kind == "ack":
                    self.proxy.ack("q", token=token)
                else:
                    self.proxy.nack("q", token=token)
            return
        assert admitted_state is not None
        failed = self.flags[kind]
        if kind == "ack":
            self.ack_calls.append(("q", token))
            if failed:
                self.flags[kind] = False
                with pytest.raises(QueueError, match="Backend operation failed."):
                    self.proxy.ack("q", token=token)
                self._record_failure(admitted_state)
                return
            self.proxy.ack("q", token=token)
        else:
            self.nack_calls.append(("q", token))
            if failed:
                self.flags[kind] = False
                with pytest.raises(QueueError, match="Backend operation failed."):
                    self.proxy.nack("q", token=token)
                self._record_failure(admitted_state)
                return
            self.proxy.nack("q", token=token)
        self._record_success(admitted_state)

    @rule()
    def queue_len(self) -> None:
        self.queue_len_calls += 1
        failed = self.flags["queue_len"]
        if failed:
            self.flags["queue_len"] = False
            with pytest.raises(QueueError, match="Backend operation failed."):
                self.proxy.queue_len("q")
            return
        assert self.proxy.queue_len("q") == len(self.q)

    @rule()
    def clear_queue(self) -> None:
        self.clear_queue_calls += 1
        failed = self.flags["clear_queue"]
        if failed:
            self.flags["clear_queue"] = False
            with pytest.raises(QueueError, match="Backend operation failed."):
                self.proxy.clear_queue("q")
            return
        self.proxy.clear_queue("q")
        self.q.clear()

    @rule()
    def ping(self) -> None:
        self.ping_calls += 1
        failed = self.flags["ping"]
        if failed:
            self.flags["ping"] = False
            with pytest.raises(BackendError, match="Backend operation failed."):
                self.proxy.ping()
            return
        assert self.proxy.ping() is True

    @invariant()
    def matches_reference_model(self) -> None:
        assert self.breaker.state is BreakerState(self.state)
        assert self.breaker.failure_count == self.failures
        assert self.breaker.last_failure_time == self.last_failure_time
        assert self.events == self.model_events
        assert not self.breaker._pending_state_changes
        assert self.backend.flags == self.flags
        assert self.backend.push_calls == self.push_calls
        assert self.backend.pop_calls == self.pop_calls
        assert self.backend.pop_with_ack_calls == self.pop_with_ack_calls
        assert self.backend.ack_calls == self.ack_calls
        assert self.backend.nack_calls == self.nack_calls
        assert self.backend.queue_len_calls == self.queue_len_calls
        assert self.backend.clear_queue_calls == self.clear_queue_calls
        assert self.backend.ping_calls == self.ping_calls
        assert self.backend.pop_with_ack_successes == self.pop_with_ack_successes
        assert list(self.backend.q) == list(self.q)
        assert self.proxy.requires_ack is True
        assert self.proxy.supports_concurrent_ack is True


def test_circuit_breaker_proxy_state_machine() -> None:
    run_state_machine_as_test(
        _BreakerProxyMachine,
        settings=_STATE_SETTINGS,
    )


# ---------------------------------------------------------------------------
# Settings source precedence, scalar grammar, and redaction
# ---------------------------------------------------------------------------


_ENV_NAMES = {
    "retry_attempts": "SCRAPY_RETRY_ATTEMPTS",
    "retry_delay": "SCRAPY_RETRY_DELAY",
    "dedup_strict": "SCRAPY_DEDUP_STRICT",
}
_FIELD_DEFAULTS: dict[str, Any] = {
    "retry_attempts": 3,
    "retry_delay": 1.0,
    "dedup_strict": False,
}

_ENV_INT_VALUES = ["0", "19", "20", "21", "-1", "05", " 1", "1.0", "abc", ""]
_ENV_FLOAT_VALUES = [
    "0",
    "0.5",
    "1.25",
    "10",
    "-1",
    " 1",
    "1.",
    "01",
    "nan",
    "inf",
    "1e2",
    "",
]
_ENV_BOOL_VALUES = [
    "true",
    "false",
    "TrUe",
    "FALSE",
    "1",
    "0",
    "yes",
    "on",
    " true ",
    "",
]
_INIT_INT_VALUES = [0, 1, 20, 21, -1, True, "3"]
_INIT_FLOAT_VALUES = [0.0, 1, 2.5, -1.0, True, "1.5", 3.25]
_INIT_BOOL_VALUES = [True, False, 1, 0, "true", None]


def _canonical_unsigned_decimal(text: str) -> bool:
    return text == "0" or (
        bool(text) and "1" <= text[0] <= "9" and text.isascii() and text.isdecimal()
    )


def _canonical_float_text(text: str) -> bool:
    integer, separator, fraction = text.partition(".")
    return _canonical_unsigned_decimal(integer) and (
        not separator
        or (bool(fraction) and fraction.isascii() and fraction.isdecimal())
    )


class _SettingsMachine(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        for env_name in _ENV_NAMES.values():
            os.environ.pop(env_name, None)
        self.env: dict[str, str] = {}
        self.init: dict[str, Any] = {}

    def teardown(self) -> None:
        for env_name in _ENV_NAMES.values():
            os.environ.pop(env_name, None)

    def _set_env(self, field_name: str, raw: str) -> None:
        os.environ[_ENV_NAMES[field_name]] = raw
        self.env[field_name] = raw

    @rule(raw=st.sampled_from(_ENV_INT_VALUES))
    def set_retry_attempts_env(self, raw: str) -> None:
        self._set_env("retry_attempts", raw)

    @rule(raw=st.sampled_from(_ENV_FLOAT_VALUES))
    def set_retry_delay_env(self, raw: str) -> None:
        self._set_env("retry_delay", raw)

    @rule(raw=st.sampled_from(_ENV_BOOL_VALUES))
    def set_dedup_strict_env(self, raw: str) -> None:
        self._set_env("dedup_strict", raw)

    @rule(value=st.sampled_from(_INIT_INT_VALUES))
    def set_retry_attempts_init(self, value: Any) -> None:
        self.init["retry_attempts"] = value

    @rule(value=st.sampled_from(_INIT_FLOAT_VALUES))
    def set_retry_delay_init(self, value: Any) -> None:
        self.init["retry_delay"] = value

    @rule(value=st.sampled_from(_INIT_BOOL_VALUES))
    def set_dedup_strict_init(self, value: Any) -> None:
        self.init["dedup_strict"] = value

    @rule(field_name=st.sampled_from(sorted(_ENV_NAMES)))
    def clear_env(self, field_name: str) -> None:
        os.environ.pop(_ENV_NAMES[field_name], None)
        self.env.pop(field_name, None)

    @rule(field_name=st.sampled_from(sorted(_ENV_NAMES)))
    def clear_init(self, field_name: str) -> None:
        self.init.pop(field_name, None)

    @rule(kind=st.sampled_from(["kafka-init", "kafka-env", "redis-init"]))
    def probe_secret_redaction(self, kind: str) -> None:
        marker = "stateful-secret-marker-XYZ"
        env_keys = ("SCRAPY_KAFKA_SASL_PASSWORD", "SCRAPY_KAFKA_RETRIES")
        if kind == "kafka-init":
            call = lambda: KafkaSettings(  # noqa: E731
                sasl_password=marker, retries="bad-value"
            )
        elif kind == "kafka-env":
            os.environ["SCRAPY_KAFKA_SASL_PASSWORD"] = marker
            os.environ["SCRAPY_KAFKA_RETRIES"] = "bad-value"
            call = KafkaSettings
        else:
            call = lambda: RedisSettings(password=marker, host="bad host")  # noqa: E731
        try:
            with pytest.raises(ConfigurationError) as exc_info:
                call()
        finally:
            for key in env_keys:
                os.environ.pop(key, None)
        error = exc_info.value
        assert error.setting_value is None
        assert marker not in str(error)
        assert marker not in repr(error.args)
        assert marker not in repr(error.__dict__)
        assert marker not in "".join(traceback.format_exception(error))
        trace = error.__traceback__
        while trace is not None:
            frame = trace.tb_frame
            if is_package_frame(frame.f_code.co_filename):
                assert marker not in repr(frame.f_locals)
            trace = trace.tb_next

    def _expected(self) -> tuple[bool, dict[str, Any]]:
        invalid = False
        values: dict[str, Any] = {}
        for field_name in _ENV_NAMES:
            if field_name in self.init:
                raw = self.init[field_name]
                if field_name == "retry_attempts":
                    if type(raw) is int and 0 <= raw <= 20:
                        values[field_name] = raw
                    else:
                        invalid = True
                elif field_name == "retry_delay":
                    if (
                        type(raw) in (int, float)
                        and math.isfinite(float(raw))
                        and float(raw) >= 0
                    ):
                        values[field_name] = float(raw)
                    else:
                        invalid = True
                else:
                    if type(raw) is bool:
                        values[field_name] = raw
                    else:
                        invalid = True
            elif field_name in self.env:
                text = self.env[field_name]
                if field_name == "retry_attempts":
                    if _canonical_unsigned_decimal(text) and int(text) <= 20:
                        values[field_name] = int(text)
                    else:
                        invalid = True
                elif field_name == "retry_delay":
                    if _canonical_float_text(text) and math.isfinite(float(text)):
                        values[field_name] = float(text)
                    else:
                        invalid = True
                else:
                    lowered = text.lower()
                    if lowered in {"true", "1"}:
                        values[field_name] = True
                    elif lowered in {"false", "0"}:
                        values[field_name] = False
                    else:
                        invalid = True
            else:
                values[field_name] = _FIELD_DEFAULTS[field_name]
        return invalid, values

    @invariant()
    def matches_reference_model(self) -> None:
        for field_name, env_name in _ENV_NAMES.items():
            assert os.environ.get(env_name) == self.env.get(field_name)
        invalid, expected = self._expected()
        if invalid:
            with pytest.raises((ConfigurationError, ValidationError)) as exc_info:
                Settings(**self.init)
            error = exc_info.value
            if isinstance(error, ValidationError):
                assert all(detail["input"] is None for detail in error.errors())
            else:
                assert error.setting_value is None
            return
        built = Settings(**self.init)
        for field_name, expected_value in expected.items():
            assert getattr(built, field_name) == expected_value


def test_settings_source_state_machine(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for key in list(os.environ):
        if key.startswith("SCRAPY_"):
            monkeypatch.delenv(key, raising=False)
    run_state_machine_as_test(
        _SettingsMachine,
        settings=_SETTINGS_STATE_SETTINGS,
    )
