"""Regression tests for backend infrastructure refinement (round 4)."""

from __future__ import annotations

import threading
import time
import typing
from collections.abc import Generator

import pytest

from scrapy_extension.backends import registry
from scrapy_extension.backends._generation import GenerationLeaseGate
from scrapy_extension.backends.base import BackendType
from scrapy_extension.backends.circuit_breaker import BreakerState, CircuitBreaker
from scrapy_extension.backends.connectors import ConnectionManager


@pytest.fixture(autouse=True)
def _clear_manager_registry():
    ConnectionManager.clear_registry()
    yield
    ConnectionManager.clear_registry()


def _join_all(threads: list[threading.Thread]) -> None:
    for thread in threads:
        thread.join(timeout=3)
    assert not [thread.name for thread in threads if thread.is_alive()]


class TestConstructionClaimRollback:
    def test_victim_teardown_signal_releases_claim_and_wakes_waiter(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        settings = {"host": "claim-window"}
        stale = ConnectionManager.get_manager(BackendType.REDIS, settings)
        with ConnectionManager._registry_lock:
            stale._retired = True
            stale._retirement_event.set()

        entered = threading.Event()
        proceed = threading.Event()

        def interrupting_disconnect(_manager: ConnectionManager) -> None:
            entered.set()
            assert proceed.wait(timeout=3)
            raise KeyboardInterrupt("victim teardown interrupted")

        monkeypatch.setattr(
            ConnectionManager,
            "_disconnect_backend_safely",
            staticmethod(interrupting_disconnect),
        )

        results: list[ConnectionManager] = []
        errors: list[BaseException] = []

        def acquire() -> None:
            try:
                results.append(ConnectionManager.get_manager("redis", settings))
            except BaseException as error:  # noqa: BLE001 - asserted below
                errors.append(error)

        owner = threading.Thread(target=acquire, name="claim-owner")
        owner.start()
        assert entered.wait(timeout=3)
        with ConnectionManager._registry_lock:
            attempts = list(ConnectionManager._manager_constructions.values())
        assert len(attempts) == 1

        waiter = threading.Thread(target=acquire, name="claim-waiter")
        waiter.start()
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            with ConnectionManager._registry_lock:
                attempts = list(ConnectionManager._manager_constructions.values())
                if len(attempts) == 1 and attempts[0].waiters == 1:
                    break
            time.sleep(0.001)
        else:
            pytest.fail("waiter did not join the construction attempt")

        proceed.set()
        _join_all([owner, waiter])

        assert len(errors) == 1
        assert isinstance(errors[0], KeyboardInterrupt)
        assert len(results) == 1
        assert results[0] is not stale
        assert results[0]._users == 1
        assert ConnectionManager._manager_constructions == {}
        assert ConnectionManager._manager_construction_owners == set()

    def test_publication_interruption_releases_claim_and_disposes_candidate(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        settings = {"host": "publication-window"}
        original_init = ConnectionManager.__init__
        entered = threading.Event()
        proceed = threading.Event()
        count_lock = threading.Lock()
        candidates: list[ConnectionManager] = []

        def blocking_init(
            self: ConnectionManager, *args: object, **kwargs: object
        ) -> None:
            with count_lock:
                candidates.append(self)
                call_number = len(candidates)
            if call_number == 1:
                entered.set()
                assert proceed.wait(timeout=3)
            original_init(self, *args, **kwargs)  # type: ignore[arg-type]

        original_collect = ConnectionManager._collect_orphans_under_lock
        collect_calls = 0

        def interrupting_collect() -> tuple[list[ConnectionManager], bool]:
            nonlocal collect_calls
            collect_calls += 1
            if collect_calls == 1:
                raise KeyboardInterrupt("publication interrupted")
            return original_collect()

        monkeypatch.setattr(ConnectionManager, "__init__", blocking_init)
        monkeypatch.setattr(
            ConnectionManager,
            "_collect_orphans_under_lock",
            classmethod(lambda cls: interrupting_collect()),
        )

        results: list[ConnectionManager] = []
        errors: list[BaseException] = []

        def acquire() -> None:
            try:
                results.append(ConnectionManager.get_manager("redis", settings))
            except BaseException as error:  # noqa: BLE001 - asserted below
                errors.append(error)

        owner = threading.Thread(target=acquire, name="publish-owner")
        owner.start()
        assert entered.wait(timeout=3)

        waiter = threading.Thread(target=acquire, name="publish-waiter")
        waiter.start()
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            with ConnectionManager._registry_lock:
                attempts = list(ConnectionManager._manager_constructions.values())
                if len(attempts) == 1 and attempts[0].waiters == 1:
                    break
            time.sleep(0.001)
        else:
            pytest.fail("waiter did not join the construction attempt")

        proceed.set()
        _join_all([owner, waiter])

        assert len(errors) == 1
        assert isinstance(errors[0], KeyboardInterrupt)
        assert len(results) == 1
        assert len(candidates) == 2
        assert candidates[0] is not results[0]
        assert candidates[0]._retired is True
        assert candidates[0]._retirement_complete is True
        assert results[0]._users == 1
        assert ConnectionManager._manager_constructions == {}
        assert ConnectionManager._manager_construction_owners == set()


class TestGenerationContextManagerAnnotation:
    def test_lease_return_annotation_uses_generator_protocol(self) -> None:
        hints = typing.get_type_hints(GenerationLeaseGate.lease)
        assert typing.get_origin(hints["return"]) is Generator


class TestRegistryClaimRollback:
    def test_signal_while_releasing_claim_condition_releases_single_flight(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        class _InterruptingExitCondition(threading.Condition):
            def __init__(self, lock: threading.Lock) -> None:
                super().__init__(lock)
                self.exits = 0

            def __exit__(self, *args: object) -> bool | None:
                result = super().__exit__(*args)
                self.exits += 1
                if self.exits == 1:
                    raise KeyboardInterrupt("claim lock release interrupted")
                return result

        registry._reset_registry_cache()
        monkeypatch.setattr(
            registry.importlib.metadata,
            "entry_points",
            lambda *, group: [],
        )
        monkeypatch.setattr(
            registry,
            "_registry_condition",
            _InterruptingExitCondition(registry._registry_lock),
        )
        try:
            with pytest.raises(KeyboardInterrupt):
                registry.get_registry()

            assert registry._registry_discovery_owner is None
            assert registry._registry_discovery_in_progress is False
            assert "redis" in registry.get_registry()
            assert registry._registry_discovery_owner is None
            assert registry._registry_discovery_in_progress is False
        finally:
            registry._reset_registry_cache()


class TestBreakerTransitionOrdering:
    def test_concurrent_transitions_are_emitted_in_state_machine_order(self) -> None:
        clock = [0.0]
        events: list[str] = []
        open_entered = threading.Event()
        release_open = threading.Event()
        second_done = threading.Event()
        errors: list[BaseException] = []

        def observer(name: str, state: str) -> None:
            assert name == "ordered-backend"
            if state == "open" and threading.current_thread().name == "first":
                open_entered.set()
                assert release_open.wait(timeout=3)
            events.append(state)

        breaker = CircuitBreaker(
            "ordered-backend",
            failure_threshold=1,
            reset_timeout=5.0,
            time_fn=lambda: clock[0],
            on_state_change=observer,
        )

        def trip() -> None:
            try:
                with pytest.raises(RuntimeError):
                    breaker.call(lambda: (_ for _ in ()).throw(RuntimeError("boom")))
            except BaseException as error:  # noqa: BLE001 - asserted below
                errors.append(error)

        def recover() -> None:
            try:
                clock[0] = 5.0
                assert breaker.call(lambda: "ok") == "ok"
            except BaseException as error:  # noqa: BLE001 - asserted below
                errors.append(error)
            finally:
                second_done.set()

        first = threading.Thread(target=trip, name="first")
        first.start()
        assert open_entered.wait(timeout=3)

        second = threading.Thread(target=recover, name="second")
        second.start()
        # On an unguarded emitter the second thread runs its observer calls
        # while the first transition is still being emitted, inverting order.
        assert second_done.wait(timeout=0.1) is False

        release_open.set()
        _join_all([first, second])

        assert errors == []
        assert breaker.state is BreakerState.CLOSED
        assert events == ["open", "half_open", "closed"]
