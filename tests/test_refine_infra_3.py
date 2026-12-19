"""Regression tests for backend infrastructure refinement (round 3)."""

from __future__ import annotations

import threading
from unittest.mock import Mock

import pytest

from scrapy_extension.backends._generation import GenerationLeaseGate
from scrapy_extension.backends.base import BackendType
from scrapy_extension.backends.connectors import ConnectionManager
from scrapy_extension.backends.connectors import _capabilities as capabilities_module
from scrapy_extension.backends.connectors._capabilities import (
    _bundled_capable_backends,
    capable_backends,
)
from scrapy_extension.backends.physical_naming import kafka_physical_topic_name
from scrapy_extension.backends.registry import BackendDescriptor, has_capability
from scrapy_extension.exceptions import BackendConnectionError
from scrapy_extension.settings import KafkaTopicNameGeneration


@pytest.fixture(autouse=True)
def _clear_manager_registry():
    ConnectionManager.clear_registry()
    yield
    ConnectionManager.clear_registry()


class TestCapabilityInputSymmetry:
    @pytest.mark.parametrize("capability", [["queue"], {"queue"}, None, 1])
    def test_capable_backends_rejects_invalid_capability_shape(
        self, capability: object
    ) -> None:
        def unexpected_discovery() -> dict[str, BackendDescriptor]:
            raise AssertionError("invalid capability must not trigger discovery")

        with pytest.MonkeyPatch.context() as monkeypatch:
            monkeypatch.setattr(
                capabilities_module, "get_registry", unexpected_discovery
            )
            assert capable_backends(capability) == frozenset()  # type: ignore[arg-type]

        assert has_capability("redis", capability) is False  # type: ignore[arg-type]
        assert _bundled_capable_backends(capability) == frozenset()  # type: ignore[arg-type]

    def test_capable_backends_ignores_hostile_string_subclasses(self) -> None:
        calls: list[str] = []

        class _EvilString(str):
            def __hash__(self) -> int:
                calls.append("hash")
                raise RuntimeError("must not hash")

            def __eq__(self, other: object) -> bool:
                calls.append("eq")
                raise RuntimeError("must not compare")

        with pytest.MonkeyPatch.context() as monkeypatch:
            monkeypatch.setattr(
                capabilities_module,
                "get_registry",
                lambda: {
                    "redis": backend_descriptor(capabilities=frozenset({"queue"}))
                },
            )
            assert capable_backends(_EvilString("queue")) == frozenset()  # type: ignore[arg-type]

        assert _bundled_capable_backends(_EvilString("queue")) == frozenset()  # type: ignore[arg-type]
        assert has_capability("redis", _EvilString("queue")) is False  # type: ignore[arg-type]
        assert calls == []

    def test_valid_capability_still_discovers_bundled_and_plugin_backends(self) -> None:
        with pytest.MonkeyPatch.context() as monkeypatch:
            monkeypatch.setattr(
                capabilities_module,
                "get_registry",
                lambda: {
                    "redis": backend_descriptor(capabilities=frozenset({"queue"})),
                    "test_plugin": backend_descriptor(
                        "test_plugin", capabilities=frozenset({"queue"})
                    ),
                },
            )
            assert capable_backends("queue") == frozenset({"redis", "test_plugin"})
        assert "redis" in _bundled_capable_backends("queue")


def backend_descriptor(
    backend_type: str = "redis",
    *,
    capabilities: frozenset[str],
) -> BackendDescriptor:
    return BackendDescriptor(
        backend_type=backend_type,
        backend_cls_path="scrapy_extension.backends.redis.RedisBackend",
        settings_cls_path="scrapy_extension.settings.RedisSettings",
        capabilities=capabilities,
    )


def test_public_connect_preserves_released_while_reconnecting_message() -> None:
    manager = ConnectionManager(BackendType.REDIS, {"retry_attempts": 0})
    stale = Mock(name="stale-backend")
    stale.is_connected.return_value = False

    def release_during_disconnect() -> None:
        manager.close()

    stale.disconnect.side_effect = release_during_disconnect
    manager._backend = stale

    with pytest.raises(BackendConnectionError) as exc_info:
        manager.connect()

    assert str(exc_info.value) == "ConnectionManager was released while reconnecting"
    assert exc_info.value.backend_type == "redis"


class TestDrainWaitsForFinalizer:
    def test_drain_waits_for_deferred_finalizer_on_another_thread(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        gate: GenerationLeaseGate[str] = GenerationLeaseGate()
        record = gate.publish("client")
        finalizer_started = threading.Event()
        release_finalizer = threading.Event()
        finalizer_finished = threading.Event()
        holder_ready = threading.Event()
        allow_holder_release = threading.Event()
        drain_returned = threading.Event()
        wait_entered = threading.Event()
        second_wait_entered = threading.Event()
        errors: list[BaseException] = []
        wait_calls = 0

        def finalizer() -> None:
            finalizer_started.set()
            assert release_finalizer.wait(timeout=3.0)
            finalizer_finished.set()

        def holder() -> None:
            try:
                with gate.lease("holder"):
                    retired = gate.retire()
                    assert retired is record
                    assert gate.drain(retired, finalizer) is None
                    holder_ready.set()
                    assert allow_holder_release.wait(timeout=3.0)
            except BaseException as error:  # noqa: BLE001 - asserted below
                errors.append(error)

        def drainer() -> None:
            try:
                assert gate.drain(record) is None
            except BaseException as error:  # noqa: BLE001 - asserted below
                errors.append(error)
            finally:
                drain_returned.set()

        original_wait = gate.condition.wait

        def observing_wait(*args: object, **kwargs: object) -> bool:
            nonlocal wait_calls
            wait_calls += 1
            if wait_calls == 1:
                wait_entered.set()
            elif wait_calls == 2:
                second_wait_entered.set()
            return original_wait(*args, **kwargs)

        monkeypatch.setattr(gate.condition, "wait", observing_wait)
        holder_thread = threading.Thread(target=holder, daemon=True)
        holder_thread.start()
        assert holder_ready.wait(timeout=3.0)

        drainer_thread = threading.Thread(target=drainer, daemon=True)
        drainer_thread.start()
        try:
            assert wait_entered.wait(timeout=3.0)
            allow_holder_release.set()
            assert finalizer_started.wait(timeout=3.0)
            # The release that took the deferred finalizer notified drain(); with
            # the fix the drainer re-enters wait() instead of returning while the
            # finalizer is still closing the retired handle.
            assert second_wait_entered.wait(timeout=3.0)
            assert not drain_returned.is_set()
            assert not finalizer_finished.is_set()
        finally:
            release_finalizer.set()
            holder_thread.join(timeout=3.0)
            drainer_thread.join(timeout=3.0)

        assert not holder_thread.is_alive()
        assert not drainer_thread.is_alive()
        assert errors == []
        assert drain_returned.is_set()
        assert finalizer_finished.is_set()


class TestPendingManagerRetirementRepair:
    @pytest.mark.parametrize("pooled", [False, True])
    def test_completed_retirement_is_dropped_from_pending_repair_backlog(
        self, pooled: bool
    ) -> None:
        if pooled:
            manager = ConnectionManager.get_manager(
                BackendType.REDIS, {"host": "completed-pooled-repair"}
            )
        else:
            manager = ConnectionManager(BackendType.REDIS, {"retry_attempts": 0})
        backend = Mock(name="retired-backend")
        manager._backend = backend
        original_finalize = manager._finalize_retirement

        def finalize_then_interrupt() -> None:
            original_finalize()
            raise KeyboardInterrupt("interrupted after retirement publication")

        with pytest.MonkeyPatch.context() as monkeypatch:
            monkeypatch.setattr(
                manager, "_finalize_retirement", finalize_then_interrupt
            )
            with pytest.raises(KeyboardInterrupt):
                manager.close()
            assert manager._retirement_complete is True
            assert manager in ConnectionManager._pending_release_managers

            monkeypatch.setattr(manager, "_finalize_retirement", original_finalize)
            manager.close()

        assert manager not in ConnectionManager._pending_release_managers
        assert manager._retirement_complete is True
        backend.disconnect.assert_called_once_with()


class TestKafkaGenerationStringCoercion:
    @pytest.mark.parametrize(
        ("raw_value", "member"),
        [
            ("auto", KafkaTopicNameGeneration.AUTO),
            ("legacy", KafkaTopicNameGeneration.LEGACY_V1),
            ("v2", KafkaTopicNameGeneration.V2),
        ],
    )
    def test_exact_enum_value_strings_match_members(
        self,
        raw_value: str,
        member: KafkaTopicNameGeneration,
    ) -> None:
        assert kafka_physical_topic_name(
            "scrapy-",
            "queue_1",
            raw_value,  # type: ignore[arg-type]
        ) == kafka_physical_topic_name("scrapy-", "queue_1", member)

    @pytest.mark.parametrize("raw_value", ["legacy_v1", "LEGACY_V1", "future"])
    def test_non_value_string_is_rejected(self, raw_value: str) -> None:
        with pytest.raises(ValueError, match="Unsupported Kafka topic-name generation"):
            kafka_physical_topic_name(
                "scrapy-",
                "queue_1",
                raw_value,  # type: ignore[arg-type]
            )

    def test_hostile_string_subclass_is_rejected_without_dispatch(self) -> None:
        calls: list[str] = []

        class _EvilString(str):
            def __eq__(self, other: object) -> bool:
                calls.append("eq")
                raise RuntimeError("must not compare")

            def __hash__(self) -> int:
                calls.append("hash")
                raise RuntimeError("must not hash")

        with pytest.raises(ValueError, match="Unsupported Kafka topic-name generation"):
            kafka_physical_topic_name(
                "scrapy-",
                "queue_1",
                _EvilString("v2"),  # type: ignore[arg-type]
            )
        assert calls == []
