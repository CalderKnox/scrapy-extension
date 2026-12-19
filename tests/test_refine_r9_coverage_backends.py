"""Round-9 coverage-completion tests for connectors, Redis, brokers, and settings."""

from __future__ import annotations

import threading
import time
from collections import OrderedDict
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest

import scrapy_extension.backends.connectors._manager as manager_module
import scrapy_extension.backends.pulsar as pulsar_module
import scrapy_extension.backends.redis as redis_module
import scrapy_extension.backends.sqs as sqs_module
import scrapy_extension.settings.elasticsearch as es_settings_module
from scrapy_extension.backends.connectors import ConnectionManager
from scrapy_extension.backends.pulsar import PulsarBackend, _PulsarAckToken
from scrapy_extension.backends.redis import RedisBackend
from scrapy_extension.backends.sqs import SqsBackend
from scrapy_extension.exceptions import ConfigurationError, QueueError
from scrapy_extension.settings import ElasticSearchSettings, PulsarSettings

_MARKER = "AKIA-R9-COVERAGE-BACKENDS-SECRET-MARKER"


@pytest.fixture(autouse=True)
def _clean_registry() -> Any:
    ConnectionManager.clear_registry()
    yield
    ConnectionManager.clear_registry()


# ---------------------------------------------------------------------------
# ConnectionManager: legacy lease adoption and registry rollback repair
# ---------------------------------------------------------------------------


def test_legacy_lease_adoption_skips_restore_when_handoff_pop_is_interrupted() -> None:
    manager = ConnectionManager.get_manager(
        "redis", {"host": "adopt-handoff-interrupt"}
    )
    token = next(iter(manager._legacy_acquires))

    class _InterruptingPopList(list[object]):
        def pop(self, index: int = -1) -> object:
            del index
            raise KeyboardInterrupt("legacy handoff pop interrupted")

    original = manager._legacy_acquire_handoffs[threading.get_ident()]
    manager._legacy_acquire_handoffs[threading.get_ident()] = _InterruptingPopList(
        original
    )
    try:
        with pytest.raises(KeyboardInterrupt, match="legacy handoff pop interrupted"):
            ConnectionManager._adopt_latest_legacy_lease(manager)
    finally:
        manager._legacy_acquire_handoffs[threading.get_ident()] = original

    assert token in manager._legacy_acquires
    assert token in manager._active_acquires
    manager.close()
    assert manager._retired is True


class _InterruptingManagers(OrderedDict[str, ConnectionManager]):
    """Registry mapping that interrupts either before or after storing."""

    def __init__(self, *, store_before_raise: bool) -> None:
        super().__init__()
        self._store_before_raise = store_before_raise
        self._arms = 1

    def __setitem__(self, key: str, value: ConnectionManager) -> None:
        if self._store_before_raise:
            super().__setitem__(key, value)
        if self._arms:
            self._arms -= 1
            raise KeyboardInterrupt("registry publication interrupted")
        if not self._store_before_raise:
            super().__setitem__(key, value)


def test_registry_rollback_disposes_unpublished_candidate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    managers = _InterruptingManagers(store_before_raise=False)
    monkeypatch.setattr(ConnectionManager, "_managers", managers)

    with pytest.raises(KeyboardInterrupt, match="registry publication interrupted"):
        ConnectionManager.get_manager("redis", {"host": "rollback-before-store"})

    assert ConnectionManager._managers == {}
    assert ConnectionManager._manager_constructions == {}
    assert ConnectionManager._manager_construction_owners == set()
    assert ConnectionManager._pending_release_leases == []
    assert ConnectionManager._pending_release_managers == []

    monkeypatch.setattr(ConnectionManager, "_managers", OrderedDict())
    manager = ConnectionManager.get_manager("redis", {"host": "rollback-before-store"})
    assert manager._users == 1
    manager.close()


def test_registry_rollback_removes_published_candidate_after_store(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    managers = _InterruptingManagers(store_before_raise=True)
    monkeypatch.setattr(ConnectionManager, "_managers", managers)

    with pytest.raises(KeyboardInterrupt, match="registry publication interrupted"):
        ConnectionManager.get_manager("redis", {"host": "rollback-after-store"})

    assert ConnectionManager._managers == {}
    assert ConnectionManager._manager_constructions == {}
    assert ConnectionManager._manager_construction_owners == set()
    assert ConnectionManager._pending_release_leases == []
    assert ConnectionManager._pending_release_managers == []

    monkeypatch.setattr(ConnectionManager, "_managers", OrderedDict())
    manager = ConnectionManager.get_manager("redis", {"host": "rollback-after-store"})
    assert manager._users == 1
    manager.close()


class _FailingOnceEvent:
    def __init__(self) -> None:
        self._event = threading.Event()
        self._remaining = 1

    def set(self) -> None:
        if self._remaining:
            self._remaining -= 1
            raise KeyboardInterrupt("publication wake interrupted")
        self._event.set()

    def is_set(self) -> bool:
        return self._event.is_set()

    def wait(self, timeout: float | None = None) -> bool:
        return self._event.wait(timeout)


def test_registry_rollback_handles_popped_gate_and_publish_victims(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stale = ConnectionManager("redis", {"host": "orphaned-victim"})
    ConnectionManager._managers["orphaned-key"] = stale
    monkeypatch.setattr(ConnectionManager, "MAX_MANAGERS", 1)

    original_attempt = manager_module._ManagerConstructionAttempt

    class _InterruptingAttempt(original_attempt):
        def __init__(self, owner: int, epoch: int) -> None:
            super().__init__(owner, epoch)
            self.event = _FailingOnceEvent()

    monkeypatch.setattr(
        manager_module, "_ManagerConstructionAttempt", _InterruptingAttempt
    )

    with pytest.raises(KeyboardInterrupt, match="publication wake interrupted"):
        ConnectionManager.get_manager("redis", {"host": "rollback-publish-victim"})

    assert ConnectionManager._managers == {}
    assert ConnectionManager._manager_constructions == {}
    assert ConnectionManager._manager_construction_owners == set()
    assert stale._retired is True
    assert stale._retirement_complete is True


def test_registry_rollback_exhausts_bounded_repair_attempts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original_lock = ConnectionManager._registry_lock

    class _RollbackInterruptLock:
        def __init__(self, inner: Any) -> None:
            self._inner = inner
            self.remaining = 0
            self.failures = 0
            self.entries = 0

        def __enter__(self) -> Any:
            self.entries += 1
            if self.remaining:
                self.remaining -= 1
                self.failures += 1
                raise KeyboardInterrupt("rollback lock interrupted")
            return self._inner.__enter__()

        def __exit__(self, *exc: Any) -> Any:
            return self._inner.__exit__(*exc)

    proxy = _RollbackInterruptLock(original_lock)
    monkeypatch.setattr(ConnectionManager, "_registry_lock", proxy)
    monkeypatch.setattr(ConnectionManager, "_manager_constructions", {})
    monkeypatch.setattr(ConnectionManager, "_manager_construction_owners", set())
    original_init = ConnectionManager.__init__

    def failing_init(self: ConnectionManager, *args: Any, **kwargs: Any) -> None:
        del self, args, kwargs
        proxy.remaining = 2
        raise RuntimeError("construction failed")

    monkeypatch.setattr(ConnectionManager, "__init__", failing_init)
    with pytest.raises(RuntimeError, match="construction failed"):
        ConnectionManager.get_manager("redis", {"host": "rollback-lock-exhaust"})

    assert proxy.failures == 2
    assert proxy.entries >= 4
    assert len(ConnectionManager._manager_constructions) == 1


def test_forced_disconnect_publishes_teardown_failure_after_lock_exhaustion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manager = ConnectionManager("redis", {"host": "forced-lock-exhaust"})
    original_lock = ConnectionManager._registry_lock

    class _AlwaysInterruptLock:
        def __init__(self, inner: Any) -> None:
            self._inner = inner
            self.failures = 0
            self.entries = 0

        def __enter__(self) -> Any:
            self.entries += 1
            if self.failures < 2:
                self.failures += 1
                raise KeyboardInterrupt("forced lock interrupted")
            return self._inner.__enter__()

        def __exit__(self, *exc: Any) -> Any:
            return self._inner.__exit__(*exc)

    proxy = _AlwaysInterruptLock(original_lock)
    monkeypatch.setattr(ConnectionManager, "_registry_lock", proxy)

    ConnectionManager._disconnect_backend_safely(manager)

    assert proxy.failures == 2
    assert proxy.entries >= 3
    assert manager._retired is True
    assert manager._retirement_complete is True


# ---------------------------------------------------------------------------
# ConnectionManager: lazy attempt publication edge cases
# ---------------------------------------------------------------------------


class _VanishingErrorAttempt(manager_module._ConnectionAttempt):
    """Attempt whose error disappears between the guard and the read."""

    def __init__(self) -> None:
        super().__init__()
        self._error_reads = 0
        self._stored_error: BaseException | None = None

    @property
    def error(self) -> BaseException | None:
        self._error_reads += 1
        if self._error_reads == 1:
            return ValueError("transient attempt error")
        return self._stored_error

    @error.setter
    def error(self, value: BaseException | None) -> None:
        self._stored_error = value


def test_complete_lazy_attempt_tolerates_error_cleared_between_checks() -> None:
    manager = ConnectionManager("redis", {"host": "lazy-vanishing-error"})
    attempt = _VanishingErrorAttempt()
    attempt.event.set()

    assert manager._complete_lazy_connection_attempt(attempt, None) is None
    assert attempt.published is True
    assert attempt._error_reads >= 2


def test_complete_lazy_attempt_clears_flag_only_for_current_connecting_attempt() -> (
    None
):
    manager = ConnectionManager("redis", {"host": "lazy-stale-attempt"})
    manager._backend = object()  # type: ignore[assignment]
    attempt = manager_module._ConnectionAttempt()

    assert manager._complete_lazy_connection_attempt(attempt, None) is None
    assert attempt.published is True
    assert attempt.event.is_set() is True
    assert attempt.error is None


# ---------------------------------------------------------------------------
# ConnectionManager: clear_registry repair drains survive hostile cleanup
# ---------------------------------------------------------------------------


def test_clear_registry_suppresses_construction_wake_failures(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    error = KeyboardInterrupt("construction wake interrupted")

    class _RaisingEvent:
        def __init__(self) -> None:
            self.calls = 0

        def set(self) -> None:
            self.calls += 1
            raise error

    attempt = SimpleNamespace(event=_RaisingEvent())
    monkeypatch.setattr(
        ConnectionManager, "_manager_constructions", {"pending-key": attempt}
    )

    with pytest.raises(KeyboardInterrupt) as exc_info:
        ConnectionManager.clear_registry()

    assert exc_info.value is error
    assert attempt.event.calls == 2
    assert ConnectionManager._manager_constructions == {}


def test_clear_registry_suppresses_failed_release_forget_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    released: list[object] = []
    closed: list[object] = []
    forget_lease_calls: list[object] = []
    forget_manager_calls: list[object] = []

    class _Lease:
        def release(self) -> None:
            released.append(self)

    class _Manager:
        def close(self) -> None:
            closed.append(self)

    lease = _Lease()
    pending_manager = _Manager()
    monkeypatch.setattr(ConnectionManager, "_pending_release_leases", [lease])
    monkeypatch.setattr(
        ConnectionManager, "_pending_release_managers", [pending_manager]
    )

    def _raise_forget_lease(cls: type[ConnectionManager], value: object) -> None:
        del cls
        forget_lease_calls.append(value)
        raise KeyboardInterrupt("forget lease interrupted")

    def _raise_forget_manager(cls: type[ConnectionManager], value: object) -> None:
        del cls
        forget_manager_calls.append(value)
        raise KeyboardInterrupt("forget manager interrupted")

    monkeypatch.setattr(
        ConnectionManager, "_forget_failed_lease", classmethod(_raise_forget_lease)
    )
    monkeypatch.setattr(
        ConnectionManager, "_forget_failed_manager", classmethod(_raise_forget_manager)
    )

    ConnectionManager.clear_registry()

    assert released == [lease]
    assert closed == [pending_manager]
    assert forget_lease_calls == [lease]
    assert forget_manager_calls == [pending_manager]
    assert ConnectionManager._pending_release_leases == []
    assert ConnectionManager._pending_release_managers == []


# ---------------------------------------------------------------------------
# Redis sentinel cleanup guards
# ---------------------------------------------------------------------------


class _CloseHandle:
    def __init__(self) -> None:
        self.closed = 0

    def close(self) -> None:
        self.closed += 1


class _HostileSentinelSentinelsSignal:
    def __init__(self, error: BaseException) -> None:
        self._error = error
        self.sentinels_attempts = 0

    @property
    def sentinels(self) -> Any:
        self.sentinels_attempts += 1
        raise self._error


class _HostileSentinelBothSignals:
    def __init__(
        self, close_error: BaseException, sentinels_error: BaseException
    ) -> None:
        self._close_error = close_error
        self._sentinels_error = sentinels_error
        self.close_attempts = 0
        self.sentinels_attempts = 0

    @property
    def close(self) -> Any:
        self.close_attempts += 1
        raise self._close_error

    @property
    def sentinels(self) -> Any:
        self.sentinels_attempts += 1
        raise self._sentinels_error


class _ExplodingControls:
    """Custom iterable that reports an exact list type through a patched probe."""

    def __init__(self, error: BaseException) -> None:
        self._error = error

    def __iter__(self) -> Any:
        raise self._error


class _ExplodingControlsSentinel:
    def __init__(self, controls: Any) -> None:
        self.sentinels = controls


class _HostileCloseControlsSentinel:
    def __init__(
        self,
        close_error: BaseException,
        controls: Any,
    ) -> None:
        self._close_error = close_error
        self.sentinels = controls
        self.close_attempts = 0

    @property
    def close(self) -> Any:
        self.close_attempts += 1
        raise self._close_error


def _report_controls_as_exact_list(
    monkeypatch: pytest.MonkeyPatch,
    controls: Any,
) -> None:
    original_type = type

    def fake_type(value: object) -> type:
        if value is controls:
            return list
        return original_type(value)

    monkeypatch.setattr(redis_module, "type", fake_type, raising=False)


def test_close_handles_reraises_sentinels_property_signal() -> None:
    master = _CloseHandle()
    error = KeyboardInterrupt("sentinels property interrupted")
    sentinel = _HostileSentinelSentinelsSignal(error)

    with pytest.raises(KeyboardInterrupt) as exc_info:
        RedisBackend._close_handles(master, master, sentinel)  # type: ignore[arg-type]

    assert exc_info.value is error
    assert sentinel.sentinels_attempts == 1
    assert master.closed == 1


def test_close_handles_preserves_first_signal_when_both_probes_interrupt() -> None:
    master = _CloseHandle()
    close_error = KeyboardInterrupt("close property interrupted")
    sentinels_error = KeyboardInterrupt("sentinels property interrupted")
    sentinel = _HostileSentinelBothSignals(close_error, sentinels_error)

    with pytest.raises(KeyboardInterrupt) as exc_info:
        RedisBackend._close_handles(master, master, sentinel)  # type: ignore[arg-type]

    assert exc_info.value is close_error
    assert exc_info.value is not sentinels_error
    assert sentinel.close_attempts == 1
    assert sentinel.sentinels_attempts == 1
    assert master.closed == 1


def test_close_handles_suppresses_interrupted_sentinel_controls_extension(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    master = _CloseHandle()
    control = _CloseHandle()
    controls = _ExplodingControls(RuntimeError(_MARKER))
    sentinel = _ExplodingControlsSentinel(controls)
    _report_controls_as_exact_list(monkeypatch, controls)
    debug_calls: list[str] = []
    monkeypatch.setattr(
        redis_module.logger,
        "debug",
        lambda message, *args, **kwargs: debug_calls.append(message),
    )

    RedisBackend._close_handles(master, master, sentinel)  # type: ignore[arg-type]

    assert master.closed == 1
    assert control.closed == 0
    assert debug_calls == ["Suppressed redis cleanup error"]


def test_close_handles_reraises_controls_extension_signal_after_closing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    master = _CloseHandle()
    control = _CloseHandle()
    interrupt = KeyboardInterrupt("controls extension interrupted")
    controls = _ExplodingControls(interrupt)
    sentinel = _ExplodingControlsSentinel(controls)
    _report_controls_as_exact_list(monkeypatch, controls)

    with pytest.raises(KeyboardInterrupt) as exc_info:
        RedisBackend._close_handles(master, master, sentinel)  # type: ignore[arg-type]

    assert exc_info.value is interrupt
    assert master.closed == 1
    assert control.closed == 0


def test_close_handles_preserves_close_signal_over_controls_extension_signal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    master = _CloseHandle()
    control = _CloseHandle()
    close_error = KeyboardInterrupt("close property interrupted")
    extend_error = KeyboardInterrupt("controls extension interrupted")
    controls = _ExplodingControls(extend_error)
    sentinel = _HostileCloseControlsSentinel(close_error, controls)
    _report_controls_as_exact_list(monkeypatch, controls)

    with pytest.raises(KeyboardInterrupt) as exc_info:
        RedisBackend._close_handles(master, master, sentinel)  # type: ignore[arg-type]

    assert exc_info.value is close_error
    assert exc_info.value is not extend_error
    assert sentinel.close_attempts == 1
    assert master.closed == 1
    assert control.closed == 0


# ---------------------------------------------------------------------------
# Pulsar close deduplication, SDK None returns, and ack/nack reentrancy
# ---------------------------------------------------------------------------


def test_pulsar_run_bounded_close_tasks_deduplicates_aliased_handles() -> None:
    backend = PulsarBackend(PulsarSettings())
    handle = _CloseHandle()

    errors, timeout_count = backend._run_bounded_close_tasks(
        handle,
        handle,
        deadline=time.monotonic() + 5.0,
        report_timeout=False,
    )

    assert errors == []
    assert timeout_count == 0
    assert handle.closed == 1


def test_pulsar_producer_for_rejects_none_producer() -> None:
    backend = PulsarBackend(PulsarSettings())
    client = MagicMock(name="pulsar-client")
    client.create_producer.return_value = None
    backend._client = client
    try:
        with pytest.raises(QueueError) as exc_info:
            backend._producer_for("scrapy-jobs")
    finally:
        backend._client = None

    assert exc_info.value.operation == "push"
    assert str(exc_info.value) == (
        "Failed to create Pulsar producer: client returned None"
    )


def test_pulsar_receive_pump_skips_receive_thread_clear_when_reassigned(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    backend = PulsarBackend(PulsarSettings())
    pump = pulsar_module._PulsarReceivePump(
        topic="scrapy-jobs",
        client=object(),
        snapshot=None,
        generation=0,
        capacity=1,
    )

    def subscribe(pump_arg: Any) -> None:
        assert pump_arg is pump
        pump.receive_thread = None
        return None

    monkeypatch.setattr(backend, "_subscribe_pump_consumer", subscribe)
    backend._run_receive_pump(pump)

    assert pump.receive_thread is None


def test_pulsar_nack_token_stale_discards_in_flight_token() -> None:
    backend = PulsarBackend(PulsarSettings())
    consumer = MagicMock(name="pulsar-consumer")
    token = _PulsarAckToken(
        object(),
        "scrapy-jobs",
        consumer,
        generation=1,
        owner=backend,
    )
    backend._in_flight.add(token)

    backend._nack_token(token)

    assert token._settlement_state == "stale"
    assert token not in backend._in_flight
    consumer.negative_acknowledge.assert_not_called()


def _publish_pulsar_generation(
    backend: PulsarBackend,
    client: Any,
    consumer: Any,
    topic: str = "scrapy-jobs",
) -> None:
    backend._client = client
    backend._lifecycle_generation = 1
    backend._consumers[topic] = consumer
    backend._consumer = consumer
    backend._subscribed_topic = topic
    backend._connection_snapshot = backend._capture_connection_snapshot()
    with backend._lifecycle_lock:
        backend._publish_generation_locked()


def test_pulsar_reentrant_ack_while_settling_skips_discard() -> None:
    backend = PulsarBackend(PulsarSettings())
    client = MagicMock(name="pulsar-client")
    consumer = MagicMock(name="pulsar-consumer")
    _publish_pulsar_generation(backend, client, consumer)
    token = _PulsarAckToken(
        object(),
        "scrapy-jobs",
        consumer,
        generation=1,
        owner=backend,
    )
    backend._in_flight.add(token)
    nested: list[str] = []

    def acknowledge_callback(_message_id: object) -> None:
        backend._consumers.clear()
        nested.append("nested")
        backend.ack("jobs", token=token)

    consumer.acknowledge.side_effect = acknowledge_callback

    backend.ack("jobs", token=token)

    assert nested == ["nested"]
    assert token._settlement_state == "acked"
    assert token not in backend._in_flight
    consumer.acknowledge.assert_called_once_with(token.message_id)


def test_pulsar_reentrant_nack_while_settling_skips_discard() -> None:
    backend = PulsarBackend(PulsarSettings())
    client = MagicMock(name="pulsar-client")
    consumer = MagicMock(name="pulsar-consumer")
    _publish_pulsar_generation(backend, client, consumer)
    token = _PulsarAckToken(
        object(),
        "scrapy-jobs",
        consumer,
        generation=1,
        owner=backend,
    )
    backend._in_flight.add(token)
    nested: list[str] = []

    def nack_callback(_message_id: object) -> None:
        backend._consumers.clear()
        nested.append("nested")
        backend.nack("jobs", token=token)

    consumer.negative_acknowledge.side_effect = nack_callback

    backend.nack("jobs", token=token)

    assert nested == ["nested"]
    assert token._settlement_state == "nacked"
    assert token not in backend._in_flight
    consumer.negative_acknowledge.assert_called_once_with(token.message_id)


def test_pulsar_ensure_consumer_rejects_none_subscription() -> None:
    backend = PulsarBackend(PulsarSettings())
    client = MagicMock(name="pulsar-client")
    client.subscribe.return_value = None
    backend._client = client
    try:
        with pytest.raises(QueueError) as exc_info:
            backend._ensure_consumer("scrapy-jobs")
    finally:
        backend._client = None

    assert exc_info.value.operation == "pop"
    assert str(exc_info.value) == (
        "Failed to subscribe to Pulsar topic: client returned None"
    )


def test_pulsar_ensure_consumer_publishes_successful_subscription() -> None:
    backend = PulsarBackend(PulsarSettings())
    client = MagicMock(name="pulsar-client")
    consumer = MagicMock(name="pulsar-consumer")
    client.subscribe.return_value = consumer
    backend._client = client
    try:
        assert backend._ensure_consumer("scrapy-jobs") is consumer
        assert backend._consumers["scrapy-jobs"] is consumer
        assert backend._consumer is consumer
        assert backend._subscribed_topic == "scrapy-jobs"
    finally:
        backend._client = None


# ---------------------------------------------------------------------------
# SQS queue helper guards and clear-before-send lifecycle barrier
# ---------------------------------------------------------------------------


def test_sqs_is_queue_missing_requires_exact_mapping_response() -> None:
    assert sqs_module._is_queue_missing(RuntimeError("missing queue")) is False
    assert (
        sqs_module._is_queue_missing(SimpleNamespace(response=["not", "a", "dict"]))
        is False
    )
    assert (
        sqs_module._is_queue_missing(
            SimpleNamespace(
                response={"Error": {"Code": "AWS.SimpleQueueService.NonExistentQueue"}}
            )
        )
        is True
    )


def test_sqs_lifecycle_operation_tracks_reentrant_thread_depth() -> None:
    lifecycle = sqs_module._SqsQueueLifecycle()
    thread_id = threading.get_ident()

    with lifecycle.operation() as outer_epoch:
        assert outer_epoch == 0
        with lifecycle.operation() as inner_epoch:
            assert inner_epoch == 0
            assert lifecycle._active_threads[thread_id] == 2
        assert lifecycle._active_threads[thread_id] == 1

    assert lifecycle._active_operations == 0
    assert lifecycle._active_threads == {}


def test_sqs_lifecycle_destructive_operation_rejects_same_thread_reentry() -> None:
    lifecycle = sqs_module._SqsQueueLifecycle()

    with lifecycle.destructive_operation() as epoch:
        assert epoch == 1
        with pytest.raises(QueueError, match="already active on this thread"):
            with lifecycle.destructive_operation():
                pass

    assert lifecycle._clearing is False
    assert lifecycle._clearing_owner is None


def test_sqs_lifecycle_destructive_operation_waits_for_other_thread_clear(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lifecycle = sqs_module._SqsQueueLifecycle()
    thread_id = threading.get_ident()
    lifecycle._clearing = True
    lifecycle._clearing_owner = thread_id + 1
    waits: list[float | None] = []

    def release_other_clear(timeout: float | None = None) -> bool:
        waits.append(timeout)
        lifecycle._clearing = False
        lifecycle._clearing_owner = None
        return True

    monkeypatch.setattr(lifecycle._condition, "wait", release_other_clear)

    with lifecycle.destructive_operation() as epoch:
        assert epoch == 1
        assert lifecycle._clearing is True
        assert lifecycle._clearing_owner == thread_id

    assert waits == [None]
    assert lifecycle._clearing is False
    assert lifecycle._clearing_owner is None


def test_sqs_verify_v2_queue_owner_rejects_non_mapping_response() -> None:
    generation = SimpleNamespace(
        snapshot=SimpleNamespace(queue_name_prefix="scrapy-"),
        client=SimpleNamespace(list_queue_tags=lambda **_kwargs: ["not", "a", "dict"]),
    )

    with pytest.raises(QueueError) as exc_info:
        SqsBackend._verify_v2_queue_owner(
            generation,  # type: ignore[arg-type]
            "https://sqs.test/queue",
            "jobs",
            operation="push",
        )

    assert exc_info.value.operation == "push"
    assert str(exc_info.value) == "SQS v2 queue ownership could not be verified."
    assert isinstance(exc_info.value.__cause__, TypeError)


# ---------------------------------------------------------------------------
# Elasticsearch host authority bracket and percent-zone guards
# ---------------------------------------------------------------------------


def test_elasticsearch_rejects_bracket_authority_failing_bracketed_shape(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    parsed = SimpleNamespace(
        scheme="http",
        netloc="[::1",
        hostname="::1",
        username=None,
        password=None,
        port=None,
        query="",
        fragment="",
    )
    monkeypatch.setattr(es_settings_module, "urlsplit", lambda _host: parsed)

    with pytest.raises(ConfigurationError) as exc_info:
        ElasticSearchSettings(hosts=["http://[::1"], allow_remote_plaintext=True)

    assert exc_info.value.setting_name == "hosts"
    assert str(exc_info.value) == (
        "each hosts entry must contain a valid network authority."
    )


def test_elasticsearch_revalidates_ipv6_percent_zone_encoding(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[object, object]] = []

    def changing_percent_encoding(netloc: object, hostname: object) -> bool:
        calls.append((netloc, hostname))
        return len(calls) == 1

    monkeypatch.setattr(
        es_settings_module,
        "_has_safe_host_percent_encoding",
        changing_percent_encoding,
    )
    host = "https://[fe80::1%25eth0]:9200"

    with pytest.raises(ConfigurationError) as exc_info:
        ElasticSearchSettings(hosts=[host], allow_remote_plaintext=True)

    assert exc_info.value.setting_name == "hosts"
    assert str(exc_info.value) == (
        "each hosts entry must contain a valid network authority."
    )
    assert len(calls) == 2
    assert calls[0] == calls[1]
