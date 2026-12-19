"""Focused contract-coverage regressions (round 2).

Exercises uncovered safety invariants across endpoint/config validation,
redaction fail-closed paths, proxy/plugin weak-reference fallbacks, queue
close-waiter drain recovery, work-stealing rescan contracts, snapshot
maintenance fencing, and async admission/settlement state machines.
"""

from __future__ import annotations

import base64
from datetime import date, datetime
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from hypothesis import given
from hypothesis import settings as hyp_settings
from hypothesis import strategies as st
from pydantic import SecretBytes, SecretStr
from twisted.internet.defer import succeed

import scrapy_extension.pipeline.pipeline as pipeline_module
import scrapy_extension.schedule.scheduler as scheduler_module
from scrapy_extension.backends._json_codec import _json_default
from scrapy_extension.backends.base import (
    QueueBackend,
    _get_mode_text,
    _safe_diagnostic_value,
)
from scrapy_extension.backends.circuit_breaker import (
    BreakerState,
    CircuitBreaker,
    wrap_queue_backend,
)
from scrapy_extension.backends.physical_naming import kafka_physical_topic_name
from scrapy_extension.dupefilter.dupefilter import BackendDupeFilter
from scrapy_extension.dupefilter.filters.memory_filter import MemoryMembershipFilter
from scrapy_extension.exceptions import ConfigurationError, QueueError
from scrapy_extension.exceptions.base import _redact_message
from scrapy_extension.pipeline.pipeline import BackendPipeline
from scrapy_extension.queue.queue import (
    _STRATEGY_CLEANUP_FAILED,
    _STRATEGY_CLEANUP_NOT_STARTED,
    _STRATEGY_CLEANUP_STARTED,
    _STRATEGY_CLEANUP_SUCCEEDED,
    BackendQueue,
)
from scrapy_extension.queue.snapshot import (
    SnapshotRepository,
    SnapshotRepositoryError,
)
from scrapy_extension.queue.strategies.work_stealing import WorkStealingQueueStrategy
from scrapy_extension.schedule.scheduler import BackendScheduler
from scrapy_extension.settings import KafkaTopicNameGeneration, Settings
from scrapy_extension.settings._endpoint_validation import parse_host_port_authority
from scrapy_extension.settings.mongodb import (
    MongoDBMode,
    _mongodb_endpoints_are_loopback,
)
from scrapy_extension.settings.redis import (
    RedisMode,
    _credential_has_content,
    validate_redis_transport_security,
)

_REDACTED = "***REDACTED***"
_SNAPSHOT_KEY = "queue:snapshot:v3:0::1:q"
_MANIFEST_SCHEMA = b"scrapy-extension.queue-strategy-snapshot"


# ---------------------------------------------------------------------------
# Endpoint authority grammar
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("value", "default_port", "expected"),
    [
        ("[2001:db8::1]", None, ("2001:db8::1", None)),
        ("[2001:db8::1]", 6650, ("2001:db8::1", 6650)),
        ("[::1]", None, ("::1", None)),
        ("[[2001:db8::1]]", None, None),
        ("[2001:db8::1]]", None, None),
        ("[2001:db8::1]:80]", None, None),
        ("[2001:db8::1]:", None, None),
    ],
)
def test_host_port_authority_rejects_malformed_brackets_and_handles_portless_ipv6(
    value: str,
    default_port: int | None,
    expected: tuple[str, int | None] | None,
) -> None:
    assert parse_host_port_authority(value, default_port=default_port) == expected


@hyp_settings(max_examples=100, deadline=None, derandomize=True)
@given(raw=st.text(max_size=30))
def test_host_port_authority_only_accepts_canonical_reparseable_ascii(
    raw: str,
) -> None:
    parsed = parse_host_port_authority(raw)
    if parsed is None:
        return
    host, port = parsed
    assert host
    assert host.isascii()
    assert not any(character.isspace() for character in host)
    assert all(ord(character) >= 32 and ord(character) != 127 for character in host)
    assert port is None or 1 <= port <= 65535
    canonical = f"[{host}]" if ":" in host else host
    if port is not None:
        canonical = f"{canonical}:{port}"
    assert parse_host_port_authority(canonical) == (host, port)


# ---------------------------------------------------------------------------
# Settings validation and credential boundaries
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "field_name",
    ["backpressure_pause_at", "backpressure_resume_at"],
)
@pytest.mark.parametrize("value", [True, "10", 1.5, [1]])
def test_backpressure_validator_rejects_non_integer_mutated_values(
    field_name: str, value: object
) -> None:
    settings = Settings.model_construct(**{field_name: value})

    with pytest.raises(ConfigurationError) as exc_info:
        settings._validate_backpressure_thresholds()  # noqa: SLF001

    assert exc_info.value.setting_name == field_name
    assert "must be an integer or None" in str(exc_info.value)


def test_redis_credential_probe_fails_closed_when_secret_accessor_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secret = SecretStr("configured-password")

    class _AccessorSignal(BaseException):
        pass

    signal = _AccessorSignal("secret accessor interrupted")

    def _raise(_self: SecretStr) -> str:
        raise signal

    monkeypatch.setattr(SecretStr, "get_secret_value", _raise)
    assert _credential_has_content(secret) is True

    with pytest.raises(ConfigurationError) as exc_info:
        validate_redis_transport_security(
            mode=RedisMode.STANDALONE,
            host="redis.internal",
            username=None,
            password=secret,
            sentinel_username=None,
            sentinel_password=None,
            ssl_enabled=False,
            ssl_cafile=None,
            ssl_certfile=None,
            ssl_keyfile=None,
            ssl_check_hostname=True,
        )
    assert exc_info.value.setting_name == "ssl_enabled"


@pytest.mark.parametrize(
    ("mode", "uri", "replica_set_members", "mongos_routers", "expected"),
    [
        ("standalone", "mongodb://localhost:27017", [], [], False),
        (MongoDBMode.STANDALONE, 123, [], [], False),
        (MongoDBMode.REPLICA_SET, "mongodb://localhost:27017", "bad", [], False),
        (
            MongoDBMode.REPLICA_SET,
            "mongodb+srv://cluster.example",
            [],
            [],
            False,
        ),
        (MongoDBMode.REPLICA_SET, "mongodb://localhost:27017", [], [], True),
        (
            MongoDBMode.SHARDED_CLUSTER,
            "mongodb://localhost:27017",
            [],
            "bad",
            False,
        ),
        (
            MongoDBMode.SHARDED_CLUSTER,
            "mongodb+srv://cluster.example",
            [],
            [],
            False,
        ),
        (
            MongoDBMode.SHARDED_CLUSTER,
            "mongodb://localhost:27017",
            [],
            ["127.0.0.1:27017"],
            True,
        ),
    ],
)
def test_mongodb_loopback_classification_fails_closed_for_malformed_topologies(
    mode: object,
    uri: object,
    replica_set_members: object,
    mongos_routers: object,
    expected: bool,
) -> None:
    assert (
        _mongodb_endpoints_are_loopback(
            mode,  # type: ignore[arg-type]
            uri,  # type: ignore[arg-type]
            replica_set_members,
            mongos_routers,
        )
        is expected
    )


# ---------------------------------------------------------------------------
# Redaction fail-closed boundaries
# ---------------------------------------------------------------------------


def test_redaction_fails_closed_for_invalid_utf8_bytes_subclass() -> None:
    class _OpaqueBytes(bytes):
        pass

    raw = _OpaqueBytes(b"\xff\xfe")
    assert _redact_message("invalid setting marker", raw) == "Invalid configuration."

    error = ConfigurationError(
        "invalid setting marker",
        setting_name="ordinary",
        setting_value=raw,
    )
    assert str(error) == "Invalid configuration."
    assert error.setting_value == _REDACTED


def test_base_diagnostic_helpers_fail_closed_for_non_string_values() -> None:
    assert _safe_diagnostic_value(object()) == "<redacted>"
    assert _safe_diagnostic_value(123) == "<redacted>"

    class _HostileMode:
        def __init__(self, error: Exception) -> None:
            self._error = error

        def __str__(self) -> str:
            raise self._error

    for error in (TypeError("bad mode"), ValueError("bad mode")):
        assert _get_mode_text(_HostileMode(error)) == "<invalid-mode>"


# ---------------------------------------------------------------------------
# Backend base contracts, naming, and JSON fallback codec
# ---------------------------------------------------------------------------


def test_kafka_legacy_v1_valid_topic_uses_literal_concatenation() -> None:
    assert (
        kafka_physical_topic_name(
            "scrapy-", "queue_1", KafkaTopicNameGeneration.LEGACY_V1
        )
        == "scrapy-queue_1"
    )


class _AtomicQueueBackend(QueueBackend):
    def __init__(self, popped: bytes | None) -> None:
        self.popped = popped
        self.pop_calls: list[tuple[str, float]] = []

    def push(self, queue_name: str, item: bytes, priority: float = 0.0) -> None:
        del queue_name, item, priority

    def pop(self, queue_name: str, timeout: float = 0.0) -> bytes | None:
        self.pop_calls.append((queue_name, timeout))
        return self.popped

    def queue_len(self, queue_name: str) -> int:
        del queue_name
        return 0

    def clear_queue(self, queue_name: str) -> None:
        del queue_name


def test_queue_backend_default_pop_with_ack_delegates_to_atomic_pop_without_token() -> (
    None
):
    backend = _AtomicQueueBackend(b"payload")

    assert backend.pop_with_ack("jobs", 1.25) == (b"payload", None)
    assert backend.pop_calls == [("jobs", 1.25)]

    backend.popped = None
    assert backend.pop_with_ack("jobs", 0.0) == (None, None)
    assert backend.pop_calls[-1] == ("jobs", 0.0)


def test_json_default_converts_temporal_binary_and_rejects_secret_wrappers() -> None:
    assert _json_default(datetime(2026, 1, 2, 3, 4, 5)) == {
        "__scrapy_extension_json_type__": "datetime",
        "data": "2026-01-02T03:04:05",
    }
    assert _json_default(date(2026, 1, 2)) == {
        "__scrapy_extension_json_type__": "date",
        "data": "2026-01-02",
    }
    raw = b"\x00\xff"
    assert _json_default(bytearray(raw)) == {
        "__scrapy_extension_json_type__": "bytes",
        "data": base64.b64encode(raw).decode("ascii"),
    }
    for secret in (SecretStr("secret-value"), SecretBytes(b"secret-value")):
        with pytest.raises(TypeError, match="cannot be JSON serialized"):
            _json_default(secret)


# ---------------------------------------------------------------------------
# Circuit-breaker proxy fallbacks for non-weakrefable plugin objects
# ---------------------------------------------------------------------------


class _NonWeakrefCallable:
    __slots__ = ("error", "result")

    def __init__(
        self, *, result: object = None, error: BaseException | None = None
    ) -> None:
        self.result = result
        self.error = error

    def __call__(self, *args: object, **kwargs: object) -> object:
        del args, kwargs
        if self.error is not None:
            raise self.error
        return self.result


class _NonWeakrefBackend:
    __slots__ = ("push", "queue_len")

    def __init__(self) -> None:
        self.push = _NonWeakrefCallable(result="pushed")
        self.queue_len = _NonWeakrefCallable(result=4)


class _PluginControlSignal(BaseException):
    pass


def test_queue_proxy_supports_non_weakrefable_plugin_backend_and_callables() -> None:
    marker = "slot-plugin-secret-marker"
    backend = _NonWeakrefBackend()
    backend.push = _NonWeakrefCallable(error=RuntimeError(marker))
    backend.queue_len = _NonWeakrefCallable(result=7)
    breaker = CircuitBreaker("slot-plugin", failure_threshold=3)
    proxy = wrap_queue_backend(backend, breaker)  # type: ignore[arg-type]

    assert proxy.queue_len("jobs") == 7

    with pytest.raises(QueueError) as exc_info:
        proxy.push("jobs", b"payload", 1.0)

    error = exc_info.value
    assert str(error) == "Backend operation failed."
    assert error.operation == "push"
    assert marker not in repr(error.args)
    assert marker not in repr(error.__dict__)
    assert marker not in str(error)
    assert breaker.failure_count == 1


def test_unprotected_proxy_preserves_plugin_control_exception_identity() -> None:
    signal = _PluginControlSignal("plugin control flow")
    backend = _NonWeakrefBackend()
    backend.queue_len = _NonWeakrefCallable(error=signal)
    breaker = CircuitBreaker("slot-signal")
    proxy = wrap_queue_backend(backend, breaker)  # type: ignore[arg-type]

    with pytest.raises(_PluginControlSignal) as exc_info:
        proxy.queue_len("jobs")

    assert exc_info.value is signal
    assert breaker.state is BreakerState.CLOSED
    assert breaker.failure_count == 0


# ---------------------------------------------------------------------------
# Queue close-waiter fail-closed recovery
# ---------------------------------------------------------------------------


def _queue_for_lifecycle() -> BackendQueue:
    manager = MagicMock(name="queue-manager")
    manager.get_storage_backend.side_effect = NotImplementedError("queue only")
    return BackendQueue(
        manager,
        "close-wait",
        queue_strategy=MagicMock(name="strategy"),
        monitor=MagicMock(name="monitor"),
    )


def test_dupefilter_open_interruption_rolls_back_opening_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    membership = MemoryMembershipFilter()
    dupefilter = BackendDupeFilter(None, membership_filter=membership)
    original = dupefilter._wait_for_quiescence_locked
    signal = KeyboardInterrupt("dupefilter open wait interrupted")

    def _interrupt(*args: object, **kwargs: object) -> None:
        del args, kwargs
        raise signal

    monkeypatch.setattr(dupefilter, "_wait_for_quiescence_locked", _interrupt)
    with pytest.raises(KeyboardInterrupt) as exc_info:
        dupefilter.open()

    assert exc_info.value is signal
    assert dupefilter._lifecycle_state == "new"
    assert dupefilter._open_owner_token is None
    assert dupefilter._opening is False
    assert dupefilter._opened is False

    monkeypatch.setattr(dupefilter, "_wait_for_quiescence_locked", original)
    dupefilter.open()
    assert dupefilter._lifecycle_state == "open"
    dupefilter.close("test")


def test_dupefilter_key_template_rejection_is_redacted_configuration_error() -> None:
    dupefilter = BackendDupeFilter(
        None,
        membership_filter=MemoryMembershipFilter(),
        key="dupefilter:{spider}",
    )
    spider = SimpleNamespace(name="tenant:private", crawler=None)

    with pytest.raises(ConfigurationError) as exc_info:
        dupefilter._resolve_spider_key(spider)  # noqa: SLF001

    error = exc_info.value
    assert error.setting_name == "SCRAPY_DUPEFILTER_KEY"
    assert error.setting_value == "dupefilter:{spider}"
    assert "tenant:private" not in str(error)
    assert "tenant:private" not in repr(error.__dict__)
    assert dupefilter.key == "dupefilter:{spider}"


def _arm_close_waiter(
    queue: BackendQueue, *, attempt: int, cleanup_state: str
) -> SimpleNamespace:
    owner = SimpleNamespace(active=True, thread_id=-2)
    queue._close_in_progress = True
    queue._close_attempt = attempt
    queue._close_owner_token = owner  # type: ignore[assignment]
    queue._strategy_cleanup_state = cleanup_state
    return owner


@pytest.mark.parametrize(
    ("cleanup_state", "message"),
    [
        (_STRATEGY_CLEANUP_NOT_STARTED, "checkpoint can be retried"),
        (_STRATEGY_CLEANUP_STARTED, "close is terminal"),
        (_STRATEGY_CLEANUP_FAILED, "close is terminal"),
    ],
)
def test_close_waiter_reclaims_dead_owner_and_reports_retryability(
    monkeypatch: pytest.MonkeyPatch,
    cleanup_state: str,
    message: str,
) -> None:
    queue = _queue_for_lifecycle()
    attempt = 7
    owner = _arm_close_waiter(queue, attempt=attempt, cleanup_state=cleanup_state)
    observed_timeouts: list[float | None] = []

    def _owner_unwinds(*, timeout: float | None = None) -> bool:
        observed_timeouts.append(timeout)
        owner.active = False
        return True

    monkeypatch.setattr(queue._operation_gate, "wait", _owner_unwinds)
    with queue._operation_gate:
        with pytest.raises(QueueError, match=message):
            queue._wait_for_close_attempt_locked(attempt)  # noqa: SLF001

    assert observed_timeouts == [0.05]
    assert attempt not in queue._close_attempt_waiters
    assert attempt not in queue._close_attempt_outcomes
    assert attempt not in queue._close_attempt_terminal


def test_close_waiter_preserves_control_exception_and_cleans_registration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    queue = _queue_for_lifecycle()
    attempt = 9
    _arm_close_waiter(
        queue,
        attempt=attempt,
        cleanup_state=_STRATEGY_CLEANUP_NOT_STARTED,
    )
    signal = KeyboardInterrupt("operator stopped close wait")

    def _interrupt(*, timeout: float | None = None) -> bool:
        del timeout
        raise signal

    monkeypatch.setattr(queue._operation_gate, "wait", _interrupt)
    with queue._operation_gate:
        with pytest.raises(KeyboardInterrupt) as exc_info:
            queue._wait_for_close_attempt_locked(attempt)  # noqa: SLF001

    assert exc_info.value is signal
    assert attempt not in queue._close_attempt_waiters
    assert attempt not in queue._close_attempt_outcomes
    assert attempt not in queue._close_attempt_terminal


def test_strategy_cleanup_outcome_publication_is_irreversible_once_terminal() -> None:
    queue = _queue_for_lifecycle()

    queue._strategy_cleanup_state = _STRATEGY_CLEANUP_SUCCEEDED
    queue._publish_strategy_cleanup_outcome(_STRATEGY_CLEANUP_FAILED)  # noqa: SLF001
    assert queue._strategy_cleanup_state == _STRATEGY_CLEANUP_SUCCEEDED

    queue._strategy_cleanup_state = _STRATEGY_CLEANUP_NOT_STARTED
    queue._publish_strategy_cleanup_outcome(_STRATEGY_CLEANUP_SUCCEEDED)  # noqa: SLF001
    assert queue._strategy_cleanup_state == _STRATEGY_CLEANUP_NOT_STARTED

    queue._strategy_cleanup_state = _STRATEGY_CLEANUP_STARTED
    queue._publish_strategy_cleanup_outcome(_STRATEGY_CLEANUP_FAILED)  # noqa: SLF001
    assert queue._strategy_cleanup_state == _STRATEGY_CLEANUP_FAILED
    queue._publish_strategy_cleanup_outcome(_STRATEGY_CLEANUP_SUCCEEDED)  # noqa: SLF001
    assert queue._strategy_cleanup_state == _STRATEGY_CLEANUP_FAILED


# ---------------------------------------------------------------------------
# Work-stealing rescan contracts
# ---------------------------------------------------------------------------


def _work_stealing_strategy(
    *, peer_ids: tuple[str, ...] = ("w2", "w3")
) -> tuple[WorkStealingQueueStrategy, MagicMock]:
    manager = MagicMock(name="ConnectionManager")
    manager.backend_type = "redis"
    backend = MagicMock(name="QueueBackend")
    backend.pop.return_value = None
    backend.pop_with_ack.return_value = (None, None)
    manager.get_queue_backend.return_value = backend
    strategy = WorkStealingQueueStrategy(
        manager,
        worker_id="w1",
        peer_ids=peer_ids,
        steal_timeout=0.05,
        name_generation="legacy_v1",
    )
    return strategy, backend


def test_work_stealing_without_peers_still_rescans_own_queue_after_wait() -> None:
    strategy, backend = _work_stealing_strategy(peer_ids=())

    assert strategy.pop("q", timeout=2.5) is None
    calls = backend.pop.call_args_list
    assert [call.args[0] for call in calls] == ["q:w1", "q:w1", "q:w1"]
    assert calls[0].args[1] == 0.0
    assert calls[1].args[1] > 0.0
    assert calls[2].args[1] == 0.0

    backend.reset_mock()
    assert strategy.pop_with_ack("q", timeout=2.5) == (None, None)
    ack_calls = backend.pop_with_ack.call_args_list
    assert [call.args[0] for call in ack_calls] == ["q:w1", "q:w1", "q:w1"]
    assert ack_calls[0].args[1] == 0.0
    assert ack_calls[1].args[1] > 0.0
    assert ack_calls[2].args[1] == 0.0


def test_work_stealing_ack_rescan_exhausts_peers_and_preserves_tombstone() -> None:
    strategy, backend = _work_stealing_strategy()
    backend.pop_with_ack.side_effect = [(None, None)] * 7

    assert strategy.pop_with_ack("q", timeout=2.5) == (None, None)
    calls = backend.pop_with_ack.call_args_list
    assert [call.args[0] for call in calls] == [
        "q:w1",
        "q:w2",
        "q:w3",
        "q:w1",
        "q:w1",
        "q:w2",
        "q:w3",
    ]
    assert [call.args[1] for call in calls[4:]] == [0.0, 0.0, 0.0]

    backend.reset_mock()
    backend.pop_with_ack.side_effect = [(None, None)] * 6 + [(None, "peer-tomb")]
    assert strategy.pop_with_ack("q", timeout=2.5) == (None, "peer-tomb")
    assert backend.pop_with_ack.call_count == 7


# ---------------------------------------------------------------------------
# Pipeline async item-admission termination
# ---------------------------------------------------------------------------


def _pipeline_with_spider() -> tuple[BackendPipeline, SimpleNamespace]:
    pipeline = BackendPipeline(MagicMock(name="pipeline-manager"))
    spider = SimpleNamespace(name="admission-spider", crawler=None)
    pipeline._opened = True
    pipeline._opened_spider = spider
    return pipeline, spider


def test_async_item_tail_rejection_releases_item_admission(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(pipeline_module, "reactor_is_running", lambda: True)
    submit = MagicMock(side_effect=AssertionError("item must not be submitted"))
    monkeypatch.setattr(pipeline_module, "defer_to_thread_ordered", submit)
    pipeline, spider = _pipeline_with_spider()
    rejection = RuntimeError("FIFO tail rejected admission")
    pipeline._async_tail = MagicMock(name="async-tail")
    pipeline._async_tail.addBoth.side_effect = rejection

    with pytest.raises(RuntimeError) as exc_info:
        pipeline.process_item({"value": 1}, spider)

    assert exc_info.value is rejection
    assert pipeline._pending_item_admissions == set()
    assert pipeline._active_store_count == 0
    submit.assert_not_called()


def test_async_item_settled_adapter_operation_releases_admission(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(pipeline_module, "reactor_is_running", lambda: True)

    def _ordered(function: object, *args: object, **kwargs: object):
        del function, args, kwargs
        return succeed("stored"), succeed("stored")

    monkeypatch.setattr(pipeline_module, "defer_to_thread_ordered", _ordered)
    pipeline, spider = _pipeline_with_spider()

    result = pipeline.process_item({"value": 1}, spider)

    assert result.called is True
    assert result.result == "stored"
    assert pipeline._pending_item_admissions == set()
    assert pipeline._active_store_count == 0


# ---------------------------------------------------------------------------
# Scheduler deferred replacement settlement recovery
# ---------------------------------------------------------------------------


def test_replacement_group_sync_settlement_failure_remains_retryable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(scheduler_module, "reactor_is_running", lambda: False)
    scheduler = BackendScheduler(MagicMock(name="scheduler-manager"))
    calls: list[str] = []

    def _ack_token(token: object, *, log_message: str | None = None) -> bool:
        del token, log_message
        calls.append("ack")
        if len(calls) == 1:
            raise RuntimeError("ack settlement unavailable")
        return True

    scheduler._ack_token = _ack_token  # type: ignore[method-assign]
    group = scheduler_module._DeferredReplacementAckGroup(scheduler, "source")

    with pytest.raises(RuntimeError, match="ack settlement unavailable"):
        group.seal()

    assert group._settlement_in_progress is False
    assert group._terminal is False

    group.seal()
    assert len(calls) == 2
    assert group._terminal is True
    assert group._settlement_in_progress is False


def test_replacement_group_async_settlement_failure_releases_in_progress_fence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(scheduler_module, "reactor_is_running", lambda: True)
    scheduler = BackendScheduler(MagicMock(name="scheduler-manager"))
    async_settle = MagicMock(
        side_effect=[RuntimeError("async settlement unavailable"), None]
    )
    scheduler._settle_token_async_ordered = async_settle  # type: ignore[method-assign]
    group = scheduler_module._DeferredReplacementAckGroup(scheduler, "source")

    with pytest.raises(RuntimeError, match="async settlement unavailable"):
        group.seal()

    assert group._settlement_in_progress is False
    assert group._terminal is False

    group.seal()
    assert async_settle.call_count == 2
    assert group._settlement_in_progress is False
    assert group._terminal is False


# ---------------------------------------------------------------------------
# Snapshot manifest marker and maintenance fail-closed paths
# ---------------------------------------------------------------------------


def test_gc_fails_closed_without_listing_when_manifest_is_unreadable() -> None:
    storage = MagicMock(name="snapshot-storage")
    storage.retrieve.return_value = (
        b'{"schema": "scrapy-extension.queue-strategy-snapshot"'
    )
    repository = SnapshotRepository(storage, max_bytes=32, chunk_bytes=4)

    with pytest.raises(SnapshotRepositoryError, match="manifest schema"):
        repository.gc(_SNAPSHOT_KEY, quiescent=True)

    storage.list_storage_keys.assert_not_called()
    storage.delete.assert_not_called()
    assert repository._maintenance_active is False


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (b'{  "schema":"' + _MANIFEST_SCHEMA, True),
        (b'{ \t"chunk_bytes":4', True),
        (b'{"schema"', True),
        (b'{"schema":not-json', False),
        (b'{"payload":{"nested":"escaped\\"quote"}}', False),
        (
            b'{"payload":{"nested":"escaped\\"quote"},"schema":"' + _MANIFEST_SCHEMA,
            True,
        ),
    ],
    ids=[
        "leading-whitespace",
        "whitespace-before-legacy-key",
        "truncated-after-schema-key",
        "unquoted-wrong-schema",
        "nested-escaped-string",
        "nested-escaped-before-schema",
    ],
)
def test_manifest_marker_scan_handles_whitespace_escapes_and_partial_schema(
    raw: bytes, expected: bool
) -> None:
    assert SnapshotRepository._has_current_manifest_marker(raw) is expected


def test_oversized_object_with_only_whitespace_is_rejected_as_invalid_schema() -> None:
    payload = b"{" + b" " * (64 * 1024 + 128)

    assert SnapshotRepository._decode_manifest(payload) == (
        None,
        "Snapshot manifest schema is invalid.",
    )
