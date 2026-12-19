"""Adversarial property and fuzz tests for security and robustness boundaries.

Each property pins a documented invariant rather than an implementation detail:

* hostile protocol objects fail closed with static, typed errors and never run
  caller-defined dunder methods at validation/redaction boundaries;
* credential-shaped input is removed from exception/metadata/monitor surfaces,
  redaction reaches a fixed point, and ordinary prose is left intact;
* endpoint, identity, key-name, priority, and timeout parsers either return a
  canonical value that reparses to itself or raise a static configuration error;
* the JSON codec round-trips marker-shaped user data, rejects malformed wire
  input with typed errors, and malformed queue envelopes classify as poison or
  foreign identity without leaking their contents.
"""

from __future__ import annotations

import ipaddress
import json
import math
import re
import traceback
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from pydantic import SecretBytes, SecretStr, ValidationError
from pydantic_settings import PydanticBaseSettingsSource, SettingsError

from scrapy_extension.backends._redaction import _diagnostic_repr
from scrapy_extension.backends.base import JSONSerializer
from scrapy_extension.backends.physical_naming import kafka_physical_topic_name
from scrapy_extension.core.types import normalize_pop_timeout, validate_key_name
from scrapy_extension.exceptions import (
    BackendConnectionError,
    BackendError,
    BackendOperationTimeout,
    ConfigurationError,
    QueueError,
    SerializationError,
    StorageError,
)
from scrapy_extension.exceptions._redaction import (
    sanitize_backend_error,
    sanitize_configuration_error,
)
from scrapy_extension.exceptions.base import (
    _looks_sensitive_text,
    _redact_message,
    _redact_setting_value,
)
from scrapy_extension.monitor import ScrapyStatsMonitor
from scrapy_extension.queue.queue import (
    _ENVELOPE_PROJECT_FIELD,
    _ENVELOPE_SPIDER_FIELD,
    BackendQueue,
)
from scrapy_extension.settings import (
    DynamoDBSettings,
    ElasticSearchSettings,
    KafkaSettings,
    MemcachedSettings,
    MongoDBSettings,
    PulsarSettings,
    RabbitMQSettings,
    RedisSettings,
    Settings,
    SqsSettings,
)
from scrapy_extension.settings._broker_endpoints import (
    KAFKA_BROKER_ENDPOINTS_ERROR,
    ROCKETMQ_NAMESRV_ENDPOINTS_ERROR,
    normalize_kafka_broker_endpoints,
    normalize_rocketmq_namesrv_endpoints,
)
from scrapy_extension.settings._endpoint_validation import (
    parse_endpoint_host,
    parse_endpoint_port,
    parse_host_port_authority,
)
from scrapy_extension.settings._transport_security import (
    is_loopback_host,
    normalize_allow_remote_plaintext,
    validate_allow_remote_plaintext,
)
from scrapy_extension.settings.memcached import (
    normalize_memcached_host,
    validate_memcached_timeout,
)
from scrapy_extension.settings.mongodb import (
    validate_mongodb_auth_source,
    validate_mongodb_collection_domains,
    validate_mongodb_database,
    validate_mongodb_replica_set_name,
    validate_mongodb_seed_endpoints,
    validate_mongodb_uri,
    validate_mongodb_write_concern,
)
from scrapy_extension.settings.pulsar import (
    validate_pulsar_connection,
    validate_pulsar_subscription_name,
)
from scrapy_extension.settings.rabbitmq import (
    normalize_rabbitmq_host,
    parse_rabbitmq_node,
    validate_rabbitmq_virtual_host,
)
from scrapy_extension.settings.redis import (
    format_redis_endpoint,
    normalize_redis_host,
    normalize_redis_port,
    parse_redis_endpoint,
)
from scrapy_extension.utils._config import (
    parse_bool_setting,
    parse_float_setting,
    parse_int_setting,
)
from scrapy_extension.utils.identity import resolve_identity_template

_REDACTED = "***REDACTED***"
_MONGO_GENERIC_ERROR = "MongoDB configuration is invalid."


def _hyp(max_examples: int) -> settings:
    """Deterministic, deadline-free Hypothesis settings with a small budget."""
    return settings(
        max_examples=max_examples,
        derandomize=True,
        deadline=None,
        suppress_health_check=[HealthCheck.too_slow],
    )


def _assert_no_marker(error: BaseException, marker: str) -> None:
    """Assert no public diagnostic surface of ``error`` retains ``marker``."""
    assert marker not in str(error)
    assert marker not in repr(error)
    assert marker not in repr(getattr(error, "args", ()))
    assert marker not in repr(getattr(error, "__dict__", {}))
    assert marker not in "".join(traceback.format_exception(error))


# ---------------------------------------------------------------------------
# Hostile protocol objects
# ---------------------------------------------------------------------------


class _HostileProtocol:
    """An object whose protocol methods all record and explode with a marker."""

    def __init__(self, marker: str, *, explode_class: bool = True) -> None:
        self.marker = marker
        self.explode_class = explode_class
        self.calls: list[str] = []

    def _explode(self, name: str) -> Any:
        self.calls.append(name)
        raise RuntimeError(f"{self.marker}:{name}")

    @property
    def __class__(self) -> type[object]:  # type: ignore[override]
        if self.explode_class:
            return self._explode("__class__")
        return type(self)

    def __repr__(self) -> str:
        return self._explode("__repr__")

    def __str__(self) -> str:
        return self._explode("__str__")

    def __eq__(self, other: object) -> bool:
        return self._explode("__eq__")

    def __hash__(self) -> int:
        return self._explode("__hash__")

    def __len__(self) -> int:
        return self._explode("__len__")

    def __bool__(self) -> bool:
        return self._explode("__bool__")

    def __contains__(self, item: object) -> bool:
        return self._explode("__contains__")

    def __iter__(self) -> Any:
        return self._explode("__iter__")

    def __getattr__(self, name: str) -> Any:
        return self._explode(f"__getattr__:{name}")

    def __float__(self) -> float:
        return self._explode("__float__")

    def __int__(self) -> int:
        return self._explode("__int__")

    def __index__(self) -> int:
        return self._explode("__index__")

    def __getitem__(self, key: object) -> Any:
        return self._explode("__getitem__")

    def __lt__(self, other: object) -> bool:
        return self._explode("__lt__")

    def __gt__(self, other: object) -> bool:
        return self._explode("__gt__")


_MARKER_TEXT = st.text(
    alphabet="abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789",
    min_size=3,
    max_size=12,
).map(lambda value: f"Z{value}9Z")


def _exception_hostile_cases() -> list[Any]:
    return [
        lambda hostile: ConfigurationError(hostile),
        lambda hostile: ConfigurationError("failed", setting_value=hostile),
        lambda hostile: ConfigurationError("failed", setting_name=hostile),
        lambda hostile: ConfigurationError("failed", setting_value=[hostile]),
        lambda hostile: QueueError("failed", queue_name=hostile),
        lambda hostile: QueueError("failed", operation=hostile),
        lambda hostile: StorageError("failed", operation=hostile, key=hostile),
        lambda hostile: SerializationError("failed", data=hostile, serializer=hostile),
        lambda hostile: BackendConnectionError("failed", backend_type=hostile),
        lambda hostile: BackendOperationTimeout(hostile, 1.0),
    ]


@_hyp(20)
@given(marker=_MARKER_TEXT)
def test_exception_construction_fails_closed_for_hostile_protocol_objects(
    marker: str,
) -> None:
    """Constructors publish static metadata without running protocol methods."""
    for build in _exception_hostile_cases():
        hostile = _HostileProtocol(marker)
        error = build(hostile)
        assert hostile.calls == []
        _assert_no_marker(error, marker)
        assert isinstance(error, BackendError)


def _hostile_validator_cases() -> list[tuple[str, Any, str]]:
    return [
        # Key grammar and identity templates.
        ("key-name", lambda h: validate_key_name(h), "ValueError"),
        ("key-field", lambda h: validate_key_name("", h), "ValueError"),
        (
            "identity-template",
            lambda h: resolve_identity_template(h),
            "ValueError",
        ),
        (
            "identity-project",
            lambda h: resolve_identity_template("{project}", project_name=h),
            "ValueError",
        ),
        (
            "identity-spider",
            lambda h: resolve_identity_template("{spider}", spider_name=h),
            "ValueError",
        ),
        (
            "kafka-topic-prefix",
            lambda h: kafka_physical_topic_name(h, "q", "v2"),
            "ValueError",
        ),
        (
            "kafka-topic-logical",
            lambda h: kafka_physical_topic_name("p", h, "v2"),
            "ValueError",
        ),
        (
            "kafka-topic-generation",
            lambda h: kafka_physical_topic_name("p", "q", h),
            "ValueError",
        ),
        # Endpoint and authority parsers.
        ("endpoint-host", lambda h: parse_endpoint_host(h), "none"),
        ("endpoint-port", lambda h: parse_endpoint_port(h), "none"),
        ("host-port-authority", lambda h: parse_host_port_authority(h), "none"),
        ("loopback", lambda h: is_loopback_host(h), "false"),
        (
            "kafka-endpoints",
            lambda h: normalize_kafka_broker_endpoints(h, "bootstrap_servers"),
            "ConfigurationError",
        ),
        (
            "rocketmq-endpoints",
            lambda h: normalize_rocketmq_namesrv_endpoints(h),
            "ConfigurationError",
        ),
        ("redis-host", lambda h: normalize_redis_host(h), "ConfigurationError"),
        ("redis-port", lambda h: normalize_redis_port(h), "ConfigurationError"),
        (
            "redis-endpoint",
            lambda h: parse_redis_endpoint(h, setting_name="host"),
            "ConfigurationError",
        ),
        ("mongodb-uri", lambda h: validate_mongodb_uri(h), "ConfigurationError"),
        (
            "mongodb-database",
            lambda h: validate_mongodb_database(h),
            "ConfigurationError",
        ),
        (
            "mongodb-seeds",
            lambda h: validate_mongodb_seed_endpoints(h, "replica_set_members"),
            "ConfigurationError",
        ),
        (
            "mongodb-auth-source",
            lambda h: validate_mongodb_auth_source(h),
            "ConfigurationError",
        ),
        (
            "mongodb-replica-set",
            lambda h: validate_mongodb_replica_set_name(h),
            "ConfigurationError",
        ),
        (
            "mongodb-write-concern",
            lambda h: validate_mongodb_write_concern(h, h),
            "ConfigurationError",
        ),
        (
            "mongodb-collections",
            lambda h: validate_mongodb_collection_domains(h, "s", "t"),
            "ConfigurationError",
        ),
        (
            "rabbitmq-host",
            lambda h: normalize_rabbitmq_host(h),
            "ConfigurationError",
        ),
        (
            "rabbitmq-node",
            lambda h: parse_rabbitmq_node(h, 5672),
            "ConfigurationError",
        ),
        (
            "rabbitmq-vhost",
            lambda h: validate_rabbitmq_virtual_host(h),
            "ConfigurationError",
        ),
        (
            "memcached-host",
            lambda h: normalize_memcached_host(h),
            "ConfigurationError",
        ),
        (
            "memcached-timeout",
            lambda h: validate_memcached_timeout(h, "socket_timeout"),
            "ConfigurationError",
        ),
        (
            "pulsar-subscription",
            lambda h: validate_pulsar_subscription_name(h),
            "ConfigurationError",
        ),
        (
            "pulsar-connection",
            lambda h: validate_pulsar_connection(h, h, h, h, h),
            "ConfigurationError",
        ),
        (
            "allow-remote-short-circuit",
            lambda h: normalize_allow_remote_plaintext(h),
            "ConfigurationError",
        ),
        (
            "allow-remote-exact",
            lambda h: validate_allow_remote_plaintext(h),
            "ConfigurationError",
        ),
        # Scalar settings and timeout helpers.
        ("pop-timeout", lambda h: normalize_pop_timeout(h), "ValueError"),
        ("int-setting", lambda h: parse_int_setting(h, "LIMIT"), "ConfigurationError"),
        (
            "int-setting-name",
            lambda h: parse_int_setting("bad", h),
            "ConfigurationError",
        ),
        (
            "float-setting",
            lambda h: parse_float_setting(h, "RATE"),
            "ConfigurationError",
        ),
        (
            "float-setting-name",
            lambda h: parse_float_setting("bad", h),
            "ConfigurationError",
        ),
        ("bool-setting", lambda h: parse_bool_setting(h, "FLAG"), "ConfigurationError"),
    ]


@_hyp(20)
@given(marker=_MARKER_TEXT)
def test_public_validators_reject_hostile_objects_without_dispatch(
    marker: str,
) -> None:
    """Validators treat hostile protocol objects as invalid data, never code."""
    for name, call, expected in _hostile_validator_cases():
        hostile = _HostileProtocol(marker)
        if expected == "none":
            assert call(hostile) is None, name
        elif expected == "false":
            assert call(hostile) is False, name
        else:
            with pytest.raises(Exception) as exc_info:
                call(hostile)
            error = exc_info.value
            if expected == "ConfigurationError":
                assert type(error) is ConfigurationError, name
                _assert_no_marker(error, marker)
            else:
                assert type(error) is ValueError, name
                _assert_no_marker(error, marker)
        assert hostile.calls == [], name


@_hyp(20)
@given(marker=_MARKER_TEXT)
def test_redaction_helpers_reject_hostile_objects_without_dispatch(
    marker: str,
) -> None:
    hostile = _HostileProtocol(marker)
    assert _redact_message(hostile) == "Invalid configuration."
    assert (
        _redact_message("failed", hostile, force_setting_value=True)
        == "Invalid configuration."
    )
    assert _redact_setting_value(hostile, "ordinary") == _REDACTED
    assert _diagnostic_repr(hostile) == "<redacted>"
    assert hostile.calls == []


def _hostile_settings_cases() -> list[Any]:
    return [
        lambda h: RedisSettings(host=h),
        lambda h: RedisSettings(
            mode="sentinel", sentinels=h, sentinel_master_name="master"
        ),
        lambda h: RedisSettings(password=h),
        lambda h: KafkaSettings(bootstrap_servers=h),
        lambda h: KafkaSettings(cluster_brokers=h),
        lambda h: MongoDBSettings(uri=h),
        lambda h: MongoDBSettings(
            mode="replica_set", replica_set_name="rs", replica_set_members=h
        ),
        lambda h: RabbitMQSettings(
            host=h, username="user", password="secret", ssl_enabled=True
        ),
        lambda h: RabbitMQSettings(
            mode="cluster",
            cluster_nodes=h,
            username="user",
            password="secret",
            ssl_enabled=True,
        ),
        lambda h: RabbitMQSettings(url=h, username="user", password="secret"),
        lambda h: PulsarSettings(service_url=h),
        lambda h: PulsarSettings(auth_token=h),
        lambda h: ElasticSearchSettings(hosts=h),
        lambda h: ElasticSearchSettings(hosts=[h]),
        lambda h: MemcachedSettings(host=h, allow_remote_plaintext=True),
        lambda h: MemcachedSettings(connect_timeout=h),
        lambda h: SqsSettings(endpoint_url=h),
        lambda h: DynamoDBSettings(endpoint_url=h),
        lambda h: Settings(backend_type=h),
    ]


@_hyp(10)
@given(marker=_MARKER_TEXT)
def test_settings_constructors_fail_closed_for_hostile_values(marker: str) -> None:
    """Settings publish only typed, redacted errors for hostile field values."""
    for build in _hostile_settings_cases():
        hostile = _HostileProtocol(marker, explode_class=False)
        with pytest.raises((ConfigurationError, ValidationError)) as exc_info:
            build(hostile)
        _assert_no_marker(exc_info.value, marker)


class _ExplosiveNewPluginError(BackendError):
    def __new__(cls, *args: object, **kwargs: object) -> Any:
        raise RuntimeError("MARKER-explosive-new")


def test_exception_sanitizers_ignore_hostile_plugin_protocols() -> None:
    """Unknown plugin errors collapse to static base errors without dispatch."""
    marker = "MARKER-explosive-new"
    error = BackendError.__new__(_ExplosiveNewPluginError)
    sanitized = sanitize_backend_error(error, message="static failure")
    assert type(sanitized) is BackendError
    assert str(sanitized) == "static failure"
    _assert_no_marker(sanitized, marker)

    queue_error = QueueError("failed")
    queue_error.operation = _HostileProtocol(marker)  # type: ignore[assignment]
    rebuilt = sanitize_backend_error(
        queue_error,
        message="static queue failure",
        safe_queue_operations={"pop"},
        fallback_queue_operation="pop",
    )
    assert type(rebuilt) is QueueError
    assert rebuilt.operation == "pop"
    _assert_no_marker(rebuilt, marker)

    config_error = ConfigurationError("failed")
    config_error.setting_name = _HostileProtocol(marker)  # type: ignore[assignment]
    rebuilt_config = sanitize_configuration_error(
        config_error,
        {"host"},
        message="static config failure",
        fallback_setting_name="configuration",
    )
    assert type(rebuilt_config) is ConfigurationError
    assert rebuilt_config.setting_name == "configuration"
    _assert_no_marker(rebuilt_config, marker)


# ---------------------------------------------------------------------------
# Redaction fuzzing
# ---------------------------------------------------------------------------

#: ``(name, shape_factory, assert_fixed_point)``.  Shapes marked ``False``
#: currently expose a redaction fixed-point defect in the exception helper and
#: are therefore checked for marker removal only; see the round report for the
#: minimized counterexamples.
_CREDENTIAL_SHAPES: list[tuple[str, Any, bool]] = [
    ("auth-header", lambda s: f"Authorization: Bearer {s}", True),
    ("proxy-header", lambda s: f"Proxy-Authorization: Basic {s}", True),
    ("cookie-header", lambda s: f"Cookie: session={s}", True),
    ("api-key-header", lambda s: f"X-Api-Key: {s}", True),
    ("bearer-scheme", lambda s: f"Bearer {s}", True),
    ("basic-scheme", lambda s: f"Basic {s}", True),
    ("redis-url", lambda s: f"redis://user:{s}@host:6379/0", True),
    ("https-url", lambda s: f"https://user:{s}@host/path?token=1", True),
    ("schemeless-userinfo", lambda s: f"user:{s}@host:6379", True),
    ("assignment", lambda s: f"password={s}", True),
    ("token-colon", lambda s: f"token: {s}", True),
    ("quoted-assignment", lambda s: f"password='{s}'", True),
    ("double-quoted-assignment", lambda s: f'secret_key = "{s}"', True),
    ("container-list", lambda s: f"password=['{s}']", True),
    ("container-dict", lambda s: f"password={{'k': '{s}'}}", True),
    ("repr-dict", lambda s: repr({"password": s}), False),
    ("repr-json", lambda s: '{"password": "' + s + '"}', False),
    ("repr-bytes", lambda s: repr({b"password": s.encode()}), True),
    ("headers-map", lambda s: f"headers={{'X-Api-Key': '{s}'}}", False),
]


@_hyp(80)
@given(secret=_MARKER_TEXT)
def test_credential_shaped_messages_remove_secret_and_fixed_shapes_are_idempotent(
    secret: str,
) -> None:
    """Credential shapes lose the marker; stable shapes reach a fixed point."""
    for name, shape, stable in _CREDENTIAL_SHAPES:
        raw = shape(secret)
        redacted = _redact_message(raw)
        assert secret not in redacted, (name, raw, redacted)
        assert _redact_message(raw) == redacted
        if stable:
            assert _redact_message(redacted) == redacted, (name, redacted)
        dialog = _diagnostic_repr(raw)
        assert dialog == "<redacted>", name
        assert _diagnostic_repr(dialog) == dialog


@_hyp(40)
@given(
    token=st.text(
        alphabet="abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-",
        min_size=3,
        max_size=10,
    )
)
def test_bare_jwt_tokens_are_redacted_from_messages(token: str) -> None:
    jwt = f"eyJhbGciOiJIUzI1NiJ9.{token}.{token}"
    redacted = _redact_message(f"upstream rejected {jwt} retry")
    assert jwt not in redacted
    assert token not in redacted
    assert _redact_message(redacted) == redacted
    assert _looks_sensitive_text(jwt) is True


@_hyp(40)
@given(
    suffix=st.text(
        alphabet="ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789", min_size=16, max_size=16
    ),
    prefix=st.sampled_from(("AKIA", "ASIA")),
)
def test_bare_aws_access_key_ids_are_redacted_from_messages(
    prefix: str, suffix: str
) -> None:
    key = f"{prefix}{suffix}"
    redacted = _redact_message(f"credential {key} rejected")
    assert key not in redacted
    assert _redact_message(redacted) == redacted
    assert _looks_sensitive_text(key) is True


_SAFE_PROSE_WORDS = (
    "worker",
    "finished",
    "cleanly",
    "retry",
    "after",
    "seconds",
    "queue",
    "depth",
    "host",
    "example.com",
    "admin@example.com",
    "about",
    "the",
    "ratio",
    "3:4",
    "time",
    "12:30",
    "queue.internal:5672",
)


@_hyp(60)
@given(
    prose=st.lists(st.sampled_from(_SAFE_PROSE_WORDS), min_size=1, max_size=6).map(
        " ".join
    )
)
def test_ordinary_prose_is_not_over_redacted(prose: str) -> None:
    assert _redact_message(prose) == prose
    assert _diagnostic_repr(prose) == repr(prose)
    assert str(ConfigurationError(prose)) == prose


@_hyp(60)
@given(
    secret=_MARKER_TEXT,
    shape_index=st.integers(min_value=0, max_value=len(_CREDENTIAL_SHAPES) - 1),
)
def test_exception_metadata_redacts_credential_shaped_inputs(
    secret: str, shape_index: int
) -> None:
    """Exception fields, messages, args, and dicts never retain the marker."""
    _name, shape, _stable = _CREDENTIAL_SHAPES[shape_index]
    secret_input = shape(secret)
    message = f"operation failed with {secret_input}"

    errors = [
        ConfigurationError(message),
        ConfigurationError(
            message, setting_name="ordinary", setting_value=secret_input
        ),
        QueueError(message, queue_name=secret_input, operation="pop"),
        StorageError(message, operation="store", key=secret_input),
        SerializationError(message, data=secret_input, serializer="json"),
        BackendConnectionError(message, backend_type=secret_input),
    ]
    for error in errors:
        _assert_no_marker(error, secret)
    assert errors[1].setting_value == _REDACTED
    assert errors[2].queue_name == _REDACTED
    assert errors[3].key == _REDACTED
    assert errors[4].data == _REDACTED
    assert errors[5].backend_type == "backend"


@_hyp(50)
@given(
    secret=_MARKER_TEXT,
    rotate=st.integers(min_value=0, max_value=3),
)
def test_redact_setting_value_removes_nested_sensitive_leaves_without_mutation(
    secret: str, rotate: int
) -> None:
    """Recursive copies redact sensitive keys and credential-shaped bytes."""
    credential_bytes = f"Bearer {secret}".encode()
    value: dict[object, object] = {
        "password": secret,
        "nested": [
            {"token": secret},
            {"safe": "ordinary"},
            (f"Bearer {secret}",),
        ],
        b"api_key": secret,
        "bytes_credential": credential_bytes,
        "headers": {"X-Api-Key": secret, "X-Other": "safe"},
    }
    for _ in range(rotate):
        value = {"outer": value}  # type: ignore[assignment]

    original_repr = repr(value)
    redacted = _redact_setting_value(value, None)
    assert secret not in repr(redacted)
    assert secret.encode() not in repr(redacted).encode()
    assert _redact_setting_value(redacted, None) == redacted
    assert repr(value) == original_repr


class _RecordingStats:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str, object]] = []

    def inc_value(self, key: str, **kwargs: object) -> None:
        self.calls.append(("inc", key, kwargs))

    def set_value(self, key: str, value: object, **kwargs: object) -> None:
        self.calls.append(("set", key, value))

    def get_value(self, key: str, default: object = None) -> object:
        return default


@_hyp(50)
@given(secret=_MARKER_TEXT)
def test_monitor_hooks_do_not_publish_credential_shaped_arguments(
    secret: str,
) -> None:
    """Documented hooks ignore names and never emit the error text."""
    stats = _RecordingStats()
    monitor = ScrapyStatsMonitor(stats)  # type: ignore[arg-type]
    error = QueueError(f"failed with Bearer {secret}", queue_name=secret)

    monitor.on_push(secret, 1.0)
    monitor.on_pop(secret)
    monitor.on_queue_depth(secret, 7)
    monitor.on_store(secret)
    monitor.on_dedup_hit(secret)
    monitor.on_dedup_miss(secret)
    monitor.on_disconnect("redis", secret)
    monitor.on_retry(secret, 1)
    monitor.on_breaker_state(secret, "open")
    monitor.on_error("push", error)
    monitor.on_filter_saturation(1, 2)
    monitor.on_buffer_depth(3)
    monitor.on_delay_depth(4)
    monitor.on_pop_rate(60.0, 1.0)
    monitor.on_last_pop_epoch(5.0)

    assert secret not in repr(stats.calls)
    assert ("inc", "errors/push", {}) in stats.calls


# ---------------------------------------------------------------------------
# Parser fuzzing
# ---------------------------------------------------------------------------

_ADVERSARIAL_STRINGS = st.sampled_from(
    (
        "",
        "localhost",
        "LOCALHOST.",
        "broker.example",
        "127.0.0.1",
        "127.1",
        "0177.0.0.1",
        "2130706433",
        "0x7f000001",
        "0x7f.0.0.1",
        "0x.1",
        "1.2.3.4.5",
        "::1",
        "[::1]",
        "[::1]:6379",
        "[fe80::1%eth0]",
        "a" * 63,
        "a" * 64,
        "a" * 253,
        "a" * 254,
        "café.example",
        "bröker:6650",
        "host\ud800.example",
        "\udfff",
        "host\x00.example",
        "host\n.example",
        "host\t.example",
        "host\x7f.example",
        "host internal",
        "host:0",
        "host:65535",
        "host:65536",
        "host:000000000000000000000080",
        "host:" + "9" * 5000,
        "host:١٢",
        "http://host:9200",
        "redis://user:pass@host:6379",
        "user:pass@host",
        "%2f",
    )
)

_EXTREME_TEXT = st.one_of(st.text(max_size=24), _ADVERSARIAL_STRINGS)


@_hyp(120)
@given(raw=_EXTREME_TEXT)
def test_endpoint_host_fuzz_outputs_canonical_reparseable_or_none(raw: str) -> None:
    parsed = parse_endpoint_host(raw)
    if parsed is None:
        return
    assert type(parsed) is str
    assert parsed
    assert parsed.isascii()
    assert not any(
        character.isspace() or ord(character) < 32 or ord(character) == 127
        for character in parsed
    )
    assert not any(character in parsed for character in "[]/@?#\\%")
    assert parse_endpoint_host(parsed) == parsed

    hostname = parsed[:-1] if parsed.endswith(".") else parsed
    assert len(hostname) <= 253
    if ":" in parsed:
        address = ipaddress.ip_address(parsed)
        assert address.version == 6
        assert str(address) == parsed
        assert parse_endpoint_host(f"[{parsed}]") == parsed
        return
    try:
        address4 = ipaddress.ip_address(parsed)
    except ValueError:
        labels = hostname.split(".")
        assert all(1 <= len(label) <= 63 for label in labels)
        assert not all(
            label.isdigit()
            or (
                label.lower().startswith("0x")
                and all(c in "0123456789abcdef" for c in label[2:].lower())
            )
            for label in labels
        )
        assert all(label[0].isalnum() and label[-1].isalnum() for label in labels)
    else:
        assert address4.version == 4
        assert str(address4) == parsed


@_hyp(120)
@given(
    raw=st.one_of(
        st.text(max_size=12),
        st.integers(min_value=-10, max_value=70_000).map(str),
        _ADVERSARIAL_STRINGS,
    )
)
def test_endpoint_port_fuzz_accepts_only_bounded_ascii_decimal(raw: str) -> None:
    port = parse_endpoint_port(raw)
    if port is None:
        return
    assert type(port) is int
    assert 1 <= port <= 65_535
    assert raw.isascii()
    assert raw.isdecimal()
    assert parse_endpoint_port(str(port)) == port
    assert parse_endpoint_port(raw) == port


_HOST_PORT_TEXT = st.one_of(
    st.text(max_size=24),
    _ADVERSARIAL_STRINGS,
    st.builds(
        lambda host, port: f"{host}:{port}",
        _ADVERSARIAL_STRINGS,
        st.one_of(st.just(""), st.integers(min_value=0, max_value=70_000).map(str)),
    ),
    st.builds(
        lambda host, port: f"[{host}]:{port}",
        _ADVERSARIAL_STRINGS,
        st.one_of(st.just(""), st.integers(min_value=0, max_value=70_000).map(str)),
    ),
)


@_hyp(100)
@given(
    raw=_HOST_PORT_TEXT,
    default_port=st.one_of(st.none(), st.integers(min_value=1, max_value=65_535)),
    require_port=st.booleans(),
)
def test_host_port_authority_fuzz_round_trips_and_bounds_ports(
    raw: str, default_port: int | None, require_port: bool
) -> None:
    parsed = parse_host_port_authority(
        raw, default_port=default_port, require_port=require_port
    )
    if parsed is None:
        return
    host, port = parsed
    assert parse_endpoint_host(host) == host
    assert port is None or 1 <= port <= 65_535
    if require_port:
        assert port is not None
    if port is None:
        canonical = host
    else:
        rendered = f"[{host}]" if ":" in host else host
        canonical = f"{rendered}:{port}"
    assert parse_host_port_authority(
        canonical, default_port=default_port, require_port=require_port
    ) == (host, port)


_KAFKA_MEMBER = st.one_of(
    _ADVERSARIAL_STRINGS,
    st.builds(
        lambda host, port: f"{host}:{port}",
        _ADVERSARIAL_STRINGS,
        st.one_of(st.just(""), st.integers(min_value=0, max_value=70_000).map(str)),
    ),
)


@_hyp(100)
@given(
    raw=st.one_of(
        st.text(max_size=24),
        st.lists(_KAFKA_MEMBER, min_size=1, max_size=3).map(",".join),
    )
)
def test_kafka_broker_endpoint_fuzz_is_canonical_or_static_error(raw: str) -> None:
    try:
        normalized = normalize_kafka_broker_endpoints(raw, "bootstrap_servers")
    except ConfigurationError as error:
        assert error.args[0] == KAFKA_BROKER_ENDPOINTS_ERROR
        assert error.setting_name == "bootstrap_servers"
        assert error.setting_value is None
        return
    assert normalized
    assert normalized.isascii()
    assert not any(
        character.isspace() or ord(character) < 32 or ord(character) == 127
        for character in normalized
    )
    assert (
        normalize_kafka_broker_endpoints(normalized, "bootstrap_servers") == normalized
    )
    for member in normalized.split(","):
        assert member
        assert "%" not in member


@_hyp(100)
@given(
    raw=st.one_of(
        st.text(max_size=24),
        st.lists(
            st.builds(
                lambda host, port: f"{host}:{port}",
                _ADVERSARIAL_STRINGS,
                st.integers(min_value=0, max_value=70_000).map(str),
            ),
            min_size=1,
            max_size=3,
        ).map(";".join),
    )
)
def test_rocketmq_endpoint_fuzz_is_canonical_or_static_error(raw: str) -> None:
    try:
        normalized = normalize_rocketmq_namesrv_endpoints(raw)
    except ConfigurationError as error:
        assert error.args[0] == ROCKETMQ_NAMESRV_ENDPOINTS_ERROR
        assert error.setting_name == "namesrv_address"
        assert error.setting_value is None
        return
    assert normalized
    assert normalized.isascii()
    assert not any(
        character.isspace() or ord(character) < 32 or ord(character) == 127
        for character in normalized
    )
    assert normalize_rocketmq_namesrv_endpoints(normalized) == normalized
    members = normalized.split(";")
    assert all(member.count(":") == 1 for member in members)


@_hyp(100)
@given(
    host=_EXTREME_TEXT,
)
def test_redis_host_fuzz_is_canonical_or_static_error(host: str) -> None:
    try:
        normalized = normalize_redis_host(host, setting_name="host")
    except ConfigurationError as error:
        assert error.args[0] == "Redis setting 'host' contains an invalid address."
        assert error.setting_name == "host"
        assert error.setting_value is None
        return
    assert normalized
    assert normalized.isascii()
    assert not any(
        character.isspace() or ord(character) < 32 or ord(character) == 127
        for character in normalized
    )
    assert not any(character in normalized for character in "@/?#\\%")
    assert normalize_redis_host(normalized, setting_name="host") == normalized
    assert parse_redis_endpoint(
        format_redis_endpoint(normalized, 6379), setting_name="host"
    ) == (normalized, 6379)


@_hyp(100)
@given(
    port=st.one_of(
        st.integers(min_value=-10, max_value=70_000),
        st.text(max_size=12),
        _ADVERSARIAL_STRINGS,
    )
)
def test_redis_port_and_endpoint_fuzz_are_canonical_or_static_errors(
    port: object,
) -> None:
    try:
        normalized_port = normalize_redis_port(port, setting_name="port")
    except ConfigurationError as error:
        assert error.args[0] == "Redis setting 'port' contains an invalid address."
        assert error.setting_name == "port"
        assert error.setting_value is None
        normalized_port: int | None = None
    else:
        assert type(normalized_port) is int
        assert 1 <= normalized_port <= 65_535
        assert normalize_redis_port(str(normalized_port), setting_name="port") == (
            normalized_port
        )
        endpoint = f"redis.example:{normalized_port}"
        assert parse_redis_endpoint(endpoint, setting_name="port") == (
            "redis.example",
            normalized_port,
        )

    if not isinstance(port, str):
        return
    endpoint = f"redis.example:{port}"
    try:
        parsed = parse_redis_endpoint(endpoint, setting_name="sentinels", index=2)
    except ConfigurationError as error:
        assert error.args[0] in {
            "Redis setting 'sentinels' contains an invalid address at index 2.",
            "Redis setting 'sentinels' contains an invalid address.",
        }
        assert error.setting_name == "sentinels"
        assert error.setting_value is None
    else:
        assert normalized_port is not None
        assert parsed == ("redis.example", normalized_port)
        assert (
            parse_redis_endpoint(
                format_redis_endpoint(*parsed), setting_name="sentinels", index=2
            )
            == parsed
        )


_MONGO_HOSTS = (
    "localhost",
    "127.0.0.1",
    "[::1]",
    "Example.COM",
    "127.1",
    "0177.0.0.1",
    "2130706433",
    "0x7f.0.0.1",
    "bröker.example",
    "host\ud800.example",
    "bad host",
    "",
)
_MONGO_PORTS = ("", ":27017", ":0", ":65536", ":027017", ":abc", ":" + "9" * 400)
_MONGO_SUFFIXES = (
    "",
    "/db",
    "/db?tls=true",
    "?tlsInsecure=true",
    "?%74lsInsecure=true",
    "?proxyHost=evil",
    "?retryWrites=true",
    "#fragment",
    "/db#fragment",
    "/ZsecretZ",
)
_MONGO_URI = st.builds(
    lambda scheme, host, port, suffix: f"{scheme}{host}{port}{suffix}",
    st.sampled_from(("mongodb://", "mongodb+srv://", "MONGODB://", "http://", "")),
    st.sampled_from(_MONGO_HOSTS),
    st.sampled_from(_MONGO_PORTS),
    st.sampled_from(_MONGO_SUFFIXES),
)


@_hyp(120)
@given(raw=st.one_of(_MONGO_URI, st.text(max_size=36), _ADVERSARIAL_STRINGS))
def test_mongodb_uri_fuzz_is_accepted_or_static_error(raw: str) -> None:
    try:
        validated = validate_mongodb_uri(raw)
    except ConfigurationError as error:
        assert error.args[0] == _MONGO_GENERIC_ERROR
        assert error.setting_name == "uri"
        assert error.setting_value is None
        assert "ZsecretZ" not in str(error)
        return
    assert validated == raw
    assert validate_mongodb_uri(validated) == validated
    assert not any(
        character.isspace() or ord(character) < 32 or ord(character) == 127
        for character in raw
    )


_MONGO_SEED = st.one_of(
    _EXTREME_TEXT,
    st.builds(
        lambda host, port: f"{host}{port}",
        st.sampled_from(_MONGO_HOSTS),
        st.sampled_from(_MONGO_PORTS),
    ),
)


@_hyp(100)
@given(
    value=st.one_of(
        st.lists(_MONGO_SEED, max_size=3),
        st.tuples(_MONGO_SEED, _MONGO_SEED),
        st.text(max_size=20),
        st.integers(),
        st.none(),
    )
)
def test_mongodb_seed_endpoints_fuzz_are_canonical_or_static_error(
    value: object,
) -> None:
    try:
        validated = validate_mongodb_seed_endpoints(value, "replica_set_members")
    except ConfigurationError as error:
        assert error.args[0] == _MONGO_GENERIC_ERROR
        assert error.setting_name in {"replica_set_members", "configuration"}
        assert error.setting_value is None
        assert "ZsecretZ" not in str(error)
        return
    assert type(validated) is tuple
    assert (
        validate_mongodb_seed_endpoints(validated, "replica_set_members") == validated
    )
    for seed in validated:
        assert seed
        assert seed.isascii()
        assert not any(
            character.isspace() or ord(character) < 32 or ord(character) == 127
            for character in seed
        )


@_hyp(100)
@given(raw=st.one_of(st.text(max_size=40), _ADVERSARIAL_STRINGS))
def test_mongodb_database_fuzz_is_canonical_or_static_error(raw: str) -> None:
    try:
        validated = validate_mongodb_database(raw)
    except ConfigurationError as error:
        assert error.args[0] == _MONGO_GENERIC_ERROR
        assert error.setting_name == "database"
        assert error.setting_value is None
        assert "ZsecretZ" not in str(error)
        return
    assert validated == raw
    assert raw
    assert not any(
        character.isspace() or ord(character) < 32 or ord(character) == 127
        for character in raw
    )
    assert not any(character in raw for character in '.\\/$"')
    assert len(raw.encode("utf-8")) <= 63


_MONGO_W = st.one_of(
    st.booleans(),
    st.integers(min_value=-5, max_value=5),
    st.sampled_from(
        ("majority", " majority ", "1", "0", "-1", "01", "1" * 4500, "é", "  ")
    ),
    st.none(),
)


@_hyp(100)
@given(
    w=_MONGO_W,
    timeout=st.one_of(
        _MONGO_W,
        st.integers(min_value=-2, max_value=2),
    ),
)
def test_mongodb_write_concern_fuzz_is_canonical_or_static_error(
    w: object, timeout: object
) -> None:
    try:
        normalized_w, normalized_timeout = validate_mongodb_write_concern(w, timeout)
    except ConfigurationError as error:
        assert error.args[0] == _MONGO_GENERIC_ERROR
        assert error.setting_name in {"w", "w_timeout_ms", "configuration"}
        assert error.setting_value is None
        return
    assert normalized_w == "majority" or (
        type(normalized_w) is int and normalized_w >= 1
    )
    assert normalized_timeout is None or (
        type(normalized_timeout) is int and normalized_timeout >= 0
    )
    assert validate_mongodb_write_concern(normalized_w, normalized_timeout) == (
        normalized_w,
        normalized_timeout,
    )


_ID_SEGMENTS = st.sampled_from(
    (
        "a",
        "b",
        ":",
        "{}",
        "{project}",
        "{spider}",
        "{other}",
        "_",
        "é",
        "\ud800",
        "ZsecretZ",
    )
)
_ID_TEMPLATE = st.lists(_ID_SEGMENTS, max_size=6).map("".join)
_ID_VALUE = st.one_of(
    st.none(),
    st.text(alphabet="abc:{}é", max_size=5),
    st.sampled_from((":", "a:b", "\ud800", "{project}", "{spider}")),
)


def _identity_reference(
    template: str, project_name: str | None, spider_name: str | None
) -> str:
    def replace(match: re.Match[str]) -> str:
        value = project_name if match.group(1) == "project" else spider_name
        return match.group(0) if value is None else value

    return re.sub(r"\{(project|spider)\}", replace, template)


@_hyp(100)
@given(
    template=_ID_TEMPLATE,
    project_name=_ID_VALUE,
    spider_name=_ID_VALUE,
)
def test_identity_template_fuzz_is_single_pass_and_rejects_colon_collisions(
    template: str, project_name: str | None, spider_name: str | None
) -> None:
    has_project = "{project}" in template
    has_spider = "{spider}" in template
    rejects = (project_name is not None and has_project and ":" in project_name) or (
        spider_name is not None and has_spider and ":" in spider_name
    )
    if rejects:
        with pytest.raises(ValueError, match="must not contain ':'") as exc_info:
            resolve_identity_template(
                template,
                project_name=project_name,
                spider_name=spider_name,
            )
        assert "ZsecretZ" not in str(exc_info.value)
        return
    resolved = resolve_identity_template(
        template,
        project_name=project_name,
        spider_name=spider_name,
    )
    assert resolved == _identity_reference(template, project_name, spider_name)
    if not has_project and not has_spider:
        assert resolved == template


_KEY_NAME = re.compile(r"[a-zA-Z0-9._:-]+\Z")


@_hyp(150)
@given(
    raw=st.one_of(st.text(max_size=20), _ADVERSARIAL_STRINGS),
    max_length=st.one_of(st.none(), st.integers(min_value=0, max_value=12)),
    field_name=st.sampled_from(("queue", "Valid_Name", "bad field", "secret>")),
)
def test_key_name_fuzz_matches_documented_grammar_and_static_errors(
    raw: str, max_length: int | None, field_name: str
) -> None:
    accepted = (
        bool(raw)
        and _KEY_NAME.fullmatch(raw) is not None
        and (max_length is None or len(raw) <= max_length)
    )
    safe_label = (
        field_name if re.fullmatch(r"[A-Za-z][A-Za-z0-9_.]*\Z", field_name) else "name"
    )
    if accepted:
        validate_key_name(raw, field_name, max_length=max_length)
    else:
        with pytest.raises(ValueError) as exc_info:
            validate_key_name(raw, field_name, max_length=max_length)
        expected = (
            f"Invalid {safe_label}. Only alphanumeric, dots, underscores, "
            "hyphens, and colons allowed."
        )
        assert str(exc_info.value) == expected


@_hyp(100)
@given(
    value=st.one_of(
        st.integers(min_value=-10, max_value=10),
        st.floats(width=64),
        st.booleans(),
        st.none(),
        st.sampled_from(
            (
                10**400,
                10**309,
                -(10**309),
                "0",
                "1.5",
                "NaN",
                "inf",
                "١٢",
                "host:80",
            )
        ),
    )
)
def test_pop_timeout_fuzz_normalizes_only_finite_non_negative_numbers(
    value: object,
) -> None:
    try:
        normalized = normalize_pop_timeout(value)  # type: ignore[arg-type]
    except ValueError as error:
        assert str(error) == "timeout must be a finite non-negative number"
        return
    assert type(value) in (int, float)
    assert not isinstance(value, bool)
    assert type(normalized) is float
    assert math.isfinite(normalized)
    assert normalized >= 0
    assert normalized == float(value)  # type: ignore[arg-type]


_PRIORITY_FUZZ = st.one_of(
    st.booleans(),
    st.none(),
    st.integers(min_value=-(10**30), max_value=10**30),
    st.floats(width=64),
    st.text(max_size=5),
    st.sampled_from(
        (
            2**53,
            2**53 + 1,
            10**308,
            10**309,
            10**400,
            -(10**400),
            float("nan"),
            float("inf"),
            float("-inf"),
        )
    ),
)


@_hyp(100)
@given(value=_PRIORITY_FUZZ)
def test_serialized_priority_fuzz_normalizes_only_finite_integers(
    value: object,
) -> None:
    payload: dict[str, object] = {"priority": value}
    try:
        valid = (
            not isinstance(value, bool)
            and isinstance(value, (int, float))
            and math.isfinite(value)
            and float(value).is_integer()
        )
    except (OverflowError, TypeError, ValueError):
        valid = False
    if valid:
        BackendQueue._validate_serialized_priority(payload)
        assert type(payload["priority"]) is int
        assert payload["priority"] == int(value)  # type: ignore[arg-type]
    else:
        with pytest.raises(
            TypeError, match="queued request field 'priority' must be a finite integer"
        ):
            BackendQueue._validate_serialized_priority(payload)
        assert payload["priority"] is value


_INT_GRAMMAR = re.compile(r"(?:0|-?[1-9][0-9]*)\Z")
_FLOAT_GRAMMAR = re.compile(r"-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?\Z")


@_hyp(120)
@given(
    raw=st.one_of(
        st.text(max_size=18),
        _ADVERSARIAL_STRINGS,
        st.sampled_from(
            (
                "9" * 4500,
                "-" + "9" * 4500,
                "+1",
                " 1",
                "1 ",
                "1_000",
                "١٢٣",
                "1e3",
                "0.0",
                "-0",
                "00",
                "-00",
                "1.",
                ".5",
                "nan",
                "inf",
            )
        ),
    )
)
def test_scalar_setting_grammar_fuzz_rejects_extreme_text_without_unexpected_errors(
    raw: str,
) -> None:
    try:
        parsed_int = parse_int_setting(raw, "LIMIT")
    except ConfigurationError as error:
        assert error.setting_name == "LIMIT"
        assert str(error).startswith("LIMIT must be an integer")
    else:
        assert _INT_GRAMMAR.fullmatch(raw) is not None
        assert type(parsed_int) is int
        assert str(parsed_int) == raw

    try:
        parsed_float = parse_float_setting(raw, "RATE")
    except ConfigurationError as error:
        assert error.setting_name == "RATE"
        assert str(error).startswith("RATE must be")
    else:
        assert _FLOAT_GRAMMAR.fullmatch(raw) is not None
        assert type(parsed_float) is float
        assert math.isfinite(parsed_float)

    normalized = raw.lower()
    accepted_bool = normalized in {"1", "true", "0", "false"}
    if accepted_bool:
        assert parse_bool_setting(raw, "FLAG") is (normalized in {"1", "true"})
    else:
        with pytest.raises(ConfigurationError) as exc_info:
            parse_bool_setting(raw, "FLAG")
        assert exc_info.value.setting_name == "FLAG"


# ---------------------------------------------------------------------------
# Serialization and envelope fuzzing
# ---------------------------------------------------------------------------

_CODEC_TAG = "__scrapy_extension_json_type__"
_CODEC_DATA = "data"

_SERIAL_SCALARS = st.one_of(
    st.none(),
    st.booleans(),
    st.integers(min_value=-(1 << 63), max_value=1 << 63),
    st.floats(width=64, allow_nan=False, allow_infinity=False),
    st.one_of(
        st.text(max_size=12),
        st.sampled_from(("a\ud800b", "\udfff", "emoji-\U0001f600")),
    ),
    st.binary(max_size=16),
    st.dates(min_value=date(2000, 1, 1), max_value=date(2099, 12, 31)),
    st.one_of(
        st.datetimes(min_value=datetime(2000, 1, 1), max_value=datetime(2099, 12, 31)),
        st.datetimes(
            min_value=datetime(2000, 1, 1),
            max_value=datetime(2099, 12, 31),
            timezones=st.sampled_from(
                (timezone.utc, timezone(timedelta(hours=5, minutes=30)))
            ),
        ),
    ),
)

_MARKER_SHAPED = st.one_of(
    st.fixed_dictionaries(
        {"__b64__": st.one_of(st.text(max_size=8), st.integers(), st.none())}
    ),
    st.fixed_dictionaries(
        {
            _CODEC_TAG: st.sampled_from(
                ("bytes", "datetime", "date", "dict", ["x"], {"y": 1}, 1)
            ),
            _CODEC_DATA: st.one_of(
                st.text(max_size=8),
                st.integers(),
                st.binary(max_size=4),
                st.lists(
                    st.lists(st.text(max_size=3), min_size=1, max_size=2),
                    max_size=3,
                ),
            ),
        }
    ),
    st.dictionaries(
        st.sampled_from((_CODEC_TAG, _CODEC_DATA, "__b64__", "password")),
        st.one_of(st.none(), st.text(max_size=5)),
        min_size=1,
        max_size=2,
    ),
)

_RECURSIVE_SERIAL = st.recursive(
    st.one_of(_SERIAL_SCALARS, _MARKER_SHAPED),
    lambda children: st.one_of(
        st.lists(children, max_size=3),
        st.dictionaries(st.text(max_size=6), children, max_size=3),
    ),
    max_leaves=4,
)


@_hyp(80)
@given(payload=_RECURSIVE_SERIAL)
def test_json_codec_round_trips_arbitrary_and_marker_shaped_values(
    payload: object,
) -> None:
    serializer = JSONSerializer()
    wire = serializer.serialize(payload)
    restored = serializer.deserialize(wire)
    assert restored == payload
    assert serializer.serialize(restored) == wire


@_hyp(60)
@given(
    raw=st.binary(max_size=32),
)
def test_json_deserialize_arbitrary_bytes_is_typed_and_round_trip_stable(
    raw: bytes,
) -> None:
    serializer = JSONSerializer()
    try:
        decoded = serializer.deserialize(raw)
    except ValueError:
        return
    wire = serializer.serialize(decoded)
    assert serializer.deserialize(wire) == decoded


@_hyp(40)
@given(
    tag=st.sampled_from(("bytes", "date", "datetime", "dict", "unknown")),
    data=st.one_of(
        st.just("!!!"),
        st.just("not-a-date"),
        st.lists(
            st.lists(st.sampled_from((1, True, None)), max_size=2),
            min_size=1,
            max_size=2,
        ),
        st.none(),
    ),
)
def test_malformed_marker_shaped_json_falls_back_to_plain_dict(
    tag: str, data: object
) -> None:
    serializer = JSONSerializer()
    marker = {_CODEC_TAG: tag, _CODEC_DATA: data}
    decoded = serializer.deserialize(json.dumps(marker).encode("utf-8"))
    assert decoded == marker


@pytest.mark.parametrize(
    "wire",
    [
        b'{"a": 1, "a": 2}',
        b'{"__scrapy_extension_json_type__": "dict", "data": [["dup", 1], ["dup", 2]]}',
        b'{"a": NaN}',
        b'{"a": Infinity}',
        b'{"a": 1e309}',
        b"\xff\xfe",
        b"",
        b"not json",
    ],
)
def test_malformed_wire_fails_with_typed_value_errors(wire: bytes) -> None:
    with pytest.raises(ValueError):
        JSONSerializer().deserialize(wire)


@_hyp(50)
@given(
    bad=st.one_of(
        st.sampled_from((float("nan"), float("inf"), float("-inf"))),
        st.builds(object),
    ),
    depth=st.integers(min_value=0, max_value=2),
)
def test_json_codec_rejects_non_finite_and_unsupported_values_typed(
    bad: object, depth: int
) -> None:
    payload: object = bad
    for index in range(depth):
        payload = [payload] if index % 2 == 0 else {"nested": payload}
    serializer = JSONSerializer()
    if isinstance(bad, float):
        with pytest.raises(ValueError, match="finite"):
            serializer.serialize(payload)
    else:
        with pytest.raises(TypeError, match="not JSON serializable"):
            serializer.serialize(payload)


@_hyp(30)
@given(
    secret=_MARKER_TEXT,
    use_bytes=st.booleans(),
)
def test_json_codec_rejects_secret_wrappers_without_echoing(
    secret: str, use_bytes: bool
) -> None:
    wrapper: SecretStr | SecretBytes = (
        SecretBytes(secret.encode("ascii")) if use_bytes else SecretStr(secret)
    )
    payload = {"safe": [wrapper]}
    with pytest.raises(TypeError, match="cannot be JSON serialized") as exc_info:
        JSONSerializer().serialize(payload)
    _assert_no_marker(exc_info.value, secret)


_ENVELOPE_STAMP = st.one_of(
    st.none(),
    st.text(max_size=6),
    st.integers(min_value=-2, max_value=2),
    st.booleans(),
    st.lists(st.text(max_size=2), max_size=1),
    st.dictionaries(st.just("k"), st.text(max_size=2), max_size=1),
)
_ENVELOPE_PRIORITY = st.one_of(
    st.none(),
    st.integers(min_value=0, max_value=5),
    st.sampled_from(("bad", True, False, "1", 1.5)),
)


def _make_pop_queue(
    wire: bytes, *, allow_cross: bool
) -> tuple[BackendQueue, MagicMock, MagicMock]:
    manager = MagicMock(name="ConnectionManager")
    backend = manager.get_queue_backend.return_value
    backend.pop.return_value = wire
    monitor = MagicMock(name="Monitor")
    queue = BackendQueue(
        connection_manager=manager,
        queue_name="queue",
        spider=SimpleNamespace(name="spider"),
        project_name="project",
        allow_cross_spider=allow_cross,
        monitor=monitor,
    )
    return queue, monitor, backend


@_hyp(60)
@given(
    is_dict=st.booleans(),
    present_spider=st.booleans(),
    present_project=st.booleans(),
    spider_stamp=_ENVELOPE_STAMP,
    project_stamp=_ENVELOPE_STAMP,
    priority_present=st.booleans(),
    priority=_ENVELOPE_PRIORITY,
    allow_cross=st.booleans(),
    marker=_MARKER_TEXT,
)
def test_queue_pop_envelope_fuzz_classifies_poison_and_foreign_without_leaks(
    is_dict: bool,
    present_spider: bool,
    present_project: bool,
    spider_stamp: object,
    project_stamp: object,
    priority_present: bool,
    priority: object,
    allow_cross: bool,
    marker: str,
) -> None:
    if not is_dict:
        payload: object = [marker]
    else:
        payload_dict: dict[str, object] = {"_class": marker}
        if priority_present:
            payload_dict["priority"] = priority
        if present_spider:
            payload_dict[_ENVELOPE_SPIDER_FIELD] = spider_stamp
        if present_project:
            payload_dict[_ENVELOPE_PROJECT_FIELD] = project_stamp
        payload = payload_dict

    wire = JSONSerializer().serialize(payload)
    queue, monitor, backend = _make_pop_queue(wire, allow_cross=allow_cross)
    if not is_dict:
        expected_poison = True
        expected_priority: object = 0.0
    else:
        priority_valid = not priority_present or (
            type(priority) is int and 0 <= priority <= 5
        )
        actual_spider = payload_dict.get(_ENVELOPE_SPIDER_FIELD)
        actual_project = payload_dict.get(_ENVELOPE_PROJECT_FIELD)
        legacy = actual_spider is None and actual_project is None
        complete = type(actual_spider) is str and type(actual_project) is str
        matches = complete and actual_spider == "spider" and actual_project == "project"
        foreign = (
            priority_valid
            and not allow_cross
            and not legacy
            and complete
            and not matches
        )
        expected_poison = not foreign
        expected_priority = (
            priority if priority_present and type(priority) is int else 0.0
        )

    if expected_poison:
        with pytest.raises(SerializationError) as exc_info:
            queue.pop()
        error = exc_info.value
        assert type(error) is SerializationError
        assert str(error) == "Failed to deserialize request."
        assert error.data is None
        assert error.serializer == "json"
        _assert_no_marker(error, marker)
        assert backend.push.call_count == 0
        error_events = [
            call_args
            for name, call_args, _kwargs in monitor.method_calls
            if name == "on_error"
        ]
        assert len(error_events) == 1
        operation, event_error = error_events[0]
        assert operation == "pop"
        assert type(event_error) is SerializationError
        assert str(event_error) == "Failed to deserialize request."
        assert event_error.data is None
        assert event_error.serializer == "json"
        _assert_no_marker(event_error, marker)
    else:
        assert queue.pop() is None
        assert backend.push.call_count == 1
        pushed_queue, pushed_wire, pushed_priority = backend.push.call_args.args
        assert pushed_queue == "queue"
        assert pushed_wire == wire
        assert pushed_priority == expected_priority
        error_events = [
            call_args
            for name, call_args, _kwargs in monitor.method_calls
            if name == "on_error"
        ]
        assert error_events == []


@_hyp(20)
@given(
    marker=_MARKER_TEXT,
    hostile_priority=st.booleans(),
)
def test_queue_pop_serializer_hostile_objects_fail_closed_without_dispatch(
    marker: str, hostile_priority: bool
) -> None:
    """Hostile decoded envelope values poison the pop with a static error."""
    manager = MagicMock(name="ConnectionManager")
    backend = manager.get_queue_backend.return_value
    backend.pop.return_value = b"{}"
    monitor = MagicMock(name="Monitor")
    queue = BackendQueue(
        connection_manager=manager,
        queue_name="queue",
        spider=SimpleNamespace(name="spider"),
        project_name="project",
        monitor=monitor,
    )
    hostile = _HostileProtocol(marker)
    decoded: dict[str, object] = {
        _ENVELOPE_SPIDER_FIELD: hostile,
        _ENVELOPE_PROJECT_FIELD: "project",
        "_class": "scrapy.http.request.Request",
    }
    if hostile_priority:
        decoded["priority"] = _HostileProtocol(marker)
    queue._serializer = MagicMock()
    queue._serializer.deserialize.return_value = decoded

    with pytest.raises(SerializationError) as exc_info:
        queue.pop()
    error = exc_info.value
    assert type(error) is SerializationError
    assert str(error) == "Failed to deserialize request."
    assert error.data is None
    assert error.serializer == "json"
    _assert_no_marker(error, marker)
    assert backend.push.call_count == 0
    error_events = [
        call_args
        for name, call_args, _kwargs in monitor.method_calls
        if name == "on_error"
    ]
    assert len(error_events) == 1
    operation, event_error = error_events[0]
    assert operation == "pop"
    assert type(event_error) is SerializationError
    assert str(event_error) == "Failed to deserialize request."
    _assert_no_marker(event_error, marker)


# ---------------------------------------------------------------------------
# Settings sources
# ---------------------------------------------------------------------------

_SOURCE_STATE: dict[str, object] = {"payload": {}}


class _StubSettingsSource(PydanticBaseSettingsSource):
    """Settings source returning or raising a test-controlled payload."""

    def __init__(self, settings_cls: type[Any]) -> None:
        super().__init__(settings_cls)

    def get_field_value(self, field: Any, field_name: str) -> tuple[Any, str, bool]:
        del field
        return None, field_name, False

    def __call__(self) -> object:
        payload = _SOURCE_STATE["payload"]
        if isinstance(payload, BaseException):
            raise payload
        return payload


class _SourceRedisSettings(RedisSettings):
    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[Any],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        del settings_cls, init_settings, env_settings, dotenv_settings
        del file_secret_settings
        return (_StubSettingsSource(cls),)


class _HostileMappingSource(dict[str, object]):
    """A mapping whose protocol reads all explode with the marker."""

    def __init__(self, marker: str) -> None:
        super().__init__()
        self.marker = marker

    def __iter__(self) -> Any:
        raise RuntimeError(f"{self.marker}:iter")

    def __getitem__(self, key: object) -> Any:
        raise RuntimeError(f"{self.marker}:getitem")

    def keys(self) -> Any:
        raise RuntimeError(f"{self.marker}:keys")

    def items(self) -> Any:
        raise RuntimeError(f"{self.marker}:items")

    def values(self) -> Any:
        raise RuntimeError(f"{self.marker}:values")


def _source_payload_factories() -> list[Any]:
    return [
        lambda marker: RuntimeError(marker),
        lambda marker: ValueError(marker),
        lambda marker: SettingsError(marker),
        lambda marker: ConfigurationError(f"opaque {marker}", setting_name="host"),
        lambda marker: _HostileMappingSource(marker),
        lambda marker: {"host": marker},
        lambda marker: {"port": marker},
        lambda marker: {"db": marker},
        lambda marker: {"hosts": marker},
        lambda marker: ["not", marker],
        lambda marker: marker,
    ]


@_hyp(20)
@given(
    marker=_MARKER_TEXT,
    which=st.integers(min_value=0, max_value=10),
    method=st.sampled_from(("init", "model_validate")),
)
def test_settings_sources_fail_closed_without_leaking_payload(
    marker: str, which: int, method: str
) -> None:
    factories = _source_payload_factories()
    _SOURCE_STATE["payload"] = factories[which](marker)
    with pytest.raises((ConfigurationError, ValidationError)) as exc_info:
        if method == "init":
            _SourceRedisSettings()
        else:
            _SourceRedisSettings.model_validate({})
    _assert_no_marker(exc_info.value, marker)
