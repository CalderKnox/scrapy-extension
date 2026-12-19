"""Second adversarial property/fuzz suite for security and robustness seams.

Every property pins a documented invariant:

* settings models redact rejected input across init/env/dotenv/secrets/json/
  strings sources, attribute failures to a model field, and enforce the
  mode/transport-security cross-field rules;
* the snapshot repository decodes malformed, oversized, and tampered manifests
  fail-closed with static errors, never deletes unowned chunks, and always
  releases its reader/commit/maintenance leases;
* queue-strategy restore either applies a validated snapshot atomically or
  raises the static :class:`QueueStrategyRestoreError` without mutating state;
* monitor hooks isolate collector/logger failures and never publish
  credential-shaped payloads into stats keys or values;
* broker/datastore public operation boundaries collapse arbitrary SDK exception
  shapes (str subclasses, bytes, mappings, custom attributes) to static typed
  errors without retaining the marker in metadata or package frames;
* the JSON codec rejects cycles with a typed error, preserves shared DAG
  references and moderate depth/large payloads, and redaction helpers remain
  bounded on cyclic, deep, large, and hostile graphs.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import sys
import threading
import traceback
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from types import ModuleType
from typing import Any
from unittest.mock import MagicMock, patch

import boto3
import pulsar
import pytest
from elasticsearch import TransportError
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from kafka.errors import KafkaError
from pydantic import ValidationError
from pymongo.errors import PyMongoError
from redis.exceptions import RedisError

import scrapy_extension.backends.memcached as memcached_mod
import scrapy_extension.backends.sqs as sqs_mod
from scrapy_extension.backends._redaction import _diagnostic_repr
from scrapy_extension.backends.base import BackendType, JSONSerializer
from scrapy_extension.backends.dynamodb import DynamoDBBackend
from scrapy_extension.backends.elasticsearch import ElasticSearchBackend
from scrapy_extension.backends.kafka import KafkaBackend
from scrapy_extension.backends.memcached import MemcachedBackend
from scrapy_extension.backends.mongodb import MongoDBBackend
from scrapy_extension.backends.pulsar import PulsarBackend
from scrapy_extension.backends.rabbitmq import RabbitMQBackend
from scrapy_extension.backends.redis import RedisBackend
from scrapy_extension.backends.rocketmq import RocketMQBackend
from scrapy_extension.backends.sqs import SqsBackend
from scrapy_extension.exceptions import (
    ConfigurationError,
    QueueError,
    QueueOutcomeIndeterminateError,
    StorageError,
)
from scrapy_extension.exceptions.base import _redact_message, _redact_setting_value
from scrapy_extension.monitor import ScrapyStatsMonitor
from scrapy_extension.queue.snapshot import (
    MAX_SNAPSHOT_CHUNKS,
    MAX_SNAPSHOT_GC_LISTING,
    SnapshotRead,
    SnapshotRepository,
    SnapshotRepositoryError,
)
from scrapy_extension.queue.strategies.base import QueueStrategyRestoreError
from scrapy_extension.queue.strategies.delay import DelayQueueStrategy
from scrapy_extension.queue.strategies.ring_buffer import RingBufferQueueStrategy
from scrapy_extension.queue.strategies.round_robin import RoundRobinQueueStrategy
from scrapy_extension.queue.strategies.time_wheel import TimeWheelQueueStrategy
from scrapy_extension.settings import (
    DynamoDBSettings,
    ElasticSearchSettings,
    KafkaSettings,
    MemcachedSettings,
    MongoDBSettings,
    PulsarSettings,
    RabbitMQSettings,
    RedisSettings,
    RocketMQSettings,
    Settings,
    SqsSettings,
)


def _hyp(max_examples: int) -> settings:
    """Deterministic, deadline-free Hypothesis settings with a small budget."""
    return settings(
        max_examples=max_examples * 2,
        derandomize=True,
        deadline=None,
        suppress_health_check=[
            HealthCheck.too_slow,
            HealthCheck.function_scoped_fixture,
        ],
    )


_MARKER_TEXT = st.text(
    alphabet="abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789",
    min_size=3,
    max_size=10,
).map(lambda value: f"Z{value}9Z")


class _MarkerStr(str):
    """A str subclass that keeps marker text visible through str()/repr()."""

    def __str__(self) -> str:
        return str.__str__(self)

    def __repr__(self) -> str:
        return f"<MarkerStr {str.__str__(self)}>"


class _MarkerObject:
    """An object whose representations carry the marker."""

    def __init__(self, marker: str) -> None:
        self.marker = marker

    def __str__(self) -> str:
        return self.marker

    def __repr__(self) -> str:
        return f"<MarkerObject {self.marker}>"


def _graph_contains(
    value: object,
    marker: str,
    *,
    seen: set[int] | None = None,
    depth: int = 0,
) -> bool:
    """Return whether a bounded public object graph contains ``marker``."""
    if depth > 8:
        return False
    if seen is None:
        seen = set()
    value_id = id(value)
    if value_id in seen:
        return False
    seen.add(value_id)
    if isinstance(value, str):
        return marker in value
    if isinstance(value, bytes):
        return marker.encode() in value
    if isinstance(value, dict):
        return any(
            _graph_contains(key, marker, seen=seen, depth=depth + 1)
            or _graph_contains(item, marker, seen=seen, depth=depth + 1)
            for key, item in value.items()
        )
    if isinstance(value, (list, tuple, set, frozenset)):
        return any(
            _graph_contains(item, marker, seen=seen, depth=depth + 1) for item in value
        )
    if isinstance(value, (type, ModuleType)) or callable(value):
        return False
    try:
        attributes = vars(value)
    except Exception:
        return False
    if not isinstance(attributes, dict):
        return False
    return _graph_contains(attributes, marker, seen=seen, depth=depth + 1)


def _assert_no_marker_in_package_frames(error: BaseException, marker: str) -> None:
    """Assert package-owned traceback frame locals never retain ``marker``."""
    tb = error.__traceback__
    while tb is not None:
        frame = tb.tb_frame
        filename = Path(frame.f_code.co_filename).as_posix()
        if "/src/scrapy_extension/" in filename:
            assert marker not in repr(frame.f_locals)
            assert not _graph_contains(frame.f_locals, marker)
        tb = tb.tb_next


def _assert_redacted_error(
    error: BaseException,
    marker: str,
    *,
    check_frames: bool = True,
    check_pydantic: bool = False,
) -> None:
    """Assert no public diagnostic surface retains ``marker``."""
    assert marker not in str(error)
    assert marker not in repr(error)
    assert marker not in repr(getattr(error, "args", ()))
    assert marker not in repr(getattr(error, "__dict__", {}))
    assert marker not in "".join(
        traceback.format_exception(type(error), error, error.__traceback__)
    )
    for linked in (
        getattr(error, "__cause__", None),
        getattr(error, "__context__", None),
    ):
        if linked is not None:
            assert marker not in str(linked)
            assert marker not in repr(linked)
            if check_frames:
                _assert_no_marker_in_package_frames(linked, marker)
    if check_pydantic:
        json_method = getattr(error, "json", None)
        if callable(json_method):
            assert marker not in str(json_method())
        errors_method = getattr(error, "errors", None)
        if callable(errors_method):
            assert marker not in repr(errors_method())
    if check_frames:
        _assert_no_marker_in_package_frames(error, marker)


# ---------------------------------------------------------------------------
# Settings sources
# ---------------------------------------------------------------------------

_RABBIT_BASE = {"username": "crawler", "password": "secret"}

_SETTINGS_INVALID_CASES: tuple[tuple[type[Any], str, Callable[[str], str]], ...] = (
    (RedisSettings, "host", lambda m: f"bad host {m}"),
    (RedisSettings, "port", lambda m: f"port-{m}"),
    (RedisSettings, "mode", lambda m: f"bad-{m}"),
    (RedisSettings, "namespace", lambda m: f"bad/{m}"),
    (RedisSettings, "allow_remote_plaintext", lambda m: f"notbool-{m}"),
    (RedisSettings, "db", lambda m: f"db-{m}"),
    (MongoDBSettings, "uri", lambda m: f"http://{m}"),
    (MongoDBSettings, "database", lambda m: f"bad/{m}"),
    (MongoDBSettings, "mode", lambda m: f"bad-{m}"),
    (MongoDBSettings, "tls_enabled", lambda m: f"notbool-{m}"),
    (MongoDBSettings, "w", lambda m: f"bad-{m}"),
    (MongoDBSettings, "max_pool_size", lambda m: f"pool-{m}"),
    (KafkaSettings, "bootstrap_servers", lambda m: f"bad host {m}"),
    (KafkaSettings, "mode", lambda m: f"bad-{m}"),
    (KafkaSettings, "acks", lambda m: f"bad-{m}"),
    (KafkaSettings, "security_protocol", lambda m: f"bad-{m}"),
    (KafkaSettings, "max_priority_partitions", lambda m: f"part-{m}"),
    (RabbitMQSettings, "host", lambda m: f"bad host {m}"),
    (RabbitMQSettings, "port", lambda m: f"port-{m}"),
    (RabbitMQSettings, "mode", lambda m: f"bad-{m}"),
    (RabbitMQSettings, "virtual_host", lambda m: f"bad {m}"),
    (PulsarSettings, "service_url", lambda m: f"not-a-url-{m}"),
    (PulsarSettings, "subscription_name", lambda m: f"bad {m}"),
    (PulsarSettings, "mode", lambda m: f"bad-{m}"),
    (ElasticSearchSettings, "mode", lambda m: f"bad-{m}"),
    (ElasticSearchSettings, "queue_index", lambda m: f"BAD/{m}"),
    (ElasticSearchSettings, "verify_certs", lambda m: f"notbool-{m}"),
    (MemcachedSettings, "host", lambda m: f"bad host {m}"),
    (MemcachedSettings, "port", lambda m: f"port-{m}"),
    (MemcachedSettings, "mode", lambda m: f"bad-{m}"),
    (MemcachedSettings, "connect_timeout", lambda m: f"timeout-{m}"),
    (MemcachedSettings, "allow_flush_all", lambda m: f"notbool-{m}"),
    (SqsSettings, "mode", lambda m: f"bad-{m}"),
    (SqsSettings, "region_name", lambda m: f"bad region {m}"),
    (SqsSettings, "endpoint_url", lambda m: f"ftp://bad/{m}"),
    (SqsSettings, "visibility_timeout", lambda m: f"vis-{m}"),
    (DynamoDBSettings, "mode", lambda m: f"bad-{m}"),
    (DynamoDBSettings, "table_name", lambda m: f"bad/{m}"),
    (DynamoDBSettings, "region_name", lambda m: f"bad region {m}"),
    (DynamoDBSettings, "endpoint_url", lambda m: f"ftp://bad/{m}"),
    (RocketMQSettings, "namesrv_address", lambda m: f"bad host {m}"),
    (RocketMQSettings, "topic_prefix", lambda m: f"bad/{m}"),
    (RocketMQSettings, "mode", lambda m: f"bad-{m}"),
    (Settings, "backend_type", lambda m: f"bad backend {m}"),
    (Settings, "serializer", lambda m: f"xml-{m}"),
    (Settings, "retry_attempts", lambda m: f"retry-{m}"),
    (Settings, "storage_strategy", lambda m: f"bad-{m}"),
)

_SOURCES = (
    "init",
    "model_validate",
    "model_validate_json",
    "model_validate_strings",
    "env",
    "dotenv",
    "secrets",
)
_ALLOWED_SETTING_NAMES_EXTRA = frozenset(
    {"settings", "configuration", "SCRAPY_BACKEND_TYPE", "collection_names"}
)


def _base_kwargs(settings_type: type[Any]) -> dict[str, object]:
    if settings_type is RabbitMQSettings:
        return dict(_RABBIT_BASE)
    return {}


@contextmanager
def _scoped_environment(prefix: str, overrides: dict[str, str]) -> Iterator[None]:
    """Clear one model's env vars, apply overrides, and restore on exit."""
    upper_prefix = prefix.upper()
    saved = {
        key: value
        for key, value in os.environ.items()
        if key.upper().startswith(upper_prefix)
    }
    for key in list(saved):
        del os.environ[key]
    os.environ.update(overrides)
    try:
        yield
    finally:
        for key in list(os.environ):
            if key.upper().startswith(upper_prefix):
                del os.environ[key]
        os.environ.update(saved)


def _env_name(settings_type: type[Any], field_name: str) -> str:
    prefix = str(settings_type.model_config.get("env_prefix", ""))
    return f"{prefix}{field_name}".upper()


def _build_from_source(
    settings_type: type[Any],
    payload: dict[str, object],
    source: str,
    *,
    tmp_path: Path,
) -> Any:
    """Construct one settings model from a named Pydantic settings source."""
    base = _base_kwargs(settings_type)
    full_payload = {**base, **payload}
    prefix = str(settings_type.model_config.get("env_prefix", ""))
    field_name = next(iter(payload))
    value = payload[field_name]
    if source == "init":
        return settings_type(**full_payload)
    if source == "model_validate":
        return settings_type.model_validate(full_payload)
    if source == "model_validate_json":
        return settings_type.model_validate_json(json.dumps(full_payload))
    if source == "model_validate_strings":
        return settings_type.model_validate_strings(full_payload)
    env_name = _env_name(settings_type, field_name)
    assert isinstance(value, str)
    if source == "env":
        with _scoped_environment(prefix, {env_name: value}):
            return settings_type(**base, _env_file=None)
    if source == "dotenv":
        dotenv_path = tmp_path / "settings.env"
        dotenv_path.write_text(f"{env_name}={value}\n", encoding="utf-8")
        with _scoped_environment(prefix, {}):
            return settings_type(**base, _env_file=dotenv_path, _secrets_dir=None)
    if source == "secrets":
        secrets_dir = tmp_path / "secrets"
        if secrets_dir.exists():
            for child in secrets_dir.iterdir():
                child.unlink()
        else:
            secrets_dir.mkdir()
        (secrets_dir / env_name).write_text(value, encoding="utf-8")
        with _scoped_environment(prefix, {}):
            return settings_type(**base, _secrets_dir=secrets_dir, _env_file=None)
    raise AssertionError(f"Unknown source: {source}")


def _assert_settings_error_contract(
    error: BaseException,
    settings_type: type[Any],
    marker: str,
) -> None:
    """Assert settings errors are redacted and attribute a real field."""
    assert isinstance(error, (ConfigurationError, ValidationError))
    _assert_redacted_error(error, marker, check_pydantic=True)
    field_names = frozenset(settings_type.model_fields)
    allowed = field_names | _ALLOWED_SETTING_NAMES_EXTRA
    if isinstance(error, ConfigurationError):
        assert error.setting_name in allowed
        assert error.setting_value is None or error.setting_value == "***REDACTED***"
    else:
        reports = error.errors()
        assert reports
        for detail in reports:
            assert detail["input"] is None
            location = detail.get("loc")
            assert isinstance(location, (list, tuple))
            assert location
            assert location[0] in allowed


@_hyp(40)
@given(
    marker=_MARKER_TEXT,
    case_index=st.integers(min_value=0, max_value=len(_SETTINGS_INVALID_CASES) - 1),
    source=st.sampled_from(_SOURCES),
)
def test_settings_sources_reject_invalid_input_with_redacted_attributed_errors(
    marker: str,
    case_index: int,
    source: str,
    tmp_path: Path,
) -> None:
    """Every source fails closed with redacted, field-attributed errors."""
    settings_type, field_name, value_factory = _SETTINGS_INVALID_CASES[case_index]
    value = value_factory(marker)
    with pytest.raises((ConfigurationError, ValidationError)) as exc_info:
        _build_from_source(
            settings_type,
            {field_name: value},
            source,
            tmp_path=tmp_path,
        )
    _assert_settings_error_contract(exc_info.value, settings_type, marker)


_VALID_SOURCE_SCENARIOS: tuple[
    tuple[
        type[Any],
        str,
        Callable[[str], object],
        Callable[[str], str],
        tuple[str, ...],
        Callable[[str], object],
    ],
    ...,
] = (
    (
        RedisSettings,
        "host",
        lambda marker: "localhost",
        lambda marker: "localhost",
        _SOURCES,
        lambda marker: "localhost",
    ),
    (
        RedisSettings,
        "namespace",
        lambda marker: f"ns-{marker}",
        lambda marker: f"ns-{marker}",
        _SOURCES,
        lambda marker: f"ns-{marker}",
    ),
    (
        Settings,
        "serializer",
        lambda marker: "json",
        lambda marker: "json",
        _SOURCES,
        lambda marker: "json",
    ),
    (
        Settings,
        "retry_attempts",
        lambda marker: 0,
        lambda marker: "0",
        (
            "init",
            "model_validate",
            "model_validate_json",
            "env",
            "dotenv",
            "secrets",
        ),
        lambda marker: 0,
    ),
    (
        Settings,
        "dedup_strict",
        lambda marker: True,
        lambda marker: "true",
        (
            "init",
            "model_validate",
            "model_validate_json",
            "env",
            "dotenv",
            "secrets",
        ),
        lambda marker: True,
    ),
    (
        MemcachedSettings,
        "connect_timeout",
        lambda marker: 7,
        lambda marker: "7",
        (
            "init",
            "model_validate",
            "model_validate_json",
            "env",
            "dotenv",
            "secrets",
        ),
        lambda marker: 7.0,
    ),
)


def _valid_source_payload(
    source: str,
    native_factory: Callable[[str], object],
    text_factory: Callable[[str], str],
    marker: str,
) -> object:
    if source in {"init", "model_validate", "model_validate_json"}:
        return native_factory(marker)
    return text_factory(marker)


@_hyp(12)
@given(marker=_MARKER_TEXT)
def test_settings_sources_accept_valid_values_consistently(
    marker: str, tmp_path: Path
) -> None:
    """Canonical valid text and native values round-trip from every source."""
    for (
        settings_type,
        field_name,
        native_factory,
        text_factory,
        supported_sources,
        expected_factory,
    ) in _VALID_SOURCE_SCENARIOS:
        expected = expected_factory(marker)
        for source in supported_sources:
            raw_value = _valid_source_payload(
                source, native_factory, text_factory, marker
            )
            model = _build_from_source(
                settings_type,
                {field_name: raw_value},
                source,
                tmp_path=tmp_path,
            )
            actual = getattr(model, field_name)
            assert actual == expected, (settings_type.__name__, source, field_name)


_SCALAR_FIELDS: tuple[tuple[type[Any], str, str], ...] = (
    (Settings, "retry_attempts", "int"),
    (Settings, "retry_delay", "float"),
    (Settings, "dedup_strict", "bool"),
    (RedisSettings, "port", "int"),
    (MemcachedSettings, "connect_timeout", "float"),
)
_SCALAR_EDGE_TEXT = st.one_of(
    st.text(
        max_size=18,
        alphabet="0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ._+- ",
    ),
    st.sampled_from(
        (
            "",
            "true",
            "false",
            "TRUE",
            "FALSE",
            " true ",
            "1",
            "0",
            "01",
            "-0",
            "+1",
            " 1 ",
            "1 ",
            "1_0",
            "١٢",
            "nan",
            "NaN",
            "inf",
            "-inf",
            "infinity",
            "1e2",
            "1e309",
            "1.",
            "0.",
            ".5",
            "-1",
            "-0.0",
            "123",
            "65535",
            "65536",
            "9" * 4500,
        )
    ),
)


def _expected_environment_scalar(kind: str, raw: str) -> object | None:
    if kind == "int":
        if re.fullmatch(r"0|[1-9][0-9]*", raw) is None:
            return None
        try:
            return int(raw, 10)
        except ValueError:
            return None
    if kind == "float":
        if re.fullmatch(r"(?:0|[1-9][0-9]*)(?:\.[0-9]+)?", raw) is None:
            return None
        try:
            value = float(raw)
        except (OverflowError, ValueError):
            return None
        return value if value == value and abs(value) != float("inf") else None
    normalized = raw.lower()
    if normalized in {"true", "1"}:
        return True
    if normalized in {"false", "0"}:
        return False
    return None


def _scalar_value_in_bounds(field_name: str, expected: object) -> bool:
    if field_name == "retry_attempts":
        return isinstance(expected, int) and 0 <= expected <= 20
    if field_name == "port":
        return isinstance(expected, int) and 1 <= expected <= 65_535
    if field_name == "retry_delay":
        return isinstance(expected, float) and expected >= 0
    if field_name == "connect_timeout":
        return isinstance(expected, float) and 0 < expected <= 86_400
    return isinstance(expected, bool)


@_hyp(40)
@given(
    marker=_MARKER_TEXT,
    raw=_SCALAR_EDGE_TEXT,
    field_index=st.integers(min_value=0, max_value=len(_SCALAR_FIELDS) - 1),
    source=st.sampled_from(_SOURCES),
    inject_marker=st.booleans(),
)
def test_settings_scalar_grammar_edges_are_typed_and_attributed(
    marker: str,
    raw: str,
    field_index: int,
    source: str,
    inject_marker: bool,
    tmp_path: Path,
) -> None:
    """Scalar grammar accepts only canonical env text and always stays typed."""
    settings_type, field_name, kind = _SCALAR_FIELDS[field_index]
    candidate = f"1{marker}" if inject_marker else raw
    effective = candidate.strip() if source in {"dotenv", "secrets"} else candidate
    expected = _expected_environment_scalar(kind, effective)
    env_source = source in {"env", "dotenv", "secrets"}
    should_accept = (
        env_source
        and expected is not None
        and _scalar_value_in_bounds(field_name, expected)
    )
    try:
        model = _build_from_source(
            settings_type,
            {field_name: candidate},
            source,
            tmp_path=tmp_path,
        )
    except (ConfigurationError, ValidationError) as error:
        assert not should_accept, (candidate, source, field_name)
        _assert_settings_error_contract(error, settings_type, marker)
        if isinstance(error, ConfigurationError):
            assert error.setting_name in {field_name, "settings", "configuration"}
        else:
            for detail in error.errors():
                location = detail.get("loc")
                assert isinstance(location, (list, tuple))
                assert location
                assert location[0] in {field_name, "configuration"}
        return
    assert should_accept, (candidate, source, field_name)
    actual = getattr(model, field_name)
    assert type(actual) is type(expected)
    assert actual == expected
    assert _scalar_value_in_bounds(field_name, actual)


# ---------------------------------------------------------------------------
# Settings mode / transport-security cross-field rules
# ---------------------------------------------------------------------------


def _assert_cross_field_rejection(
    error: ConfigurationError,
    allowed_fields: set[str],
    marker: str,
) -> str:
    assert type(error) is ConfigurationError
    assert error.setting_name in allowed_fields
    assert error.setting_value is None or error.setting_value == "***REDACTED***"
    _assert_redacted_error(error, marker)
    assert error.setting_name is not None
    return error.setting_name


@_hyp(12)
@given(marker=_MARKER_TEXT, port=st.integers(min_value=1, max_value=65_535))
def test_redis_mode_transport_security_cross_field_rules(
    marker: str, port: int
) -> None:
    """Redis mode, TLS, credential, and plaintext-opt-in rules stay coherent."""
    remote = f"remote{marker.lower()}.example"
    password = f"pw-{marker}"
    redis_fields = set(RedisSettings.model_fields)
    scenarios: list[tuple[dict[str, object], str | None]] = [
        ({"host": "localhost"}, None),
        ({"host": "127.0.0.1"}, None),
        ({"host": remote, "allow_remote_plaintext": True}, None),
        (
            {"host": remote, "allow_remote_plaintext": False},
            "allow_remote_plaintext",
        ),
        (
            {"host": remote, "password": password, "ssl_enabled": False},
            "ssl_enabled",
        ),
        (
            {
                "host": remote,
                "username": "user",
                "ssl_enabled": True,
                "ssl_cafile": "/ca.pem",
                "ssl_check_hostname": False,
            },
            "ssl_check_hostname",
        ),
        (
            {
                "host": remote,
                "username": "user",
                "password": password,
                "ssl_enabled": True,
                "ssl_cafile": "/ca.pem",
                "ssl_check_hostname": True,
            },
            None,
        ),
        (
            {
                "host": remote,
                "username": "user",
                "ssl_enabled": True,
                "ssl_check_hostname": True,
            },
            "ssl_cafile",
        ),
        (
            {
                "mode": "sentinel",
                "sentinels": [f"{remote}:{port}"],
                "sentinel_master_name": "master",
            },
            "allow_remote_plaintext",
        ),
        (
            {
                "mode": "sentinel",
                "host": "localhost",
                "sentinels": [f"localhost:{port}"],
                "sentinel_master_name": "master",
            },
            "allow_remote_plaintext",
        ),
        ({"mode": "sentinel", "host": "localhost"}, "sentinels"),
        ({"mode": "cluster", "host": "localhost", "db": 1}, "db"),
        (
            {
                "mode": "cluster",
                "host": "localhost",
                "db": 0,
                "cluster_startup_nodes": [f"{remote}:{port}"],
            },
            "allow_remote_plaintext",
        ),
        (
            {
                "mode": "cluster",
                "host": "localhost",
                "db": 0,
                "cluster_startup_nodes": [f"localhost:{port}"],
            },
            "allow_remote_plaintext",
        ),
        (
            {
                "mode": "standalone",
                "host": "localhost",
                "sentinels": [f"localhost:{port}"],
            },
            "sentinels",
        ),
    ]
    for overrides, expected_rejection in scenarios:
        try:
            settings_obj = RedisSettings(**overrides)
        except ConfigurationError as error:
            assert expected_rejection is not None, overrides
            assert error.setting_name == expected_rejection, overrides
            _assert_cross_field_rejection(error, redis_fields, marker)
            continue
        assert expected_rejection is None, overrides
        assert settings_obj.host
        if settings_obj.mode.value == "cluster":
            assert settings_obj.db == 0
        if settings_obj.mode.value == "sentinel":
            assert settings_obj.sentinels
            assert settings_obj.sentinel_master_name.strip()
        else:
            assert settings_obj.sentinels == []
        if settings_obj.ssl_enabled:
            assert settings_obj.ssl_cafile is not None


@_hyp(10)
@given(marker=_MARKER_TEXT)
def test_mongodb_mode_transport_security_cross_field_rules(marker: str) -> None:
    """MongoDB authentication, TLS, mode, and pool rules stay coherent."""
    remote = f"mongodb://remote{marker.lower()}.example:27017"
    password = f"pw-{marker}"
    mongo_fields = set(MongoDBSettings.model_fields)
    scenarios: list[tuple[dict[str, object], str | None]] = [
        ({}, None),
        (
            {"uri": remote, "allow_remote_plaintext": False},
            "allow_remote_plaintext",
        ),
        ({"uri": remote, "allow_remote_plaintext": True}, None),
        (
            {"uri": remote, "username": "user", "password": password},
            "tls_enabled",
        ),
        (
            {
                "uri": remote,
                "username": "user",
                "password": password,
                "tls_enabled": True,
            },
            None,
        ),
        (
            {
                "uri": "mongodb://localhost:27017",
                "username": "user",
                "password": password,
            },
            None,
        ),
        (
            {"mode": "replica_set", "uri": "mongodb://localhost:27017"},
            "replica_set_name",
        ),
        (
            {
                "mode": "replica_set",
                "uri": "mongodb://localhost:27017",
                "replica_set_name": "rs0",
                "replica_set_members": ["localhost:27017"],
            },
            None,
        ),
        (
            {"mode": "atlas", "uri": "mongodb://localhost:27017"},
            "uri",
        ),
        (
            {"mode": "atlas", "uri": "mongodb+srv://example.com"},
            None,
        ),
        (
            {
                "uri": "mongodb://localhost:27017",
                "tls_enabled": True,
                "tls_allow_invalid_certificates": True,
            },
            None,
        ),
        (
            {
                "uri": remote,
                "tls_enabled": True,
                "tls_allow_invalid_certificates": True,
            },
            "tls_allow_invalid_certificates",
        ),
        (
            {
                "uri": "mongodb://localhost:27017",
                "tls_enabled": False,
                "tls_allow_invalid_certificates": True,
            },
            "tls_allow_invalid_certificates",
        ),
        (
            {"uri": "mongodb://localhost:27017", "tls_ca_file": "/ca.pem"},
            "tls_ca_file",
        ),
        ({"min_pool_size": 5, "max_pool_size": 2}, "min_pool_size"),
        (
            {
                "uri": "mongodb://localhost:27017",
                "tls_enabled": True,
                "tls_cert_file": "/cert.pem",
                "tls_key_file": "/key.pem",
            },
            "tls_key_file",
        ),
    ]
    for overrides, expected_rejection in scenarios:
        try:
            settings_obj = MongoDBSettings(**overrides)
        except ConfigurationError as error:
            assert expected_rejection is not None, overrides
            assert error.setting_name == expected_rejection, overrides
            _assert_cross_field_rejection(error, mongo_fields, marker)
            continue
        assert expected_rejection is None, overrides
        assert settings_obj.min_pool_size <= settings_obj.max_pool_size


@_hyp(10)
@given(marker=_MARKER_TEXT)
def test_kafka_mode_transport_security_cross_field_rules(marker: str) -> None:
    """Kafka SASL/TLS/plaintext/acks/partition rules stay coherent."""
    remote = f"remote{marker.lower()}.example:9092"
    password = f"pw-{marker}"
    kafka_fields = set(KafkaSettings.model_fields)
    scenarios: list[tuple[dict[str, object], str | None]] = [
        ({}, None),
        (
            {"bootstrap_servers": remote, "allow_remote_plaintext": False},
            "allow_remote_plaintext",
        ),
        (
            {"bootstrap_servers": remote, "allow_remote_plaintext": True},
            None,
        ),
        (
            {
                "bootstrap_servers": remote,
                "security_protocol": "SSL",
                "ssl_check_hostname": False,
            },
            "ssl_check_hostname",
        ),
        (
            {
                "bootstrap_servers": remote,
                "security_protocol": "SSL",
                "ssl_check_hostname": True,
                "ssl_cafile": "/ca.pem",
            },
            None,
        ),
        (
            {"security_protocol": "SASL_SSL", "ssl_cafile": "/ca.pem"},
            "sasl_mechanism",
        ),
        (
            {
                "security_protocol": "SASL_SSL",
                "sasl_mechanism": "PLAIN",
                "sasl_username": "user",
                "sasl_password": password,
                "ssl_cafile": "/ca.pem",
                "ssl_check_hostname": True,
            },
            None,
        ),
        (
            {"security_protocol": "SASL_PLAINTEXT"},
            "security_protocol",
        ),
        (
            {
                "security_protocol": "PLAINTEXT",
                "sasl_mechanism": "PLAIN",
                "sasl_username": "user",
                "sasl_password": password,
            },
            "security_protocol",
        ),
        ({"acks": 0}, "acks"),
        ({"acks": True}, "acks"),
        ({"acks": "all"}, None),
        (
            {"num_partitions": 5, "max_priority_partitions": 4},
            "num_partitions",
        ),
        ({"num_partitions": 4, "max_priority_partitions": 4}, None),
        (
            {"min_insync_replicas": 3, "replication_factor": 2},
            "min_insync_replicas",
        ),
        ({"enable_auto_commit": True}, "enable_auto_commit"),
        ({"group_id": "   "}, "group_id"),
        (
            {
                "mode": "cluster",
                "cluster_brokers": [remote],
                "allow_remote_plaintext": False,
            },
            "allow_remote_plaintext",
        ),
        (
            {
                "mode": "cluster",
                "cluster_brokers": [remote],
                "allow_remote_plaintext": True,
            },
            None,
        ),
        ({"mode": "confluent"}, "confluent_api_key"),
    ]
    for overrides, expected_rejection in scenarios:
        try:
            settings_obj = KafkaSettings(**overrides)
        except ConfigurationError as error:
            assert expected_rejection is not None, overrides
            assert error.setting_name == expected_rejection, overrides
            _assert_cross_field_rejection(error, kafka_fields, marker)
            continue
        assert expected_rejection is None, overrides
        assert settings_obj.acks in (1, "all")
        if settings_obj.security_protocol in {"SSL", "SASL_SSL"}:
            assert settings_obj.ssl_check_hostname is True


@_hyp(8)
@given(marker=_MARKER_TEXT)
def test_other_backends_mode_transport_security_cross_field_rules(
    marker: str,
) -> None:
    """Memcached/ES/Pulsar/RocketMQ enforce their documented opt-in rules."""
    remote_host = f"remote{marker.lower()}.example"
    scenarios: list[tuple[type[Any], dict[str, object], str | None]] = [
        (MemcachedSettings, {"host": remote_host}, "allow_remote_plaintext"),
        (
            MemcachedSettings,
            {"host": remote_host, "allow_remote_plaintext": True},
            None,
        ),
        (MemcachedSettings, {"host": "127.0.0.1"}, None),
        (
            ElasticSearchSettings,
            {"hosts": [f"http://{remote_host}:9200"]},
            "allow_remote_plaintext",
        ),
        (
            ElasticSearchSettings,
            {
                "hosts": [f"http://{remote_host}:9200"],
                "allow_remote_plaintext": True,
            },
            None,
        ),
        (
            ElasticSearchSettings,
            {"hosts": ["http://localhost:9200"]},
            None,
        ),
        (
            ElasticSearchSettings,
            {
                "hosts": [f"https://{remote_host}:9200"],
                "username": "user",
                "password": f"pw-{marker}",
                "verify_certs": False,
            },
            "verify_certs",
        ),
        (
            ElasticSearchSettings,
            {
                "hosts": [f"https://{remote_host}:9200"],
                "username": "user",
                "password": f"pw-{marker}",
                "verify_certs": True,
            },
            None,
        ),
        (
            ElasticSearchSettings,
            {
                "hosts": ["http://localhost:9200"],
                "username": "user",
                "password": f"pw-{marker}",
            },
            "hosts",
        ),
        (ElasticSearchSettings, {"mode": "cloud"}, "cloud_id"),
        (
            ElasticSearchSettings,
            {"mode": "cloud", "cloud_id": "cloud-id", "api_key": "key"},
            None,
        ),
        (PulsarSettings, {"service_url": "pulsar://localhost:6650"}, None),
        (
            PulsarSettings,
            {
                "service_url": f"pulsar://{remote_host}:6650",
                "allow_remote_plaintext": False,
            },
            "allow_remote_plaintext",
        ),
        (
            PulsarSettings,
            {
                "service_url": f"pulsar://{remote_host}:6650",
                "allow_remote_plaintext": True,
            },
            None,
        ),
        (
            PulsarSettings,
            {
                "service_url": f"pulsar+ssl://{remote_host}:6651",
                "allow_insecure_connection": True,
            },
            "allow_insecure_connection",
        ),
        (
            PulsarSettings,
            {
                "service_url": f"pulsar+ssl://{remote_host}:6651",
                "tls_validate_hostname": False,
            },
            "tls_validate_hostname",
        ),
        (
            PulsarSettings,
            {
                "service_url": f"pulsar://{remote_host}:6650",
                "auth_token": f"token-{marker}",
            },
            "service_url",
        ),
        (
            PulsarSettings,
            {
                "service_url": f"pulsar+ssl://{remote_host}:6651",
                "auth_token": f"token-{marker}",
            },
            None,
        ),
        (
            PulsarSettings,
            {
                "service_url": "pulsar://localhost:6650",
                "tls_trust_certs_file": "/ca.pem",
            },
            "tls_trust_certs_file",
        ),
        (
            RocketMQSettings,
            {"namesrv_address": f"{remote_host}:8081"},
            "allow_remote_plaintext",
        ),
        (
            RocketMQSettings,
            {
                "namesrv_address": f"{remote_host}:8081",
                "allow_remote_plaintext": True,
            },
            None,
        ),
        (
            RocketMQSettings,
            {
                "namesrv_address": f"{remote_host}:8081",
                "access_key": f"key-{marker}",
                "secret_key": f"secret-{marker}",
                "tls_enabled": False,
            },
            "tls_enabled",
        ),
        (
            RocketMQSettings,
            {"mode": "cloud", "namesrv_address": "localhost:8081"},
            "access_key",
        ),
    ]
    for settings_type, overrides, expected_rejection in scenarios:
        fields = set(settings_type.model_fields)
        try:
            settings_type(**overrides)
        except ConfigurationError as error:
            assert expected_rejection is not None, (
                settings_type.__name__,
                overrides,
            )
            assert error.setting_name == expected_rejection, (
                settings_type.__name__,
                overrides,
            )
            _assert_cross_field_rejection(error, fields, marker)
            continue
        assert expected_rejection is None, (settings_type.__name__, overrides)


# ---------------------------------------------------------------------------
# Snapshot repository, manifest, and GC invariants
# ---------------------------------------------------------------------------

_SNAPSHOT_SCHEMA = "scrapy-extension.queue-strategy-snapshot"
_SNAPSHOT_STATIC_ERRORS = frozenset(
    {
        "Snapshot logical key is invalid.",
        "Snapshot logical key uses the reserved chunk namespace.",
        "Snapshot logical key exceeds the storage backend limit.",
        "Snapshot manifest retrieval failed.",
        "Snapshot manifest has an invalid type.",
        "Snapshot manifest is not contiguous.",
        "Snapshot manifest is mutable.",
        "Snapshot exceeds the configured size limit.",
        "Snapshot manifest conversion failed.",
        "Snapshot manifest parsing failed.",
        "Snapshot manifest schema is invalid.",
        "Snapshot chunk retrieval failed.",
        "Snapshot chunk is missing or invalid.",
        "Snapshot chunk is not contiguous.",
        "Snapshot chunk is mutable.",
        "Snapshot chunk length validation failed.",
        "Snapshot chunk conversion failed.",
        "Snapshot length validation failed.",
        "Snapshot checksum validation failed.",
        "Snapshot assembly failed.",
        "Snapshot chunk write failed.",
        "Snapshot manifest write failed.",
        "Snapshot construction failed.",
        "Strategy snapshot has an invalid type.",
        "Strategy snapshot is not contiguous.",
        "Strategy snapshot is mutable.",
        "Strategy snapshot conversion failed.",
        "Snapshot maintenance requires explicit writer quiescence.",
        "Snapshot maintenance limits must be positive integers.",
        "Snapshot maintenance limit exceeds its hard cap.",
        "Snapshot maintenance is unavailable for this storage backend.",
        "Snapshot maintenance key listing failed.",
        "Snapshot maintenance returned an invalid key listing.",
        "Snapshot maintenance key listing exceeds its hard limit.",
        "Snapshot maintenance deletion outcome is indeterminate.",
        "Snapshot maintenance deletion was not confirmed.",
        "Snapshot repository lease reentry is not allowed.",
    }
)

_NO_LIST_OVERRIDE = object()


class _SnapshotStorage:
    """Controllable in-memory storage double for snapshot repository tests."""

    def __init__(
        self,
        values: dict[str, object] | None = None,
        *,
        backend_type: object = None,
    ) -> None:
        self.values: dict[str, object] = dict(values or {})
        self.backend_type = backend_type
        self.store_mode: str | None = None
        self.store_marker = ""
        self.store_fail_key: str | None = None
        self.retrieve_mode: str | None = None
        self.retrieve_marker = ""
        self.retrieve_fail_after: int | None = None
        self.retrieve_calls = 0
        self.retrieve_keys: list[str] = []
        self.store_calls: list[tuple[str, bytes]] = []
        self.delete_mode: str | None = None
        self.delete_marker = ""
        self.deleted: list[str] = []
        self.delete_attempts: list[str] = []
        self.list_calls = 0
        self.list_override: object = _NO_LIST_OVERRIDE

    def clear_faults(self) -> None:
        self.store_mode = None
        self.store_fail_key = None
        self.retrieve_mode = None
        self.retrieve_fail_after = None
        self.retrieve_calls = 0
        self.delete_mode = None

    def retrieve(self, key: str) -> object:
        self.retrieve_calls += 1
        self.retrieve_keys.append(key)
        if self.retrieve_mode == "raise":
            raise RuntimeError(self.retrieve_marker or key)
        if (
            self.retrieve_fail_after is not None
            and self.retrieve_calls > self.retrieve_fail_after
        ):
            raise RuntimeError(self.retrieve_marker or key)
        return self.values.get(key)

    def store(self, key: str, value: bytes) -> None:
        self.store_calls.append((key, value))
        marker = self.store_marker or key
        fault_applies = self.store_fail_key is None or key == self.store_fail_key
        if self.store_mode == "raise_before" and fault_applies:
            raise RuntimeError(marker)
        if self.store_mode == "raise_after" and fault_applies:
            self.values[key] = value
            raise RuntimeError(marker)
        self.values[key] = value

    def delete(self, key: str) -> bool:
        self.delete_attempts.append(key)
        marker = self.delete_marker or key
        if self.delete_mode == "raise_without_delete":
            raise RuntimeError(marker)
        if self.delete_mode == "keyboard_interrupt":
            raise KeyboardInterrupt(marker)
        if self.delete_mode == "raise_after_delete":
            existed = self.values.pop(key, None) is not None
            if existed:
                self.deleted.append(key)
            raise RuntimeError(marker)
        if self.delete_mode == "unconfirmed":
            return True
        if self.delete_mode == "false":
            return False
        existed = self.values.pop(key, None) is not None
        if existed:
            self.deleted.append(key)
        return existed

    def list_storage_keys(self, prefix: str, *, limit: int | None = None) -> object:
        self.list_calls += 1
        override = self.list_override
        if override is not _NO_LIST_OVERRIDE:
            if callable(override):
                return override(prefix, limit)
            return override
        keys = [key for key in self.values if key.startswith(prefix)]
        return keys if limit is None else keys[:limit]


def _assert_frame_reprs_clean(error: BaseException, marker: str) -> None:
    """Assert package-owned traceback frame locals do not print ``marker``."""
    tb = error.__traceback__
    while tb is not None:
        frame = tb.tb_frame
        filename = Path(frame.f_code.co_filename).as_posix()
        if "/src/scrapy_extension/" in filename:
            assert marker not in repr(frame.f_locals)
        tb = tb.tb_next


def _assert_snapshot_error(error: SnapshotRepositoryError, marker: str) -> None:
    assert type(error) is SnapshotRepositoryError
    assert str(error) in _SNAPSHOT_STATIC_ERRORS or any(
        str(error).startswith(prefix)
        for prefix in ("Snapshot maintenance was partial; confirmed deletions=",)
    )
    assert error.__cause__ is None
    assert error.__context__ is None
    _assert_redacted_error(error, marker, check_frames=False)
    _assert_frame_reprs_clean(error, marker)


@_hyp(60)
@given(raw=st.one_of(st.binary(max_size=96), st.text(max_size=96).map(str.encode)))
def test_snapshot_read_fuzz_fails_closed_on_arbitrary_wire_bytes(
    raw: bytes,
) -> None:
    """Arbitrary stored bytes return only raw legacy state or a static error."""
    key = "snapshot:read-fuzz"
    storage = _SnapshotStorage({key: raw})
    repository = SnapshotRepository(storage, max_bytes=64, chunk_bytes=8)
    try:
        result = repository.read(key)
    except SnapshotRepositoryError as error:
        _assert_snapshot_error(error, "never-present-marker")
        return
    assert type(result) is SnapshotRead
    assert result.found is True
    if result.manifest:
        assert result.state is None or isinstance(result.state, bytes)
    else:
        assert result.state == raw


@_hyp(40)
@given(
    marker=_MARKER_TEXT,
    field=st.sampled_from(
        (
            "version",
            "generation",
            "length",
            "chunk_bytes",
            "chunks",
            "sha256",
            "state",
            "missing",
            "extra",
        )
    ),
    mutation=st.sampled_from(
        (
            "marker",
            "wrong_hex",
            "negative",
            "bool",
            "huge_int",
            "none",
            "list",
            "mapping",
        )
    ),
)
def test_snapshot_manifest_fuzz_rejects_tampered_fields_without_marker_echo(
    marker: str, field: str, mutation: str
) -> None:
    """Malformed manifest fields fail closed with static, marker-free errors."""
    key = "snapshot:manifest-fuzz"
    generation = "a" * 32
    state = b"abcd"
    base: dict[str, object] = {
        "schema": _SNAPSHOT_SCHEMA,
        "version": 7,
        "generation": generation,
        "length": len(state),
        "chunk_bytes": 4,
        "chunks": 1,
        "sha256": hashlib.sha256(state).hexdigest(),
        "state": "bytes",
    }
    replacements: dict[str, object] = {
        "marker": marker,
        "wrong_hex": "g" * 32,
        "negative": -1,
        "bool": True,
        "huge_int": 10**400,
        "none": None,
        "list": [marker],
        "mapping": {"password": marker},
    }
    if field == "missing":
        base.pop("sha256")
        base["padding"] = marker
    elif field == "extra":
        base[f"extra_{mutation}"] = replacements[mutation]
    else:
        base[field] = replacements[mutation]
    raw = json.dumps(base, separators=(",", ":")).encode("utf-8")
    storage = _SnapshotStorage({key: raw})
    repository = SnapshotRepository(storage, max_bytes=64, chunk_bytes=8)
    chunk_key = repository._chunk_key(key, generation, 0)
    storage.values[chunk_key] = state
    with pytest.raises(SnapshotRepositoryError) as exc_info:
        repository.read(key)
    _assert_snapshot_error(exc_info.value, marker)
    assert key in storage.values


@_hyp(6)
@given(
    marker=_MARKER_TEXT,
    mode=st.sampled_from(("schema", "chunk_bytes_first", "legacy")),
    padding=st.integers(min_value=0, max_value=128),
)
def test_snapshot_oversized_manifest_fails_closed_or_preserves_legacy_raw(
    marker: str, mode: str, padding: int
) -> None:
    """Oversized current manifests fail closed; legacy raw stays bounded."""
    key = "snapshot:oversized"
    target_size = 64 * 1024 + 64 + padding
    if mode == "schema":
        prefix = f'{{"schema":"{_SNAPSHOT_SCHEMA}","marker":"{marker}","pad":"'.encode()
    elif mode == "chunk_bytes_first":
        prefix = f'{{"chunk_bytes":"{marker}","pad":"'.encode()
    else:
        prefix = f'{{"legacy":"{marker}","pad":"'.encode()
    suffix = b'"}'
    raw = prefix + b"x" * max(0, target_size - len(prefix) - len(suffix)) + suffix
    storage = _SnapshotStorage({key: raw})
    repository = SnapshotRepository(
        storage, max_bytes=128 * 1024, chunk_bytes=64 * 1024
    )
    if mode in {"schema", "chunk_bytes_first"}:
        with pytest.raises(SnapshotRepositoryError) as exc_info:
            repository.read(key)
        _assert_snapshot_error(exc_info.value, marker)
        assert str(exc_info.value) == "Snapshot manifest schema is invalid."
        return
    try:
        result = repository.read(key)
    except SnapshotRepositoryError as error:
        _assert_snapshot_error(error, marker)
        return
    assert result.found is True
    assert result.manifest is False
    assert result.state == raw


@_hyp(12)
@given(
    marker=_MARKER_TEXT,
    old_state=st.binary(min_size=1, max_size=12),
    new_state=st.binary(min_size=0, max_size=12),
    fault=st.sampled_from(
        (
            "none",
            "raise_after",
            "raise_before",
            "raise_before_retrieve_fail",
            "manifest_only_fail",
        )
    ),
)
def test_snapshot_commit_storage_failures_preserve_previous_manifest(
    marker: str, old_state: bytes, new_state: bytes, fault: str
) -> None:
    """A failed manifest/chunk write never replaces the prior committed state."""
    key = "snapshot:commit-fault"
    storage = _SnapshotStorage()
    repository = SnapshotRepository(storage, max_bytes=16, chunk_bytes=4)
    repository.commit(key, old_state)
    storage.store_marker = marker
    storage.retrieve_marker = marker
    if fault == "raise_after":
        storage.store_mode = "raise_after"
    elif fault == "raise_before":
        storage.store_mode = "raise_before"
    elif fault == "raise_before_retrieve_fail":
        storage.store_mode = "raise_before"
        storage.retrieve_mode = "raise"
    elif fault == "manifest_only_fail":
        storage.store_mode = "raise_before"
        storage.store_fail_key = key
    try:
        repository.commit(key, new_state)
    except SnapshotRepositoryError as error:
        assert fault in {
            "raise_before",
            "raise_before_retrieve_fail",
            "manifest_only_fail",
        }
        _assert_snapshot_error(error, marker)
        if fault == "manifest_only_fail" or new_state == b"":
            assert str(error) == "Snapshot manifest write failed."
        else:
            assert str(error) == "Snapshot chunk write failed."
        storage.clear_faults()
        restored = repository.read(key)
        assert restored.found is True
        assert restored.state == old_state
    else:
        assert fault in {"none", "raise_after"}
        storage.clear_faults()
        restored = repository.read(key)
        assert restored.found is True
        assert restored.state == new_state
    assert repository._active_commits == 0
    assert repository._commit_threads == {}
    assert not repository._reader_threads


@_hyp(25)
@given(
    marker=_MARKER_TEXT,
    extra=st.binary(min_size=0, max_size=10),
    mutation=st.sampled_from(
        (
            "flip_chunk",
            "truncate_chunk",
            "drop_chunk",
            "checksum",
            "length",
            "schema_version",
            "extra_chunk",
            "legacy_garbage",
        )
    ),
)
def test_snapshot_tampered_chunks_and_checksums_fail_closed(
    marker: str, extra: bytes, mutation: str
) -> None:
    """Content, length, checksum, and schema tampering never return corrupt data."""
    key = "snapshot:tamper"
    state = marker.encode("utf-8") + extra
    assert 5 <= len(state) <= 24
    storage = _SnapshotStorage()
    repository = SnapshotRepository(storage, max_bytes=32, chunk_bytes=4)
    repository.commit(key, state)
    raw_manifest = storage.values[key]
    assert isinstance(raw_manifest, bytes)
    manifest = json.loads(raw_manifest)
    generation = manifest["generation"]
    chunk_key = repository._chunk_key(key, generation, 0)
    if mutation == "flip_chunk":
        chunk = storage.values[chunk_key]
        assert isinstance(chunk, bytes)
        storage.values[chunk_key] = bytes([chunk[0] ^ 0xFF]) + chunk[1:]
    elif mutation == "truncate_chunk":
        chunk = storage.values[chunk_key]
        assert isinstance(chunk, bytes)
        storage.values[chunk_key] = chunk[:-1]
    elif mutation == "drop_chunk":
        del storage.values[chunk_key]
    elif mutation == "checksum":
        manifest["sha256"] = "0" * 64
        storage.values[key] = json.dumps(manifest, separators=(",", ":")).encode()
    elif mutation == "length":
        manifest["length"] = int(manifest["length"]) + 1
        storage.values[key] = json.dumps(manifest, separators=(",", ":")).encode()
    elif mutation == "schema_version":
        manifest["version"] = 99
        storage.values[key] = json.dumps(manifest, separators=(",", ":")).encode()
    elif mutation == "extra_chunk":
        unreferenced = repository._chunk_key(key, "f" * 32, 0)
        storage.values[unreferenced] = marker.encode()
    else:
        storage.values[key] = marker.encode()
    try:
        result = repository.read(key)
    except SnapshotRepositoryError as error:
        assert mutation != "extra_chunk"
        _assert_snapshot_error(error, marker)
        return
    if mutation == "extra_chunk":
        assert result.found is True
        assert result.manifest is True
        assert result.state == state
    elif mutation == "legacy_garbage":
        assert result.found is True
        assert result.manifest is False
        assert result.state == marker.encode()
    else:
        raise AssertionError(f"Tampered snapshot unexpectedly read: {mutation}")


_V2_CHUNK_PREFIX = "queue:snapshot-chunk:v2:"


@_hyp(20)
@given(
    marker=_MARKER_TEXT,
    state=st.binary(min_size=1, max_size=12),
    gen_seeds=st.lists(
        st.text(alphabet="abcdef0123456789", min_size=32, max_size=32),
        min_size=1,
        max_size=3,
    ),
    duplicate=st.booleans(),
    max_generations=st.integers(min_value=1, max_value=3),
    max_deletions=st.integers(min_value=1, max_value=5),
)
def test_snapshot_gc_deletes_only_owned_old_canonical_chunks(
    marker: str,
    state: bytes,
    gen_seeds: list[str],
    duplicate: bool,
    max_generations: int,
    max_deletions: int,
) -> None:
    """GC respects ownership, canonical keys, duplicates, and hard limits."""
    key = "snapshot:gc"
    storage = _SnapshotStorage()
    repository = SnapshotRepository(storage, max_bytes=64, chunk_bytes=8)
    repository.commit(key, state)
    current = repository.read(key)
    assert current.generation is not None
    current_generation = current.generation
    old_generations = sorted({gen for gen in gen_seeds if gen != current_generation})
    if not old_generations:
        old_generations = ["0" * 32 if current_generation != "0" * 32 else "1" * 32]
    old_by_generation: dict[str, list[str]] = {}
    for generation in old_generations:
        indices = (0, 1) if generation[-1] in "01" else (0,)
        keys: list[str] = []
        for index in indices:
            chunk_key = repository._chunk_key(key, generation, index)
            storage.values[chunk_key] = marker.encode()
            keys.append(chunk_key)
        old_by_generation[generation] = keys
    prefix = f"{_V2_CHUNK_PREFIX}{hashlib.sha256(key.encode('utf-8')).hexdigest()}:"
    other_key_generation = old_generations[0]
    decoy_keys = [
        repository._legacy_chunk_key(key, current_generation, 0),
        repository._chunk_key("snapshot:other", other_key_generation, 0),
        f"{prefix}{other_key_generation}:01",
        f"{prefix}A{other_key_generation[1:]}:0",
        f"{prefix}{other_key_generation}:{MAX_SNAPSHOT_CHUNKS}",
        f"{prefix}{other_key_generation}:-1",
        f"{prefix}garbage:{marker}",
    ]
    decoy_keys = [decoy for decoy in decoy_keys if decoy not in storage.values]
    for position, decoy in enumerate(decoy_keys):
        storage.values[decoy] = f"decoy-{position}-{marker}".encode()
    current_chunk_keys = [
        candidate
        for candidate in list(storage.values)
        if candidate.startswith(prefix)
        and candidate not in decoy_keys
        and all(candidate not in keys for keys in old_by_generation.values())
    ]
    listing: list[object] = []
    for generation in old_generations:
        for chunk_key in old_by_generation[generation]:
            listing.append(chunk_key)
            if duplicate:
                listing.append(chunk_key)
    listing.extend(decoy_keys)
    listing.extend(current_chunk_keys)
    if duplicate:
        listing.extend([123, None, marker])
    storage.list_override = lambda _prefix, _limit: list(listing)
    selected_generations = old_generations[:max_generations]
    selected_pool = [
        chunk_key
        for generation in selected_generations
        for chunk_key in old_by_generation[generation]
    ]
    expected_count = min(max_deletions, len(selected_pool))
    deleted = repository.gc(
        key,
        quiescent=True,
        max_generations=max_generations,
        max_deletions=max_deletions,
    )
    assert deleted == expected_count
    assert len(storage.deleted) == expected_count
    assert set(storage.deleted) <= set(selected_pool)
    assert len(set(storage.deleted)) == expected_count
    assert deleted <= max_deletions
    deleted_generations = {
        chunk_key.rsplit(":", 1)[0].rsplit(":", 1)[1] for chunk_key in storage.deleted
    }
    assert deleted_generations <= set(selected_generations)
    if expected_count == len(selected_pool):
        assert set(storage.deleted) == set(selected_pool)
    for generation in old_generations:
        if generation not in selected_generations:
            for chunk_key in old_by_generation[generation]:
                assert chunk_key in storage.values
    for decoy in decoy_keys:
        assert decoy in storage.values
    for chunk_key in current_chunk_keys:
        assert chunk_key in storage.values
    restored = repository.read(key)
    assert restored.found is True
    assert restored.state == state
    assert repository._maintenance_active is False
    assert repository._maintenance_owner is None


@_hyp(12)
@given(
    marker=_MARKER_TEXT,
    state=st.binary(min_size=1, max_size=8),
    mode=st.sampled_from(
        (
            "none",
            "string",
            "bytes",
            "raise",
            "not_implemented",
            "bad_iterator",
            "raising_generator",
            "too_many",
        )
    ),
)
def test_snapshot_gc_rejects_hostile_listing_without_deleting(
    marker: str, state: bytes, mode: str
) -> None:
    """Invalid/raising listings fail closed before any chunk is deleted."""
    key = "snapshot:gc-listing"
    storage = _SnapshotStorage()
    repository = SnapshotRepository(storage, max_bytes=64, chunk_bytes=8)
    repository.commit(key, state)
    old_key = repository._chunk_key(key, "b" * 32, 0)
    storage.values[old_key] = b"old"
    if mode == "none":
        storage.list_override = None
    elif mode == "string":
        storage.list_override = marker
    elif mode == "bytes":
        storage.list_override = marker.encode()
    elif mode == "raise":

        def _raise(_prefix: str, _limit: int | None) -> object:
            raise RuntimeError(marker)

        storage.list_override = _raise
    elif mode == "not_implemented":

        def _missing(_prefix: str, _limit: int | None) -> object:
            raise NotImplementedError(marker)

        storage.list_override = _missing
    elif mode == "bad_iterator":

        class _BadIterable:
            def __iter__(self) -> Iterator[object]:
                raise RuntimeError(marker)

        storage.list_override = _BadIterable()
    else:

        def _generator(_prefix: str, _limit: int | None) -> object:
            if mode == "too_many":

                def _too_many() -> Iterator[object]:
                    for _ in range(MAX_SNAPSHOT_GC_LISTING + 1):
                        yield old_key

                return _too_many()

            def _iter() -> Iterator[object]:
                yield old_key
                raise RuntimeError(marker)

            return _iter()

        storage.list_override = _generator
    with pytest.raises(SnapshotRepositoryError) as exc_info:
        repository.gc(key, quiescent=True)
    _assert_snapshot_error(exc_info.value, marker)
    assert storage.deleted == []
    assert old_key in storage.values
    assert repository._maintenance_active is False
    storage.list_override = _NO_LIST_OVERRIDE
    assert repository.read(key).state == state


@_hyp(20)
@given(
    marker=_MARKER_TEXT,
    kind=st.sampled_from(
        (
            "space",
            "bang",
            "empty",
            "reserved_v2",
            "reserved_v1",
            "long_memcached",
            "valid_absent",
        )
    ),
)
def test_snapshot_logical_key_fuzz_is_static_or_round_trips(
    marker: str, kind: str
) -> None:
    """Invalid logical keys fail with static errors; valid keys round-trip."""
    storage = _SnapshotStorage(backend_type=BackendType.MEMCACHED)
    repository = SnapshotRepository(storage, max_bytes=64, chunk_bytes=8)
    if kind == "space":
        key = f"bad key {marker}"
    elif kind == "bang":
        key = f"{marker}!"
    elif kind == "empty":
        key = ""
    elif kind == "reserved_v2":
        key = f"{_V2_CHUNK_PREFIX}{marker}"
    elif kind == "reserved_v1":
        key = f"queue:snapshot-chunk:v1:{marker}"
    elif kind == "long_memcached":
        key = "a" * 251 + marker
    else:
        key = f"snapshot:valid:{marker}"
    if kind == "valid_absent":
        framework_read = repository.read(key)
        assert framework_read == SnapshotRead(False, None, False)
        repository.commit(key, b"state")
        assert repository.read(key).state == b"state"
        with pytest.raises(ValueError, match="quiescence"):
            repository.gc(key, quiescent=False)
        return
    for operation in (
        lambda: repository.read(key),
        lambda: repository.commit(key, b"state"),
        lambda: repository.gc(key, quiescent=True),
    ):
        with pytest.raises(SnapshotRepositoryError) as exc_info:
            operation()
        _assert_snapshot_error(exc_info.value, marker)
    assert storage.store_calls == []
    assert storage.deleted == []


def _assert_repository_leases_clean(repository: SnapshotRepository) -> None:
    assert repository._active_readers == 0
    assert repository._active_commits == 0
    assert repository._reader_threads == {}
    assert repository._commit_threads == {}
    assert repository._maintenance_active is False
    assert repository._maintenance_owner is None


@_hyp(10)
@given(
    marker=_MARKER_TEXT,
    state=st.binary(min_size=1, max_size=6),
    operation=st.sampled_from(
        (
            "read_manifest_fail",
            "read_chunk_fail",
            "commit_chunk_fail",
            "commit_manifest_fail",
            "gc_list_fail",
            "gc_delete_unconfirmed",
            "gc_delete_raises",
            "gc_keyboard_interrupt",
        )
    ),
)
def test_snapshot_repository_failures_release_all_leases(
    marker: str, state: bytes, operation: str
) -> None:
    """Failures, unconfirmed deletes, and interrupts never strand a lease."""
    key = "snapshot:leases"
    storage = _SnapshotStorage()
    repository = SnapshotRepository(storage, max_bytes=16, chunk_bytes=4)
    repository.commit(key, state)
    old_chunk = repository._chunk_key(key, "e" * 32, 0)
    storage.values[old_chunk] = b"older"
    storage.store_marker = marker
    storage.retrieve_marker = marker
    storage.delete_marker = marker
    expected_message: str | None = None
    expected_interrupt: BaseException | None = None
    if operation == "read_manifest_fail":
        storage.retrieve_mode = "raise"
        expected_message = "Snapshot manifest retrieval failed."
        invoke = lambda: repository.read(key)
    elif operation == "read_chunk_fail":
        storage.retrieve_fail_after = 1
        expected_message = "Snapshot chunk retrieval failed."
        invoke = lambda: repository.read(key)
    elif operation == "commit_chunk_fail":
        storage.store_mode = "raise_before"
        expected_message = "Snapshot chunk write failed."
        invoke = lambda: repository.commit(key, b"changed")
    elif operation == "commit_manifest_fail":
        storage.store_mode = "raise_before"
        expected_message = "Snapshot manifest write failed."
        invoke = lambda: repository.commit(key, b"")
    elif operation == "gc_list_fail":

        def _raise_listing(_prefix: str, _limit: int | None) -> object:
            raise RuntimeError(marker)

        storage.list_override = _raise_listing
        expected_message = "Snapshot maintenance key listing failed."
        invoke = lambda: repository.gc(key, quiescent=True)
    elif operation == "gc_delete_unconfirmed":
        storage.delete_mode = "unconfirmed"
        expected_message = "Snapshot maintenance was partial; confirmed deletions=0."
        invoke = lambda: repository.gc(key, quiescent=True)
    elif operation == "gc_delete_raises":
        storage.delete_mode = "raise_without_delete"
        expected_message = "Snapshot maintenance was partial; confirmed deletions=0."
        invoke = lambda: repository.gc(key, quiescent=True)
    else:
        storage.delete_mode = "keyboard_interrupt"
        expected_interrupt = KeyboardInterrupt(marker)
        invoke = lambda: repository.gc(key, quiescent=True)
    if expected_interrupt is not None:
        with pytest.raises(KeyboardInterrupt):
            invoke()
    else:
        with pytest.raises(SnapshotRepositoryError) as exc_info:
            invoke()
        error = exc_info.value
        _assert_snapshot_error(error, marker)
        assert expected_message is not None
        if expected_message.endswith("deletions=0."):
            assert str(error).startswith(expected_message)
            assert error.confirmed_deletions == 0
        else:
            assert str(error) == expected_message
    storage.clear_faults()
    storage.list_override = _NO_LIST_OVERRIDE
    storage.delete_mode = None
    _assert_repository_leases_clean(repository)
    restored = repository.read(key)
    assert restored.found is True
    assert restored.state == state


def _wait_until(predicate: Callable[[], bool], timeout: float = 2.0) -> bool:
    deadline = threading.Event()
    steps = max(1, int(timeout / 0.005))
    for _ in range(steps):
        if predicate():
            return True
        deadline.wait(0.005)
    return bool(predicate())


def test_snapshot_repository_fence_serializes_maintenance_and_blocks_reentry() -> None:
    """Maintenance waits for readers, releases cleanly, and refuses reentry."""
    key = "snapshot:fence"
    storage = _SnapshotStorage()
    repository = SnapshotRepository(storage, max_bytes=32, chunk_bytes=8)
    repository.commit(key, b"fenced-state")
    blocked_once = {"active": True}
    block_entered = threading.Event()
    release = threading.Event()
    original_retrieve = storage.retrieve

    def blocking_retrieve(stored_key: str) -> object:
        if blocked_once["active"]:
            blocked_once["active"] = False
            block_entered.set()
            assert release.wait(timeout=2.0)
        return original_retrieve(stored_key)

    storage.retrieve = blocking_retrieve  # type: ignore[method-assign]
    reader_result: list[SnapshotRead] = []
    reader_errors: list[BaseException] = []
    gc_result: list[int] = []
    gc_errors: list[BaseException] = []

    def run_reader() -> None:
        try:
            reader_result.append(repository.read(key))
        except BaseException as error:  # pragma: no cover - assertion aid
            reader_errors.append(error)

    def run_gc() -> None:
        try:
            gc_result.append(repository.gc(key, quiescent=True))
        except BaseException as error:  # pragma: no cover - assertion aid
            gc_errors.append(error)

    reader = threading.Thread(target=run_reader)
    reader.start()
    try:
        assert block_entered.wait(timeout=2.0)
        gc_thread = threading.Thread(target=run_gc)
        gc_thread.start()
        try:
            assert _wait_until(lambda: repository._maintenance_active)
            assert gc_result == []
            assert gc_errors == []
            release.set()
            reader.join(timeout=2.0)
            gc_thread.join(timeout=2.0)
            assert not reader.is_alive()
            assert not gc_thread.is_alive()
        finally:
            release.set()
            gc_thread.join(timeout=2.0)
    finally:
        release.set()
        reader.join(timeout=2.0)
    assert reader_errors == []
    assert gc_errors == []
    assert reader_result
    assert reader_result[0].state == b"fenced-state"
    assert gc_result == [0]
    _assert_repository_leases_clean(repository)
    with repo_maintenance(repository):
        with pytest.raises(SnapshotRepositoryError, match="reentry"):
            repository.read(key)
        with pytest.raises(SnapshotRepositoryError, match="reentry"):
            repository.commit(key, b"changed")
        with pytest.raises(SnapshotRepositoryError, match="reentry"):
            with repo_maintenance(repository):
                pass
    _assert_repository_leases_clean(repository)
    assert repository.read(key).state == b"fenced-state"


@contextmanager
def repo_maintenance(repository: SnapshotRepository) -> Iterator[None]:
    with repository._maintenance_lease():
        yield


# ---------------------------------------------------------------------------
# Queue-strategy snapshot/restore atomicity
# ---------------------------------------------------------------------------


def _live_strategies() -> list[tuple[str, Any]]:
    manager = MagicMock(name="ConnectionManager")
    manager.get_queue_backend.return_value = MagicMock(name="QueueBackend")
    delay = DelayQueueStrategy(manager, clock=lambda: 100.0, wall_clock=lambda: 1_000.0)
    delay.push("q", b"live-delay", delay=10.0, priority=1.0)
    wheel = TimeWheelQueueStrategy(
        manager, clock=lambda: 100.0, wall_clock=lambda: 1_000.0
    )
    wheel.push("q", b"live-wheel", delay=5.0, priority=2.0)
    ring = RingBufferQueueStrategy(manager, capacity=4)
    ring.push("q", b"live-ring")
    round_robin = RoundRobinQueueStrategy(manager)
    round_robin.push("q", b"live-rr", source="source-a")
    return [
        ("delay", delay),
        ("time_wheel", wheel),
        ("ring_buffer", ring),
        ("round_robin", round_robin),
    ]


def _assert_strategy_restore_error(error: BaseException, marker: str) -> None:
    assert type(error) is QueueStrategyRestoreError
    assert str(error) == "Queue strategy snapshot restore failed."
    assert error.operation == "restore"
    assert error.queue_name is None
    _assert_redacted_error(error, marker, check_frames=False)


@_hyp(30)
@given(marker=_MARKER_TEXT, extra=st.binary(max_size=24))
def test_strategy_restore_arbitrary_short_bytes_fail_atomically(
    marker: str, extra: bytes
) -> None:
    """Short hostile bytes always raise the static error and keep live state."""
    raw = (marker.encode("utf-8") + extra)[:24]
    for _name, strategy in _live_strategies():
        before = strategy.snapshot()
        assert before is not None
        with pytest.raises(QueueStrategyRestoreError) as exc_info:
            strategy.restore(raw)
        _assert_strategy_restore_error(exc_info.value, marker)
        assert strategy.snapshot() == before
        strategy.restore(None)
        assert strategy.snapshot() == before


def _hostile_strategy_state(strategy_name: str, kind: str, marker: str) -> bytes:
    valid_item = base64.b64encode(b"item").decode("ascii")
    if strategy_name == "delay":
        base: dict[str, object] = {
            "version": 1,
            "strategy": "delay",
            "items": [],
        }
        container = "items"
    elif strategy_name == "time_wheel":
        base = {
            "version": 1,
            "strategy": "time_wheel",
            "slots_flat": [],
            "overflow": [],
        }
        container = "slots_flat"
    elif strategy_name == "ring_buffer":
        base = {
            "version": 1,
            "strategy": "ring_buffer",
            "items": [],
            "dropped": 0,
        }
        container = "items"
    else:
        base = {
            "version": 1,
            "strategy": "round_robin",
            "sources": [],
        }
        container = "sources"
    if kind == "wrong_version":
        base["version"] = 99
    elif kind == "wrong_strategy":
        base["strategy"] = marker
    elif kind == "container_type":
        base[container] = marker
    elif kind == "entry_type":
        base[container] = [123] if strategy_name == "ring_buffer" else [marker]
    elif kind == "bad_base64":
        bad = f"!!!{marker}"
        if strategy_name == "delay":
            base["items"] = [{"ready_at": 1.0, "item_b64": bad, "priority": 0.0}]
        elif strategy_name == "time_wheel":
            base["slots_flat"] = [{"ready_at": 1.0, "item_b64": bad, "priority": 0.0}]
        elif strategy_name == "ring_buffer":
            base["items"] = [bad]
        else:
            base["sources"] = [{"source": "s", "items": [bad]}]
    elif kind == "huge_int":
        base["version"] = 10**400
    elif kind == "bad_flag":
        base["version"] = True
    elif kind == "missing_field":
        del base[container]
    elif kind == "duplicate_key":
        raw = json.dumps(base).replace('"version": 1', '"version": 1, "version": 99', 1)
        return raw.encode("utf-8")
    elif kind == "truncated":
        return (
            f'{{"strategy": "{strategy_name}", "version": 1, "{container}": [{marker}'
        ).encode()
    elif kind == "nan_literal":
        if strategy_name == "delay":
            raw = (
                '{"version": 2, "strategy": "delay", '
                '"snapshot_wall_time": 0.0, "items": ['
                f'{{"remaining": NaN, "item_b64": "{valid_item}", '
                '"priority": 0.0}]}'
            )
        elif strategy_name == "time_wheel":
            raw = (
                '{"version": 2, "strategy": "time_wheel", '
                '"snapshot_wall_time": 0.0, "slots_flat": ['
                f'{{"remaining": NaN, "item_b64": "{valid_item}", '
                '"priority": 0.0}], "overflow": []}'
            )
        elif strategy_name == "ring_buffer":
            raw = (
                '{"version": 1, "strategy": "ring_buffer", "items": [], "dropped": NaN}'
            )
        else:
            raw = (
                '{"version": 1, "strategy": "round_robin", '
                '"sources": [{"source": NaN, "items": []}]}'
            )
        return raw.encode("utf-8")
    elif kind == "nested_array":
        return b"[" * 40 + b"0" + b"]" * 40
    else:
        raise AssertionError(f"Unknown hostile kind: {kind}")
    return json.dumps(base).encode("utf-8")


@_hyp(20)
@given(
    marker=_MARKER_TEXT,
    kind=st.sampled_from(
        (
            "wrong_version",
            "wrong_strategy",
            "container_type",
            "entry_type",
            "bad_base64",
            "huge_int",
            "bad_flag",
            "missing_field",
            "duplicate_key",
            "truncated",
            "nan_literal",
            "nested_array",
        )
    ),
)
def test_strategy_restore_rejects_hostile_structured_state_atomically(
    marker: str, kind: str
) -> None:
    """Hostile JSON-like snapshots raise the typed error without state change."""
    for name, strategy in _live_strategies():
        before = strategy.snapshot()
        assert before is not None
        state = _hostile_strategy_state(name, kind, marker)
        with pytest.raises(QueueStrategyRestoreError) as exc_info:
            strategy.restore(state)
        _assert_strategy_restore_error(exc_info.value, marker)
        assert strategy.snapshot() == before, (name, kind)


@_hyp(15)
@given(marker=_MARKER_TEXT)
def test_strategy_restore_rejects_duplicate_identities_atomically(
    marker: str,
) -> None:
    """Duplicate time-wheel sequence ids and round-robin sources are rejected."""
    item_b64 = base64.b64encode(b"dup-" + marker.encode()).decode("ascii")
    wheel_state = json.dumps(
        {
            "version": 2,
            "strategy": "time_wheel",
            "snapshot_wall_time": 0.0,
            "slots_flat": [
                {
                    "remaining": 1.0,
                    "deadline": 1.0,
                    "item_b64": item_b64,
                    "priority": 0.0,
                    "sequence": 0,
                },
                {
                    "remaining": 2.0,
                    "deadline": 2.0,
                    "item_b64": item_b64,
                    "priority": 0.0,
                    "sequence": 0,
                },
            ],
            "overflow": [],
            "marker": marker,
        }
    ).encode("utf-8")
    wheel = TimeWheelQueueStrategy(
        MagicMock(name="ConnectionManager"),
        clock=lambda: 100.0,
        wall_clock=lambda: 1_000.0,
    )
    wheel.push("q", b"live-wheel", delay=5.0)
    wheel_before = wheel.snapshot()
    with pytest.raises(QueueStrategyRestoreError) as wheel_exc:
        wheel.restore(wheel_state)
    _assert_strategy_restore_error(wheel_exc.value, marker)
    assert wheel.snapshot() == wheel_before

    shared_source = f"duplicate-source-{marker}"
    round_state = json.dumps(
        {
            "version": 1,
            "strategy": "round_robin",
            "sources": [
                {"source": shared_source, "items": [item_b64]},
                {"source": shared_source, "items": [item_b64]},
            ],
        }
    ).encode("utf-8")
    round_robin = RoundRobinQueueStrategy(MagicMock(name="ConnectionManager"))
    round_robin.push("q", b"live-rr", source="live")
    round_before = round_robin.snapshot()
    with pytest.raises(QueueStrategyRestoreError) as round_exc:
        round_robin.restore(round_state)
    _assert_strategy_restore_error(round_exc.value, marker)
    assert round_robin.snapshot() == round_before


_STRATEGY_ITEMS = st.lists(
    st.tuples(st.binary(min_size=1, max_size=5), st.integers(min_value=0, max_value=3)),
    min_size=1,
    max_size=3,
)


@_hyp(12)
@given(
    marker=_MARKER_TEXT,
    items=_STRATEGY_ITEMS,
    source_tags=st.lists(st.sampled_from(("s1", "s2", "s3")), min_size=3, max_size=3),
)
def test_strategy_valid_restore_replaces_live_state_atomically(
    marker: str, items: list[tuple[bytes, int]], source_tags: list[str]
) -> None:
    """Valid snapshots restore completely and replace prior live state."""

    def _manager() -> MagicMock:
        manager = MagicMock(name="ConnectionManager")
        backend = MagicMock(name="QueueBackend")
        backend.pop.return_value = None
        manager.get_queue_backend.return_value = backend
        return manager

    # Delay strategy: deterministic frozen clocks make snapshot bytes stable.
    delay_source = DelayQueueStrategy(
        _manager(), clock=lambda: 100.0, wall_clock=lambda: 1_000.0
    )
    for index, (item, priority) in enumerate(items):
        delay_source.push(
            "q",
            item + marker.encode(),
            delay=float(index + 1),
            priority=float(priority),
        )
    delay_state = delay_source.snapshot()
    assert delay_state is not None
    delay_target = DelayQueueStrategy(
        _manager(), clock=lambda: 100.0, wall_clock=lambda: 1_000.0
    )
    delay_target.push("q", b"old-delay", delay=50.0)
    delay_target.restore(delay_state)
    assert delay_target.snapshot() == delay_state

    # Time-wheel strategy restores the same number of held entries.
    wheel_source = TimeWheelQueueStrategy(
        _manager(), clock=lambda: 100.0, wall_clock=lambda: 1_000.0
    )
    for index, (item, priority) in enumerate(items):
        wheel_source.push(
            "q",
            item + marker.encode(),
            delay=float(index + 1),
            priority=float(priority),
        )
    wheel_state = wheel_source.snapshot()
    assert wheel_state is not None
    wheel_target = TimeWheelQueueStrategy(
        _manager(), clock=lambda: 100.0, wall_clock=lambda: 1_000.0
    )
    wheel_target.push("q", b"old-wheel", delay=50.0)
    wheel_target.restore(wheel_state)
    wheel_snapshot = wheel_target.snapshot()
    assert wheel_snapshot is not None
    wheel_data = json.loads(wheel_snapshot.decode("utf-8"))
    assert len(wheel_data["slots_flat"]) + len(wheel_data["overflow"]) == len(items)

    # Ring buffer replaces old items and drains restored items in FIFO order.
    ring_source = RingBufferQueueStrategy(_manager(), capacity=4)
    ring_items = [item + marker.encode() for item, _priority in items]
    for item in ring_items:
        ring_source.push("q", item)
    ring_state = ring_source.snapshot()
    assert ring_state is not None
    ring_target = RingBufferQueueStrategy(_manager(), capacity=4)
    ring_target.push("q", b"old-ring")
    ring_target.restore(ring_state)
    popped: list[bytes] = []
    while True:
        value = ring_target.pop("q")
        if value is None:
            break
        popped.append(value)
    assert popped == ring_items

    # Round-robin restores the exact source map and rotation snapshot.
    round_source = RoundRobinQueueStrategy(_manager())
    for index, (item, _priority) in enumerate(items):
        round_source.push(
            "q",
            item + marker.encode(),
            source=source_tags[index % len(source_tags)],
        )
    round_state = round_source.snapshot()
    assert round_state is not None
    round_target = RoundRobinQueueStrategy(_manager())
    round_target.push("q", b"old-rr", source="old")
    round_target.restore(round_state)
    assert round_target.snapshot() == round_state


# ---------------------------------------------------------------------------
# Monitor hook redaction and failure isolation
# ---------------------------------------------------------------------------


class _RecordingStats:
    def __init__(self, fail_with: BaseException | None = None) -> None:
        self.calls: list[tuple[str, object, object]] = []
        self.fail_with = fail_with

    def _maybe_raise(self) -> None:
        if self.fail_with is not None:
            raise self.fail_with

    def inc_value(self, key: str, **kwargs: object) -> None:
        self._maybe_raise()
        self.calls.append(("inc", key, kwargs))

    def set_value(self, key: str, value: object, **kwargs: object) -> None:
        self._maybe_raise()
        self.calls.append(("set", key, value))

    def get_value(self, key: str, default: object = None) -> object:
        del key
        return default


_MONITOR_FAILURE_SHAPE = st.sampled_from(
    ("none", "runtime", "value", "bytes", "mapping", "attrs")
)
_MONITOR_OPERATION_KIND = st.sampled_from(
    (
        "safe_push",
        "safe_pop",
        "safe_len",
        "safe_store",
        "safe_dotted",
        "safe_hyphen",
        "bearer",
        "basic",
        "password",
        "api_key",
        "url",
        "space",
        "digit",
        "long",
        "header",
        "empty",
    )
)
_SAFE_OPERATIONS = {
    "safe_push": "push",
    "safe_pop": "pop",
    "safe_len": "queue_len",
    "safe_store": "store",
    "safe_dotted": "breaker.open",
    "safe_hyphen": "retry-after",
}


def _monitor_failure(shape: str, marker: str) -> BaseException | None:
    if shape == "none":
        return None
    if shape == "runtime":
        return RuntimeError(marker)
    if shape == "value":
        return ValueError(_MarkerStr(marker))
    if shape == "bytes":
        return RuntimeError(marker.encode())
    if shape == "mapping":
        return RuntimeError({"password": marker, "nested": [marker]})
    error = RuntimeError("safe failure")
    error.detail = marker  # type: ignore[attr-defined]
    error.payload = {"api_key": marker}  # type: ignore[attr-defined]
    return error


_MONITOR_ERROR_SHAPE = st.sampled_from(
    ("object", "runtime", "bytes", "mapping", "str_subclass", "attrs")
)
_MONITOR_BREAKER_KIND = st.sampled_from(
    (
        "open",
        "half_open",
        "closed",
        "bearer",
        "password",
        "url",
        "space",
        "digit",
        "long",
    )
)


def _monitor_breaker_state(kind: str, marker: str) -> tuple[str, str]:
    if kind in {"open", "half_open", "closed"}:
        return kind, kind
    bad_states = {
        "bearer": f"Bearer {marker}",
        "password": f"password={marker}",
        "url": f"redis://user:{marker}@host",
        "space": f"bad {marker}",
        "digit": f"9{marker}",
        "long": marker + "x" * 70,
    }
    return bad_states[kind], "redacted"


def _monitor_error(shape: str, marker: str) -> object:
    if shape == "object":
        return _MarkerObject(marker)
    if shape == "runtime":
        return RuntimeError(marker)
    if shape == "bytes":
        return RuntimeError(marker.encode())
    if shape == "mapping":
        return RuntimeError({"password": marker, "nested": [marker]})
    if shape == "str_subclass":
        return RuntimeError(_MarkerStr(marker))
    error = RuntimeError("safe failure")
    error.detail = marker  # type: ignore[attr-defined]
    error.payload = {"api_key": marker}  # type: ignore[attr-defined]
    return error


def _monitor_operation(kind: str, marker: str) -> tuple[str, str]:
    if kind in _SAFE_OPERATIONS:
        operation = _SAFE_OPERATIONS[kind]
        return operation, operation
    bad_operations = {
        "bearer": f"Bearer {marker}",
        "basic": f"Basic {marker}",
        "password": f"password={marker}",
        "api_key": f"api_key={marker}",
        "url": f"redis://user:{marker}@host:6379/0",
        "space": f"bad {marker}",
        "digit": f"9{marker}",
        "long": marker + "x" * 70,
        "header": f"X-Api-Key: {marker}",
        "empty": "",
    }
    return bad_operations[kind], "redacted"


@_hyp(25)
@given(
    marker=_MARKER_TEXT,
    failure_shape=_MONITOR_FAILURE_SHAPE,
    operation_kind=_MONITOR_OPERATION_KIND,
    depth=st.integers(min_value=0, max_value=5_000),
    used=st.integers(min_value=0, max_value=1_000),
    capacity=st.one_of(st.none(), st.integers(min_value=0, max_value=1_000)),
    window=st.sampled_from((60.0, 30.0, 45.5)),
    rate=st.floats(min_value=0.0, max_value=1_000.0, allow_nan=False),
    breaker_kind=_MONITOR_BREAKER_KIND,
    logger_raises=st.booleans(),
    error_shape=_MONITOR_ERROR_SHAPE,
)
def test_monitor_hooks_isolate_failures_and_never_leak_marker(
    marker: str,
    failure_shape: str,
    operation_kind: str,
    depth: int,
    used: int,
    capacity: int | None,
    window: float,
    rate: float,
    breaker_kind: str,
    logger_raises: bool,
    error_shape: str,
) -> None:
    """Collector/logger failures are swallowed and marker text never hits stats."""
    failure = _monitor_failure(failure_shape, marker)
    stats = _RecordingStats(failure)
    monitor = ScrapyStatsMonitor(stats)
    operation, expected_tag = _monitor_operation(operation_kind, marker)
    breaker_state, expected_breaker = _monitor_breaker_state(breaker_kind, marker)
    error_object = _monitor_error(error_shape, marker)
    logger_side_effect = KeyboardInterrupt(marker) if logger_raises else None
    debug_patch = patch(
        "scrapy_extension.monitor.stats.logger.debug",
        side_effect=logger_side_effect,
    )
    with debug_patch as debug_mock:
        monitor.on_push(marker, float(depth))
        monitor.on_pop(marker)
        monitor.on_queue_depth(marker, depth)
        monitor.on_store(marker)
        monitor.on_dedup_hit(marker)
        monitor.on_dedup_miss(marker)
        monitor.on_disconnect(marker, marker)
        monitor.on_retry(marker, depth)
        monitor.on_breaker_state(marker, breaker_state)
        monitor.on_connect(marker)
        monitor.on_disconnect_result(marker, bool(depth % 2))
        monitor.on_filter_full()
        monitor.on_filter_saturation(used, capacity)
        monitor.on_buffer_depth(depth)
        monitor.on_delay_depth(depth)
        monitor.on_pop_rate(window, rate)
        monitor.on_last_pop_epoch(float(depth))
        monitor.on_error(operation, error_object)  # type: ignore[arg-type]
    if failure is not None:
        assert stats.calls == []
        assert debug_mock.called
        for call_args in debug_mock.call_args_list:
            assert marker not in repr(call_args)
    else:
        assert marker not in repr(stats.calls)
        assert ("inc", f"errors/{expected_tag}", {}) in stats.calls
        assert ("inc", "queue/push_count", {}) in stats.calls
        assert ("inc", "queue/pop_attempt_count", {}) in stats.calls
        assert ("inc", "queue/pop_count", {}) in stats.calls
        assert ("inc", f"breaker/{expected_breaker}", {}) in stats.calls
        for kind, key, value in stats.calls:
            assert kind in {"inc", "set"}
            assert isinstance(key, str)
            assert marker not in key
            assert marker not in repr(value)
        depth_calls = [
            value for kind, key, value in stats.calls if key == "queue/depth"
        ]
        assert depth_calls == [depth]
        backpressure = [
            value for kind, key, value in stats.calls if key == "queue/backpressure"
        ]
        assert len(backpressure) == 1
        expected_backpressure = depth if depth > monitor.backpressure_threshold else 0
        assert backpressure[0] == expected_backpressure


# ---------------------------------------------------------------------------
# Broker/backend SDK exception error boundaries
# ---------------------------------------------------------------------------

_SDK_EXCEPTION_SHAPES = (
    "plain",
    "str_subclass",
    "bytes",
    "mapping",
    "list",
    "attrs",
)
_HARNESS_SPEC = tuple[
    str,
    Callable[[BaseException], None],
    Callable[[], object],
    type[BaseException],
    str,
    str,
]


def _make_sdk_exception(
    error_cls: type[Exception], shape: str, marker: str
) -> BaseException:
    if shape == "plain":
        return error_cls(marker)
    if shape == "str_subclass":
        return error_cls(_MarkerStr(marker))
    if shape == "bytes":
        return error_cls(marker.encode())
    if shape == "mapping":
        return error_cls({"password": marker, "api_key": marker, "nested": [marker]})
    if shape == "list":
        return error_cls([marker])
    error = error_cls(marker)
    error.detail = marker  # type: ignore[attr-defined]
    error.payload = {"api_key": marker}  # type: ignore[attr-defined]
    error.queue_name = marker  # type: ignore[attr-defined]
    return error


def _backend_harnesses(marker: str) -> list[_HARNESS_SPEC]:
    """Build one reusable failing-operation harness per target backend."""
    harnesses: list[_HARNESS_SPEC] = []

    # Redis storage store boundary.
    redis_client = MagicMock(name="redis-client")
    redis_client.ping.return_value = True
    with patch("scrapy_extension.backends.redis.Redis", return_value=redis_client):
        redis_backend = RedisBackend(
            RedisSettings(
                host=f"remote{marker.lower()}.example",
                namespace=marker,
                allow_remote_plaintext=True,
            )
        )
        redis_backend.connect()

    def arm_redis(error: BaseException) -> None:
        redis_client.set.side_effect = error

    harnesses.append(
        (
            "redis",
            arm_redis,
            lambda: redis_backend.store(marker, marker.encode()),
            StorageError,
            "Redis storage write failed.",
            "store",
        )
    )

    # MongoDB queue push boundary.
    mongo_config = MongoDBSettings()
    mongo_config.uri = f"mongodb://remote{marker.lower()}.example:27017"
    mongo_backend = MongoDBBackend(mongo_config)
    mongo_queue = MagicMock(name="mongo-queue")
    mongo_backend._queue_collection = mongo_queue
    mongo_backend._set_collection = MagicMock(name="mongo-set")
    mongo_backend._storage_collection = MagicMock(name="mongo-storage")

    def arm_mongo(error: BaseException) -> None:
        mongo_queue.insert_one.side_effect = error

    harnesses.append(
        (
            "mongodb",
            arm_mongo,
            lambda: mongo_backend.push(marker, marker.encode()),
            QueueError,
            "MongoDB queue push failed.",
            "push",
        )
    )

    # ElasticSearch queue push boundary.
    es_client = MagicMock(name="es-client")
    es_client.options.return_value = es_client
    es_backend = ElasticSearchBackend(
        ElasticSearchSettings(
            hosts=[f"http://remote{marker.lower()}.example:9200"],
            allow_remote_plaintext=True,
        )
    )
    es_backend._client = es_client
    es_backend._connection_snapshot = es_backend._capture_connection_snapshot()

    def arm_es(error: BaseException) -> None:
        es_client.index.side_effect = error

    harnesses.append(
        (
            "elasticsearch",
            arm_es,
            lambda: es_backend.push(marker, marker.encode()),
            QueueOutcomeIndeterminateError,
            "ElasticSearch queue push failed.",
            "push",
        )
    )

    # Memcached storage store boundary.
    memcached_client = MagicMock(name="memcached-client")
    memcached_client.stats.return_value = {}
    memcached_client.set.return_value = True
    with patch.object(memcached_mod, "MemcachedClient", return_value=memcached_client):
        memcached_backend = MemcachedBackend(
            MemcachedSettings(
                host=f"remote{marker.lower()}.example",
                allow_remote_plaintext=True,
            )
        )
        memcached_backend.connect()

    def arm_memcached(error: BaseException) -> None:
        memcached_client.set.side_effect = error

    harnesses.append(
        (
            "memcached",
            arm_memcached,
            lambda: memcached_backend.store(marker, marker.encode()),
            StorageError,
            "Memcached storage store failed.",
            "store",
        )
    )

    # DynamoDB storage store boundary.
    resource = MagicMock(name="dynamodb-resource")
    table = MagicMock(name="dynamodb-table")
    table.load.return_value = None
    table.table_status = "ACTIVE"
    resource.Table.return_value = table
    table.meta.client = resource.meta.client
    table.put_item = resource.meta.client.put_item
    table.get_item = resource.meta.client.get_item
    table.delete_item = resource.meta.client.delete_item
    table.scan = resource.meta.client.scan
    table.describe_table = resource.meta.client.describe_table
    session = MagicMock(name="boto3-session")
    session.resource.return_value = resource
    with patch.object(boto3.session, "Session", return_value=session):
        dynamo_backend = DynamoDBBackend(DynamoDBSettings())
        dynamo_backend.connect()
    dynamo_backend.config.endpoint_url = f"http://{marker.lower()}.example:4566"

    def arm_dynamodb(error: BaseException) -> None:
        table.put_item.side_effect = error

    harnesses.append(
        (
            "dynamodb",
            arm_dynamodb,
            lambda: dynamo_backend.store(marker, marker.encode()),
            StorageError,
            "DynamoDB storage store failed.",
            "store",
        )
    )

    # Kafka queue push boundary.
    kafka_backend = KafkaBackend(
        KafkaSettings(
            bootstrap_servers=f"remote{marker.lower()}.example:9092",
            allow_remote_plaintext=True,
        )
    )
    kafka_producer = MagicMock(name="kafka-producer")
    kafka_backend._producer = kafka_producer
    kafka_backend._known_topics.add(f"scrapy-{marker}")

    def arm_kafka(error: BaseException) -> None:
        kafka_producer.send.side_effect = error

    harnesses.append(
        (
            "kafka",
            arm_kafka,
            lambda: kafka_backend.push(marker, marker.encode()),
            QueueError,
            "Failed to push Kafka message.",
            "push",
        )
    )

    # RabbitMQ queue push boundary.
    rabbit_backend = RabbitMQBackend(
        RabbitMQSettings(
            host=f"remote{marker.lower()}.example",
            username="user",
            password=f"pw-{marker}",
            ssl_enabled=True,
        )
    )
    rabbit_channel = MagicMock(name="rabbit-channel")
    rabbit_backend._activate_channel(MagicMock(), rabbit_channel)

    def arm_rabbitmq(error: BaseException) -> None:
        rabbit_channel.basic_publish.side_effect = error

    harnesses.append(
        (
            "rabbitmq",
            arm_rabbitmq,
            lambda: rabbit_backend.push(marker, marker.encode()),
            QueueError,
            "Failed to push RabbitMQ message.",
            "push",
        )
    )

    # Pulsar queue push boundary.
    pulsar_producer = MagicMock(name="pulsar-producer")
    pulsar_client = MagicMock(name="pulsar-client")
    pulsar_client.create_producer.return_value = pulsar_producer
    with patch.object(pulsar, "Client", return_value=pulsar_client):
        pulsar_backend = PulsarBackend(
            PulsarSettings(
                service_url=f"pulsar://remote{marker.lower()}.example:6650",
                allow_remote_plaintext=True,
            )
        )
        pulsar_backend.connect()

    def arm_pulsar(error: BaseException) -> None:
        pulsar_producer.send.side_effect = error

    harnesses.append(
        (
            "pulsar",
            arm_pulsar,
            lambda: pulsar_backend.push(marker, marker.encode()),
            QueueError,
            "Failed to push Pulsar message.",
            "push",
        )
    )

    # RocketMQ queue push boundary.
    rocket_backend = RocketMQBackend(
        RocketMQSettings(
            namesrv_address=f"remote{marker.lower()}.example:8081",
            allow_remote_plaintext=True,
        )
    )
    rocket_producer = MagicMock(name="rocketmq-producer")
    rocket_backend._producer = rocket_producer
    rocketmq_module = ModuleType("rocketmq")
    rocketmq_module.Message = MagicMock(name="rocketmq-Message")

    def arm_rocketmq(error: BaseException) -> None:
        rocket_producer.send.side_effect = error

    def invoke_rocketmq() -> object:
        with (
            patch.object(rocket_backend, "is_connected", return_value=True),
            patch.dict(sys.modules, {"rocketmq": rocketmq_module}),
        ):
            return rocket_backend.push(marker, marker.encode())

    harnesses.append(
        (
            "rocketmq",
            arm_rocketmq,
            invoke_rocketmq,
            QueueError,
            "Failed to push RocketMQ message.",
            "push",
        )
    )

    # SQS queue push boundary.
    sqs_client = MagicMock(name="sqs-client")
    sqs_client.get_queue_url.return_value = {"QueueUrl": "https://sqs/test"}

    def sqs_list_tags(*, QueueUrl: str) -> dict[str, dict[str, str]]:
        del QueueUrl
        physical_name = sqs_client.get_queue_url.call_args.kwargs["QueueName"]
        digest = physical_name.removeprefix(sqs_mod._V2_QUEUE_NAME_PREFIX)
        return {
            "Tags": {
                sqs_mod._V2_QUEUE_OWNER_TAG_KEY: (
                    f"{sqs_mod._V2_QUEUE_OWNER_PREFIX}{digest}"
                )
            }
        }

    sqs_client.list_queue_tags.side_effect = sqs_list_tags
    sqs_session = MagicMock(name="sqs-session")
    sqs_session.client.return_value = sqs_client
    with patch.object(boto3.session, "Session", return_value=sqs_session):
        sqs_backend = SqsBackend(SqsSettings(queue_name_prefix=f"{marker.lower()}-"))
        sqs_backend.connect()

    def arm_sqs(error: BaseException) -> None:
        sqs_client.send_message.side_effect = error

    harnesses.append(
        (
            "sqs",
            arm_sqs,
            lambda: sqs_backend.push(marker, marker.encode()),
            QueueError,
            "Failed to push SQS message.",
            "push",
        )
    )
    return harnesses


@_hyp(6)
@given(marker=_MARKER_TEXT)
def test_backend_sdk_exception_shapes_collapse_to_static_redacted_errors(
    marker: str,
) -> None:
    """All ten backend boundaries strip SDK exception text and metadata."""
    sdk_classes: dict[str, type[Exception]] = {
        "redis": RedisError,
        "mongodb": PyMongoError,
        "elasticsearch": TransportError,
        "memcached": RuntimeError,
        "dynamodb": RuntimeError,
        "kafka": KafkaError,
        "rabbitmq": RuntimeError,
        "pulsar": RuntimeError,
        "rocketmq": RuntimeError,
        "sqs": RuntimeError,
    }
    for (
        backend_name,
        arm,
        invoke,
        expected_type,
        expected_message,
        expected_operation,
    ) in _backend_harnesses(marker):
        error_cls = sdk_classes[backend_name]
        for shape in _SDK_EXCEPTION_SHAPES:
            failure = _make_sdk_exception(error_cls, shape, marker)
            arm(failure)
            with pytest.raises(expected_type) as exc_info:
                invoke()
            error = exc_info.value
            assert type(error) is expected_type, (backend_name, shape)
            assert str(error) == expected_message, (backend_name, shape)
            assert error.__cause__ is None
            assert error.__context__ is None
            _assert_redacted_error(error, marker)
            if isinstance(error, QueueError):
                assert error.operation == expected_operation
                assert error.queue_name is None
            else:
                assert isinstance(error, StorageError)
                assert error.operation == expected_operation
                assert error.key is None


# ---------------------------------------------------------------------------
# Codec and redaction depth/cycle/large-payload boundaries
# ---------------------------------------------------------------------------


class _HostileProtocol:
    """Protocol object whose every special method records and explodes."""

    def __init__(self, marker: str) -> None:
        self.marker = marker
        self.calls: list[str] = []

    def _explode(self, name: str) -> Any:
        self.calls.append(name)
        raise RuntimeError(f"{self.marker}:{name}")

    @property
    def __class__(self) -> type[object]:  # type: ignore[override]
        return self._explode("__class__")

    def __repr__(self) -> str:
        return self._explode("__repr__")

    def __str__(self) -> str:
        return self._explode("__str__")

    def __eq__(self, other: object) -> bool:
        return self._explode("__eq__")

    def __hash__(self) -> int:
        return self._explode("__hash__")

    def __iter__(self) -> Any:
        return self._explode("__iter__")

    def __len__(self) -> int:
        return self._explode("__len__")

    def __getitem__(self, key: object) -> Any:
        return self._explode("__getitem__")

    def __bool__(self) -> bool:
        return self._explode("__bool__")


@_hyp(20)
@given(
    marker=_MARKER_TEXT,
    kind=st.sampled_from(
        ("self_list", "self_dict", "mutual_list", "tuple_list", "dict_list")
    ),
)
def test_json_codec_rejects_cycles_with_typed_value_error(
    marker: str, kind: str
) -> None:
    """Cyclic containers raise ValueError instead of recursing to the limit."""
    if kind == "self_list":
        payload: Any = [marker]
        payload.append(payload)
    elif kind == "self_dict":
        payload = {"key": marker}
        payload["self"] = payload
    elif kind == "mutual_list":
        payload = [marker]
        other = ["other"]
        payload.append(other)
        other.append(payload)
    elif kind == "tuple_list":
        inner = [marker]
        payload = (inner,)
        inner.append(payload)
    else:
        mapping = {"key": marker}
        payload = [mapping]
        mapping["list"] = payload
    serializer = JSONSerializer()
    with pytest.raises(ValueError) as exc_info:
        serializer.serialize(payload)
    assert "Circular reference detected" in str(exc_info.value)
    assert marker not in str(exc_info.value)
    assert marker not in repr(exc_info.value)
    assert marker not in repr(exc_info.value.args)


@_hyp(20)
@given(
    marker=_MARKER_TEXT,
    depth=st.integers(min_value=0, max_value=6),
    shared_kind=st.sampled_from(("list", "dict")),
    wrap_dict=st.booleans(),
)
def test_json_codec_preserves_shared_dag_references(
    marker: str, depth: int, shared_kind: str, wrap_dict: bool
) -> None:
    """Shared non-cyclic references are encoded independently and round-trip."""
    shared: Any = [marker, b"shared"] if shared_kind == "list" else {"k": marker}
    payload: Any = {"first": shared, "second": shared}
    for index in range(depth):
        if wrap_dict or index % 2 == 0:
            payload = {"nested": payload}
        else:
            payload = [payload]
    serializer = JSONSerializer()
    wire = serializer.serialize(payload)
    restored = serializer.deserialize(wire)
    assert restored == payload
    assert serializer.serialize(restored) == wire
    assert marker in wire.decode("utf-8")


@_hyp(20)
@given(
    depth=st.integers(min_value=0, max_value=40),
    leaf=st.one_of(
        st.text(max_size=24),
        st.binary(max_size=12),
        st.integers(min_value=-10_000, max_value=10_000),
    ),
    wrap_dict=st.booleans(),
)
def test_json_codec_round_trips_moderate_deep_nesting(
    depth: int, leaf: object, wrap_dict: bool
) -> None:
    """Moderately deep payloads round-trip with bounded wire output."""
    payload: object = leaf
    for index in range(depth):
        if wrap_dict or index % 2 == 0:
            payload = {"k": payload}
        else:
            payload = [payload]
    serializer = JSONSerializer()
    wire = serializer.serialize(payload)
    assert len(wire) > 0
    restored = serializer.deserialize(wire)
    assert restored == payload
    assert serializer.serialize(restored) == wire


@_hyp(6)
@given(
    blob=st.binary(min_size=1024, max_size=16 * 1024),
    repeated=st.text(max_size=64),
    width=st.integers(min_value=0, max_value=500),
)
def test_json_codec_handles_large_payloads_with_bounded_expansion(
    blob: bytes, repeated: str, width: int
) -> None:
    """Large payloads round-trip with linear, bounded wire expansion."""
    payload: dict[str, object] = {
        "blob": blob,
        "text": repeated * 64,
        "items": list(range(width)),
    }
    serializer = JSONSerializer()
    wire = serializer.serialize(payload)
    restored = serializer.deserialize(wire)
    assert restored == payload
    assert len(wire) <= 4 * len(blob) + 3 * len(repeated) * 64 + 12 * width + 512


@_hyp(15)
@given(marker=_MARKER_TEXT)
def test_codec_and_redaction_helpers_fail_closed_for_hostile_objects(
    marker: str,
) -> None:
    """Hostile protocol objects raise typed errors or redact without dispatch."""
    hostile = _HostileProtocol(marker)
    with pytest.raises(TypeError, match="not JSON serializable") as exc_info:
        JSONSerializer().serialize(hostile)
    assert hostile.calls == []
    assert marker not in str(exc_info.value)
    assert marker not in repr(exc_info.value)
    assert marker not in repr(exc_info.value.args)

    hostile_message = _HostileProtocol(marker)
    assert _redact_message(hostile_message) == "Invalid configuration."
    assert hostile_message.calls == []

    hostile_value = _HostileProtocol(marker)
    assert _redact_setting_value(hostile_value, None) == "***REDACTED***"
    assert hostile_value.calls == []

    hostile_repr = _HostileProtocol(marker)
    assert _diagnostic_repr(hostile_repr) == "<redacted>"
    assert hostile_repr.calls == []


@_hyp(15)
@given(marker=_MARKER_TEXT)
def test_codec_uses_base_container_protocol_for_hostile_subclasses(
    marker: str,
) -> None:
    """Dict/list subclasses cannot execute overridden iteration hooks."""
    calls: list[str] = []

    class _HostileDict(dict[str, object]):
        def items(self) -> Any:
            calls.append("items")
            raise RuntimeError(marker)

        def keys(self) -> Any:
            calls.append("keys")
            raise RuntimeError(marker)

        def __iter__(self) -> Any:
            calls.append("iter")
            raise RuntimeError(marker)

        def __getitem__(self, key: object) -> object:
            calls.append("getitem")
            raise RuntimeError(marker)

    class _HostileList(list[object]):
        def __iter__(self) -> Any:
            calls.append("list_iter")
            raise RuntimeError(marker)

        def __len__(self) -> int:
            calls.append("list_len")
            raise RuntimeError(marker)

    payload = {
        "mapping": _HostileDict({"password": marker}),
        "list": _HostileList([marker]),
    }
    serializer = JSONSerializer()
    wire = serializer.serialize(payload)
    restored = serializer.deserialize(wire)
    assert restored == {"mapping": {"password": marker}, "list": [marker]}
    assert calls == []


@_hyp(20)
@given(
    marker=_MARKER_TEXT,
    depth=st.integers(min_value=0, max_value=22),
    cycle=st.booleans(),
    sensitive=st.booleans(),
)
def test_redaction_helpers_are_bounded_on_cyclic_and_deep_graphs(
    marker: str, depth: int, cycle: bool, sensitive: bool
) -> None:
    """Cyclic/deep setting values never crash or leak markers after redaction."""
    value: object = marker
    for index in range(depth):
        if sensitive and index % 3 == 0:
            value = {"password": value}
        elif index % 2 == 0:
            value = [value]
        else:
            value = {"nested": value}
    if cycle:
        if isinstance(value, dict):
            value["self"] = value
        elif isinstance(value, list):
            value.append(value)
        else:
            value = [value]
            value.append(value)
    original_repr = repr(value)
    redacted = _redact_setting_value(value, None)
    if (sensitive and depth >= 1) or depth > 16:
        assert marker not in repr(redacted)
    assert repr(value) == original_repr
    message = _redact_message(f"failed {marker}", value, force_setting_value=True)
    assert isinstance(message, str)
    assert marker not in message
    if depth > 16:
        assert message == "Invalid configuration."
    else:
        assert message == "failed ***REDACTED***"
    error = ConfigurationError(
        f"failed {marker}", setting_name="password", setting_value=value
    )
    _assert_redacted_error(error, marker)
    assert marker not in repr(error.setting_value)
    assert repr(value) == original_repr


@_hyp(8)
@given(
    marker=_MARKER_TEXT,
    pad_len=st.integers(min_value=1_000, max_value=20_000),
    shape=st.sampled_from(("password", "bearer", "url")),
    width=st.integers(min_value=0, max_value=500),
)
def test_redaction_large_payloads_terminate_with_bounded_output(
    marker: str, pad_len: int, shape: str, width: int
) -> None:
    """Large credential-shaped strings are masked with bounded output size."""
    padding = "x" * pad_len
    if shape == "password":
        raw = f"password={marker}{padding} suffix"
    elif shape == "bearer":
        raw = f"Bearer {marker}{padding} suffix"
    else:
        raw = f"redis://user:{marker}{padding}@host:6379/0 suffix"
    redacted = _redact_message(raw)
    assert marker not in redacted
    assert "suffix" in redacted
    assert len(redacted) < 200
    assert _redact_message(redacted) == redacted
    safe_items = [f"safe-{index}" for index in range(width)]
    assert _redact_setting_value(safe_items, None) == safe_items


def test_diagnostic_repr_masks_large_transport_header_without_scan_blowup() -> None:
    """Large header-shaped diagnostics collapse to the fixed mask."""
    raw = "Authorization: Bearer " + "a" * 25_000 + "B"
    assert _diagnostic_repr(raw) == "<redacted>"
    assert _redact_message(raw) == "<redacted-header>:"
