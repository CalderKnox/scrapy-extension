"""Round-5 regression tests for foundation redaction and exact-type boundaries."""

from __future__ import annotations

import pytest

from scrapy_extension.core.types import BackendType
from scrapy_extension.exceptions import (
    BackendConnectionError,
    ConfigurationError,
    QueueError,
    SerializationError,
)
from scrapy_extension.exceptions.base import _looks_sensitive_text, _redact_message
from scrapy_extension.settings import (
    MemcachedMode,
    RedisSettings,
    Settings,
)
from scrapy_extension.settings.memcached import (
    validate_memcached_connection,
    validate_memcached_flush_policy,
)
from scrapy_extension.settings.mongodb import validate_mongodb_write_concern
from scrapy_extension.settings.pulsar import validate_pulsar_connection
from scrapy_extension.utils.identity import (
    project_name_from_settings,
    resolve_identity_template,
)

_REDACTED = "***REDACTED***"


# ---------------------------------------------------------------------------
# Container-valued sensitive assignments
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("message", "leaked"),
    [
        ("driver rejected password=[redacted-value]", "redacted-value"),
        ("driver rejected password=['hunter two']", "hunter"),
        ("token=('opaque token')", "opaque"),
        ("secret={'hunter two'}", "hunter"),
        ("password={'value': 'hunter2'}", "hunter2"),
        ("credentials=[{'k': ('deep value')}]", "deep"),
        ("failed header=[('Authorization', 'Bearer opaque')]", "opaque"),
    ],
)
def test_container_assignment_values_are_masked_and_idempotent(
    message: str, leaked: str
) -> None:
    redacted = _redact_message(message)

    assert leaked not in redacted
    assert _REDACTED in redacted
    assert _redact_message(redacted) == redacted


def test_quoted_header_mapping_wrapper_still_preserves_safe_siblings() -> None:
    message = "headers={'X-Api-Key': 'opaque key', 'X-Other': 'safe'}"

    redacted = _redact_message(message)

    assert "opaque key" not in redacted
    assert "'X-Other': 'safe'" in redacted


def test_container_redaction_leaves_non_sensitive_and_none_values_intact() -> None:
    container = "queue=['alpha', 'beta']"
    assert _redact_message(container) == container
    assert _redact_message("password=none") == "password=none"


def test_configuration_error_message_redacts_container_assignment() -> None:
    error = ConfigurationError("driver error: password=[hunter two]")

    assert "hunter" not in str(error)
    assert _REDACTED in str(error)


# ---------------------------------------------------------------------------
# Embedded transport forms
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "text",
    [
        "failed to reach redis://user:hunter2@host",
        "upstream Bearer abc123",
        "connect user:hunter2@host failed",
        "upstream Authorization: Bearer opaque",
    ],
)
def test_looks_sensitive_text_detects_embedded_transport_forms(text: str) -> None:
    assert _looks_sensitive_text(text) is True


@pytest.mark.parametrize(
    "text",
    [
        "retry after 30s; ratio 3:4, time 12:30",
        "queue.internal:5672",
        "user:hu nter2@host",
        "mail admin@example.com about the 3:4 retry ratio",
    ],
)
def test_looks_sensitive_text_preserves_ordinary_text(text: str) -> None:
    assert _looks_sensitive_text(text) is False


def test_exception_metadata_rejects_embedded_transport_forms() -> None:
    error = QueueError(
        "failed",
        queue_name="see redis://user:hunter2@host for details",
    )

    assert "hunter2" not in str(error)
    assert error.queue_name == _REDACTED


# ---------------------------------------------------------------------------
# Hostile class-property objects at redaction and validation boundaries
# ---------------------------------------------------------------------------


class _HostileClassProperty:
    accesses = 0

    @property
    def __class__(self) -> type[object]:
        type(self).accesses += 1
        raise AssertionError("__class__ must not be inspected")

    def __repr__(self) -> str:
        raise AssertionError("repr must not be invoked")


def test_exception_redaction_fails_closed_without_inspecting___class__() -> None:
    hostile = _HostileClassProperty()

    config_error = ConfigurationError("failed", setting_value=hostile)
    assert str(config_error) == "Invalid configuration."
    assert config_error.setting_value == _REDACTED

    connection_error = BackendConnectionError("failed", backend_type=hostile)
    assert str(connection_error) == "Invalid configuration."
    assert connection_error.backend_type == "backend"

    serialization_error = SerializationError("failed", data=hostile)
    assert str(serialization_error) == "Invalid configuration."
    assert serialization_error.data == _REDACTED

    queue_error = QueueError("failed", queue_name=hostile)
    assert str(queue_error) == "Invalid configuration."
    assert queue_error.queue_name == _REDACTED

    nested = ConfigurationError("failed", setting_value={"password": hostile})
    assert str(nested) == "Invalid configuration."
    assert nested.setting_value == {"password": _REDACTED}

    assert _HostileClassProperty.accesses == 0


class _BoolSpoof:
    accesses = 0

    @property
    def __class__(self) -> type[object]:
        type(self).accesses += 1
        return bool


def test_settings_helpers_require_exact_boolean_types() -> None:
    spoof = _BoolSpoof()

    with pytest.raises(ConfigurationError, match="allow_remote_plaintext"):
        validate_memcached_connection(
            MemcachedMode.STANDALONE,
            "127.0.0.1",
            11211,
            spoof,
        )

    with pytest.raises(ConfigurationError, match="allow_flush_all"):
        validate_memcached_flush_policy(spoof)

    with pytest.raises(ConfigurationError, match="MongoDB configuration is invalid"):
        validate_mongodb_write_concern(spoof, None)

    with pytest.raises(ConfigurationError, match="MongoDB configuration is invalid"):
        validate_mongodb_write_concern(1, spoof)

    with pytest.raises(ConfigurationError, match="allow_insecure_connection"):
        validate_pulsar_connection(
            "pulsar://localhost:6650",
            None,
            None,
            spoof,
            True,
        )

    with pytest.raises(ConfigurationError, match="tls_validate_hostname"):
        validate_pulsar_connection(
            "pulsar://localhost:6650",
            None,
            None,
            False,
            spoof,
        )

    assert _BoolSpoof.accesses == 0


class _BackendTypeSpoof:
    accesses = 0

    @property
    def __class__(self) -> type[object]:
        type(self).accesses += 1
        return BackendType


def test_settings_backend_type_requires_exact_enum_without_class_dispatch() -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        Settings(backend_type=_BackendTypeSpoof())  # type: ignore[arg-type]

    assert exc_info.value.setting_name == "SCRAPY_BACKEND_TYPE"
    assert _BackendTypeSpoof.accesses == 0


class _HostileBackendValue:
    protocol_calls = 0

    def __repr__(self) -> str:
        type(self).protocol_calls += 1
        raise AssertionError("repr must not be invoked")

    def __hash__(self) -> int:
        type(self).protocol_calls += 1
        raise AssertionError("hash must not be invoked")

    def __eq__(self, other: object) -> bool:
        type(self).protocol_calls += 1
        raise AssertionError("eq must not be invoked")


class _HostileBackendStr(str):
    protocol_calls = 0

    def __new__(cls, value: str) -> _HostileBackendStr:
        return str.__new__(cls, value)

    def __hash__(self) -> int:
        type(self).protocol_calls += 1
        raise AssertionError("hash must not be invoked")

    def __eq__(self, other: object) -> bool:
        type(self).protocol_calls += 1
        raise AssertionError("eq must not be invoked")


def test_backend_type_lookup_rejects_hostile_values_without_dunder_dispatch() -> None:
    for value in (_HostileBackendValue(), _HostileBackendStr("redis")):
        with pytest.raises(ValueError, match="<redacted> is not a valid BackendType"):
            BackendType(value)  # type: ignore[arg-type]

    assert _HostileBackendValue.protocol_calls == 0
    assert _HostileBackendStr.protocol_calls == 0

    with pytest.raises(ValueError, match="'mysql' is not a valid BackendType"):
        BackendType("mysql")
    assert BackendType("redis") is BackendType.REDIS


class _HostileGhostKey(str):
    protocol_calls = 0

    def __new__(cls, value: str) -> _HostileGhostKey:
        return str.__new__(cls, value)

    def casefold(self) -> str:  # type: ignore[override]
        type(self).protocol_calls += 1
        raise AssertionError("casefold must not be invoked")


def test_redis_ghost_masters_check_does_not_dispatch_str_subclass_methods() -> None:
    with pytest.raises(ConfigurationError, match="masters"):
        RedisSettings._reject_ghost_masters_field({_HostileGhostKey("Masters"): None})

    assert _HostileGhostKey.protocol_calls == 0


# ---------------------------------------------------------------------------
# Identity helpers: exact-type gates
# ---------------------------------------------------------------------------


class _HostileIdentityStr(str):
    protocol_calls = 0

    def __new__(cls, value: str) -> _HostileIdentityStr:
        return str.__new__(cls, value)

    def __contains__(self, item: object) -> bool:
        type(self).protocol_calls += 1
        raise AssertionError("__contains__ must not be invoked")

    def strip(self, *args: object) -> str:  # type: ignore[override]
        type(self).protocol_calls += 1
        raise AssertionError("strip must not be invoked")


def test_project_name_from_settings_rejects_subclass_without_strip_dispatch() -> None:
    assert project_name_from_settings({"BOT_NAME": _HostileIdentityStr(" acme ")}) == (
        "default"
    )
    assert project_name_from_settings({"BOT_NAME": " acme "}) == "acme"
    assert _HostileIdentityStr.protocol_calls == 0


def test_identity_template_and_fields_require_exact_strings() -> None:
    with pytest.raises(ValueError, match="template must be a string"):
        resolve_identity_template(
            _HostileIdentityStr("{project}"),
            project_name="acme",
        )

    with pytest.raises(ValueError, match="project' must be a string"):
        resolve_identity_template(
            "{project}:{spider}",
            project_name=_HostileIdentityStr("a:b"),
        )

    with pytest.raises(ValueError, match="spider' must be a string"):
        resolve_identity_template(
            "{project}:{spider}",
            spider_name=_HostileIdentityStr("worker"),
        )

    assert _HostileIdentityStr.protocol_calls == 0
    assert (
        resolve_identity_template(
            "{project}:{spider}",
            project_name="acme",
            spider_name="worker",
        )
        == "acme:worker"
    )
