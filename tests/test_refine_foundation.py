"""Regression tests for foundation-layer validation and redaction refinements."""

from __future__ import annotations

import time
import traceback
from threading import Condition
from typing import Any

import pytest
from pydantic import ValidationError
from pydantic_settings import PydanticBaseSettingsSource

from scrapy_extension.core.types import BackendType
from scrapy_extension.exceptions import (
    BackendConnectionError,
    ConfigurationError,
    SerializationError,
)
from scrapy_extension.exceptions.base import (
    EXCEPTION_NAME_FRAGMENTS,
    _looks_sensitive_text,
    _redact_message,
    _safe_diagnostic_label,
    _secret_text,
)
from scrapy_extension.settings import (
    ElasticSearchMode,
    ElasticSearchSettings,
    KafkaMode,
    KafkaSettings,
    MongoDBSettings,
    RedisSettings,
)
from scrapy_extension.settings._aws import is_remote_http_endpoint
from scrapy_extension.settings._redacted import (
    _redacted_validation_error,
    _safe_location,
)
from scrapy_extension.utils._drain import bounded_drain_wait

_REDACTED = "***REDACTED***"
_OPAQUE = "opaque-42x-value"


# ---------------------------------------------------------------------------
# Bounded drain waits
# ---------------------------------------------------------------------------


class _SignallingCondition(Condition):
    """Raise a control signal on the first wait, then let the deadline expire."""

    def __init__(self, signal: BaseException) -> None:
        super().__init__()
        self.signal = signal
        self.calls = 0

    def wait(self, timeout: float | None = None) -> bool:
        del timeout
        self.calls += 1
        if self.calls == 1:
            raise self.signal
        time.sleep(0.03)
        return True


def test_drain_deadline_preserves_pending_control_signal() -> None:
    signal = KeyboardInterrupt("operator interrupt during drain")
    condition = _SignallingCondition(signal)

    with condition:
        with pytest.raises(KeyboardInterrupt) as exc_info:
            bounded_drain_wait(
                condition,
                lambda: True,
                timeout_s=0.01,
                operation="drain-signal",
            )

    assert exc_info.value is signal
    assert signal.__cause__ is None
    assert signal.__context__ is None
    assert condition.calls >= 1
    assert any("deadline" in note.lower() for note in getattr(signal, "__notes__", ()))


class _BrokenCondition(Condition):
    def wait(self, timeout: float | None = None) -> bool:
        del timeout
        raise RuntimeError("condition misuse")


def test_drain_does_not_mask_ordinary_wait_failures_as_timeouts() -> None:
    condition = _BrokenCondition()
    started = time.monotonic()

    with condition:
        with pytest.raises(RuntimeError, match="condition misuse"):
            bounded_drain_wait(
                condition,
                lambda: True,
                timeout_s=5.0,
                operation="drain-broken",
            )

    assert time.monotonic() - started < 1.0


# ---------------------------------------------------------------------------
# Exception redaction
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("fragment", sorted(EXCEPTION_NAME_FRAGMENTS))
def test_assignment_redaction_covers_registry_fragments_and_quoted_shapes(
    fragment: str,
) -> None:
    plain = _redact_message(f"{fragment}={_OPAQUE}")
    quoted = _redact_message(f"{{'{fragment}': '{_OPAQUE}'}}")
    assert _OPAQUE not in plain
    assert _OPAQUE not in quoted
    assert _REDACTED in plain
    assert _REDACTED in quoted


@pytest.mark.parametrize(
    "message",
    [
        "aws_secret_access_key=opaque-42x-value",
        "secret_key=opaque-42x-value",
        "access_key=opaque-42x-value",
        "cookie=opaque-42x-value",
        "'sasl_plain_password': 'opaque-42x-value'",
        '"password": "opaque-42x-value"',
        "{'password': 'opaque-42x-value'}",
    ],
)
def test_assignment_redaction_masks_credential_repr_shapes(message: str) -> None:
    redacted = _redact_message(message)
    assert _OPAQUE not in redacted
    assert _REDACTED in redacted


def test_assignment_redaction_keeps_explicit_none_diagnostic() -> None:
    message = "Legacy ack(token=None) refused; ack each delivery token instead."
    assert _redact_message(message) == message


def test_looks_sensitive_text_detects_aws_access_key_and_jwt_shapes() -> None:
    access_key = "AKIAIOSFODNN7EXAMPLE"
    session_key = "ASIAIOSFODNN7EXAMPLE"
    jwt = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.signature"

    assert _looks_sensitive_text(access_key)
    assert _looks_sensitive_text(session_key)
    assert _looks_sensitive_text(jwt)
    assert not _looks_sensitive_text("AKIA")
    assert not _looks_sensitive_text("ASIA-123")
    assert not _looks_sensitive_text("eyJhbGciOiJIUzI1NiJ9")
    assert not _looks_sensitive_text("user@example.com")

    assert _safe_diagnostic_label(access_key) is None

    error = BackendConnectionError(f"auth failed for {access_key} and {jwt}")
    assert access_key not in str(error)
    assert jwt not in str(error)
    assert _REDACTED in str(error)

    config_error = ConfigurationError(
        "invalid region",
        setting_name="region",
        setting_value=access_key,
    )
    assert config_error.setting_value == _REDACTED
    assert access_key not in str(config_error)

    with pytest.raises(ValueError) as exc_info:
        BackendType(access_key)
    assert access_key not in str(exc_info.value)


def test_secret_text_fails_closed_when_hostile_wrapper_raises_on_getattr() -> None:
    marker = "hostile-secret-getattr-marker"

    class _HostileSecret:
        def __getattr__(self, name: str) -> object:
            raise BaseException(f"{marker}:{name}")

    _HostileSecret.__name__ = "SecretStr"

    hostile = _HostileSecret()
    assert _secret_text(hostile) is None

    config_error = ConfigurationError(
        f"invalid {marker}",
        setting_name="password",
        setting_value=hostile,
    )
    assert str(config_error) == "Invalid configuration."
    assert config_error.setting_value == _REDACTED
    assert marker not in repr(config_error.__dict__)

    serialization_error = SerializationError(
        f"failed {marker}",
        data=hostile,
    )
    assert str(serialization_error) == "Invalid configuration."
    assert serialization_error.data == _REDACTED
    assert marker not in repr(serialization_error.__dict__)


def test_message_redaction_uses_sensitive_mapping_keys_for_opaque_leaves() -> None:
    error = SerializationError(
        f"failed to serialize {_OPAQUE}",
        data={"password": _OPAQUE, "nested": [{"token": _OPAQUE}]},
    )

    assert _OPAQUE not in str(error)
    assert error.data == {
        "password": _REDACTED,
        "nested": [{"token": _REDACTED}],
    }


# ---------------------------------------------------------------------------
# Settings redaction boundary
# ---------------------------------------------------------------------------


class _HostileValidationError(ValidationError):
    inspected = False

    def errors(self, *args: Any, **kwargs: Any) -> Any:
        type(self).inspected = True
        raise RuntimeError("hostile errors() call")

    def __getattribute__(self, name: str) -> Any:
        if name in {"errors", "json"}:
            type(self).inspected = True
            raise RuntimeError("hostile validation attribute access")
        return super().__getattribute__(name)


def _make_hostile_validation_error(marker: str) -> _HostileValidationError:
    return _HostileValidationError.from_exception_data(
        "Settings",
        [
            {
                "type": "value_error",
                "loc": ("value",),
                "input": marker,
                "ctx": {"error": ValueError(marker)},
            }
        ],
    )


class _HostileErrorSource(PydanticBaseSettingsSource):
    def __init__(self, settings_cls: type[Any], marker: str) -> None:
        super().__init__(settings_cls)
        self._marker = marker

    def get_field_value(self, field: Any, field_name: str) -> tuple[Any, str, bool]:
        del field
        return None, field_name, False

    def __call__(self) -> dict[str, Any]:
        raise _make_hostile_validation_error(self._marker)


_HOSTILE_MARKER = "hostile-validation-source-marker"


class _HostileValidationSettings(RedisSettings):
    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[Any],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        del init_settings, env_settings, dotenv_settings, file_secret_settings
        return (_HostileErrorSource(settings_cls, _HOSTILE_MARKER),)


def test_settings_boundary_does_not_introspect_validation_error_subclasses() -> None:
    _HostileValidationError.inspected = False

    with pytest.raises(ConfigurationError) as exc_info:
        _HostileValidationSettings()

    error = exc_info.value
    assert str(error) == "Settings contain an invalid configuration value."
    assert error.setting_name == "settings"
    assert error.__cause__ is None
    assert error.__context__ is None
    assert not _HostileValidationError.inspected
    assert _HOSTILE_MARKER not in str(error)
    assert _HOSTILE_MARKER not in repr(error.__dict__)
    assert _HOSTILE_MARKER not in "".join(traceback.format_exception(error))


def test_redacted_validation_error_rejects_hostile_subclass_directly() -> None:
    _HostileValidationError.inspected = False
    marker = "direct-hostile-validation-marker"
    hostile = _make_hostile_validation_error(marker)

    rebuilt = _redacted_validation_error(hostile, frozenset({"value"}))

    assert not _HostileValidationError.inspected
    assert [detail["loc"] for detail in rebuilt.errors()] == [("configuration",)]
    assert marker not in rebuilt.json()


def test_safe_location_rejects_hostile_path_component_subclasses() -> None:
    class _HostileLocationStr(str):
        def __new__(cls, value: str) -> _HostileLocationStr:
            return str.__new__(cls, value)

        def __hash__(self) -> int:
            raise AssertionError("location membership must not hash a subclass")

        def __eq__(self, other: object) -> bool:
            raise AssertionError("location membership must not compare a subclass")

    class _HostileLocationInt(int):
        def __repr__(self) -> str:
            raise AssertionError("location rendering must not touch a subclass")

        def __index__(self) -> int:
            raise AssertionError("location conversion must not touch a subclass")

    assert _safe_location((_HostileLocationStr("host"),), frozenset({"host"})) == (
        "configuration",
    )
    assert _safe_location(
        ("host", _HostileLocationInt(1), _HostileLocationStr("nested")),
        frozenset({"host"}),
    ) == ("host", "value", "value")
    assert _safe_location(("host", True), frozenset({"host"})) == ("host", "value")
    assert _safe_location(("host", 1, "nested"), frozenset({"host"})) == (
        "host",
        1,
        "value",
    )


# ---------------------------------------------------------------------------
# Settings validation and transport security
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("field", ["ssl_cafile", "ssl_certfile", "ssl_keyfile"])
@pytest.mark.parametrize("value", ["", "   ", "\t"])
def test_kafka_rejects_blank_tls_paths(field: str, value: str) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        KafkaSettings(**{field: value})

    error = exc_info.value
    assert error.setting_name == field
    assert str(error) == f"Kafka TLS setting '{field}' cannot be blank."


def test_kafka_rejects_blank_tls_path_from_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("SCRAPY_KAFKA_SSL_CAFILE", "")

    with pytest.raises(ConfigurationError) as exc_info:
        KafkaSettings()

    assert exc_info.value.setting_name == "ssl_cafile"
    assert str(exc_info.value) == "Kafka TLS setting 'ssl_cafile' cannot be blank."


@pytest.mark.parametrize("endpoint", ["LOCALHOST:9092", "LocalHost:9092"])
def test_kafka_confluent_rejects_localhost_default_case_insensitively(
    endpoint: str,
) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        KafkaSettings(
            mode=KafkaMode.CONFLUENT,
            confluent_api_key="key",
            confluent_api_secret="secret",
            bootstrap_servers=endpoint,
        )

    assert exc_info.value.setting_name == "bootstrap_servers"


@pytest.mark.parametrize("cloud_id", ["", "   ", "\t"])
def test_elasticsearch_cloud_requires_non_blank_cloud_id(cloud_id: str) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        ElasticSearchSettings(
            mode=ElasticSearchMode.CLOUD,
            cloud_id=cloud_id,
            api_key="key",
        )

    error = exc_info.value
    assert error.setting_name == "cloud_id"
    assert str(error) == "ElasticSearch CLOUD mode requires 'cloud_id' to be set."


@pytest.mark.parametrize("field", ["tls_ca_file", "tls_cert_file", "tls_key_file"])
@pytest.mark.parametrize("value", ["", "   "])
def test_mongodb_rejects_blank_tls_certificate_paths_at_settings_time(
    field: str, value: str
) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        MongoDBSettings(tls_enabled=True, **{field: value})

    assert exc_info.value.setting_name == field


@pytest.mark.parametrize(
    "endpoint",
    [
        "http://[",
        "http://[::1",
        "http://[not-an-ip]",
        "http://[::1]:4566",
        "http://localhost:4566",
    ],
)
def test_remote_http_endpoint_classifier_fails_closed_for_malformed_urls(
    endpoint: str,
) -> None:
    assert is_remote_http_endpoint(endpoint) is False


def test_remote_http_endpoint_classifier_still_flags_remote_http() -> None:
    assert is_remote_http_endpoint("http://aws.example:4566") is True
    assert is_remote_http_endpoint("https://aws.example:4566") is False


# ---------------------------------------------------------------------------
# Public surface typing/export cleanup
# ---------------------------------------------------------------------------


def test_settings_package_all_matches_lazy_export_table() -> None:
    import scrapy_extension.settings as settings_package

    assert settings_package.__all__ == sorted(
        ["Settings", *settings_package._LAZY_EXPORTS]
    )
