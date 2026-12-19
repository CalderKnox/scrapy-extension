"""Round-8 hardening tests for the settings redaction boundary and lazy exports."""

from __future__ import annotations

import traceback
from importlib import import_module
from types import SimpleNamespace
from typing import Annotated, Any

import pytest
from pydantic import SecretStr, ValidationError

from scrapy_extension.exceptions import ConfigurationError
from scrapy_extension.settings import (
    KafkaSettings,
    MemcachedSettings,
    RedisSettings,
    Settings,
)
from scrapy_extension.settings import _redacted as redacted_module
from scrapy_extension.settings._redacted import (
    _redacted_validation_error,
    _scalar_annotation_kind,
    _secret_annotation_kind,
    _settings_message_is_safe,
    _trusted_settings_fields,
)
from tests._package_frames import is_package_frame

pytestmark = pytest.mark.unit


def _assert_marker_not_in_package_frames(error: BaseException, marker: str) -> None:
    for frame, _ in traceback.walk_tb(error.__traceback__):
        if is_package_frame(frame.f_code.co_filename):
            assert marker not in repr(frame.f_locals)


def _assert_no_marker(error: BaseException, marker: str) -> None:
    surfaces = [
        str(error),
        repr(error),
        repr(getattr(error, "__dict__", {})),
        "".join(traceback.format_exception(error)),
    ]
    errors = getattr(error, "errors", None)
    if callable(errors):
        surfaces.append(repr(errors()))
    json_method = getattr(error, "json", None)
    if callable(json_method):
        surfaces.append(json_method())
    assert all(marker not in surface for surface in surfaces)
    _assert_marker_not_in_package_frames(error, marker)


@pytest.mark.parametrize(
    ("factory", "field_name"),
    [
        (lambda: Settings(retry_attempts="1"), "retry_attempts"),
        (lambda: Settings.model_validate({"retry_attempts": "1"}), "retry_attempts"),
        (lambda: Settings.model_validate({"retry_delay": "1.0"}), "retry_delay"),
        (
            lambda: Settings.model_validate_strings({"retry_attempts": "1"}),
            "retry_attempts",
        ),
        (
            lambda: Settings.model_validate_json('{"retry_attempts": "1"}'),
            "retry_attempts",
        ),
        (lambda: Settings.model_validate({"retry_attempts": True}), "retry_attempts"),
        (
            lambda: Settings(backpressure_pause_at="1"),
            "backpressure_pause_at",
        ),
    ],
)
def test_base_scalar_grammar_error_locates_the_offending_field(
    factory: Any, field_name: str
) -> None:
    with pytest.raises(ValidationError) as exc_info:
        factory()

    error = exc_info.value
    details = error.errors()
    assert details
    assert all(detail["type"] == "value_error" for detail in details)
    assert all(detail["loc"][0] == field_name for detail in details)
    assert all(detail["input"] is None for detail in details)
    assert {detail["msg"] for detail in details} == {
        "Value error, Invalid configuration value."
    }
    assert error.__cause__ is None
    assert error.__context__ is None


def test_base_scalar_grammar_field_location_never_leaks_input() -> None:
    marker = "r8-scalar-field-location-marker"
    supplied = {"retry_attempts": f"8-{marker}"}
    original = supplied.copy()

    with pytest.raises(ValidationError) as exc_info:
        Settings.model_validate(supplied)

    error = exc_info.value
    assert supplied == original
    assert [detail["loc"] for detail in error.errors()] == [("retry_attempts",)]
    assert all(detail["input"] is None for detail in error.errors())
    assert error.__cause__ is None
    assert error.__context__ is None
    _assert_no_marker(error, marker)


@pytest.mark.parametrize(
    ("settings_cls", "payload", "field_name"),
    [
        (KafkaSettings, {"retries": "8"}, "retries"),
        (RedisSettings, {"port": "6380"}, "port"),
    ],
)
def test_non_base_bundled_scalar_contract_stays_configuration_error(
    settings_cls: type[Any], payload: dict[str, str], field_name: str
) -> None:
    marker = "r8-non-base-scalar-marker"
    supplied = {field_name: f"{next(iter(payload.values()))}-{marker}"}
    with pytest.raises(ConfigurationError) as exc_info:
        settings_cls.model_validate(supplied)

    error = exc_info.value
    assert type(error) is ConfigurationError
    assert error.setting_name == field_name
    assert error.setting_value is None
    assert str(error) == "Settings contain an invalid configuration value."
    assert error.__cause__ is None
    assert error.__context__ is None
    _assert_no_marker(error, marker)


def test_invalid_environment_base_scalar_stays_typed_configuration_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    marker = "r8-env-base-scalar-marker"
    monkeypatch.setenv("SCRAPY_RETRY_ATTEMPTS", f"8-{marker}")

    with pytest.raises(ConfigurationError) as exc_info:
        Settings()

    error = exc_info.value
    assert type(error) is ConfigurationError
    assert error.setting_name == "retry_attempts"
    assert error.setting_value is None
    assert error.__cause__ is None
    assert error.__context__ is None
    _assert_no_marker(error, marker)

    monkeypatch.setenv("SCRAPY_MEMCACHED_CONNECT_TIMEOUT", f"5-{marker}")
    with pytest.raises(ConfigurationError) as timeout_error:
        MemcachedSettings()

    assert timeout_error.value.setting_name == "connect_timeout"
    assert timeout_error.value.setting_value is None
    assert timeout_error.value.__cause__ is None
    assert timeout_error.value.__context__ is None
    _assert_no_marker(timeout_error.value, marker)


@pytest.mark.parametrize(
    ("settings_cls", "field_name", "raw_value", "expected_error"),
    [
        (Settings, "retry_attempts", "8", ValidationError),
        (Settings, "retry_delay", "1.5", ValidationError),
        (Settings, "dedup_strict", "true", ConfigurationError),
        (KafkaSettings, "retries", "8", ConfigurationError),
        (KafkaSettings, "ssl_check_hostname", "true", ConfigurationError),
        (RedisSettings, "port", "6380", ConfigurationError),
    ],
)
def test_from_attributes_enforces_programmatic_scalar_grammar(
    settings_cls: type[Any],
    field_name: str,
    raw_value: str,
    expected_error: type[BaseException],
) -> None:
    marker = "r8-from-attributes-marker"
    payload = SimpleNamespace(**{field_name: f"{raw_value}-{marker}"})

    with pytest.raises(expected_error) as exc_info:
        settings_cls.model_validate(payload, from_attributes=True)

    error = exc_info.value
    if isinstance(error, ValidationError):
        assert [detail["loc"] for detail in error.errors()] == [(field_name,)]
        assert all(detail["input"] is None for detail in error.errors())
    else:
        assert type(error) is ConfigurationError
        assert error.setting_name == field_name
        assert error.setting_value is None
        assert str(error) == "Settings contain an invalid configuration value."
    assert error.__cause__ is None
    assert error.__context__ is None
    _assert_no_marker(error, marker)


def test_from_attributes_accepts_exact_programmatic_scalars() -> None:
    settings = Settings.model_validate(
        SimpleNamespace(retry_attempts=8, retry_delay=1.5, dedup_strict=True),
        from_attributes=True,
    )

    assert settings.retry_attempts == 8
    assert settings.retry_delay == 1.5
    assert settings.dedup_strict is True


def test_from_attributes_mapping_input_still_uses_mapping_grammar() -> None:
    with pytest.raises(ValidationError) as exc_info:
        Settings.model_validate({"retry_attempts": "1"}, from_attributes=True)

    assert [detail["loc"] for detail in exc_info.value.errors()] == [
        ("retry_attempts",)
    ]


def test_from_attributes_attribute_failure_never_leaks_marker() -> None:
    marker = "r8-from-attributes-property-marker"

    class _ExplodingSource:
        @property
        def retry_attempts(self) -> object:
            raise RuntimeError(marker)

    with pytest.raises(ConfigurationError) as exc_info:
        Settings.model_validate(_ExplodingSource(), from_attributes=True)

    error = exc_info.value
    assert type(error) is ConfigurationError
    assert str(error) == "Settings contain an invalid configuration value."
    assert error.setting_name == "settings"
    assert error.__cause__ is None
    assert error.__context__ is None
    _assert_no_marker(error, marker)


class _EqualitySpoof:
    comparisons = 0

    def __eq__(self, other: object) -> bool:
        del other
        type(self).comparisons += 1
        return True

    def __hash__(self) -> int:
        return 0


def test_annotation_kind_checks_use_identity_not_equality() -> None:
    _EqualitySpoof.comparisons = 0
    spoof = _EqualitySpoof()

    assert _scalar_annotation_kind(spoof) is None
    assert _secret_annotation_kind(spoof) is None
    assert _EqualitySpoof.comparisons == 0

    assert _scalar_annotation_kind(Annotated[int | None, "meta"]) == (int, True)
    assert _secret_annotation_kind(Annotated[SecretStr | None, "meta"]) == (
        SecretStr,
        True,
    )


@pytest.mark.parametrize(
    ("message", "expected"),
    [
        ("Redis setting 'sentinels' contains an invalid address at index 0.", True),
        (
            "Redis setting 'cluster_startup_nodes' contains an invalid address at index 12.",
            True,
        ),
        ("Redis setting 'replicas' contains an invalid address at index 01.", False),
        ("Redis setting 'sentinels' contains an invalid address at index +1.", False),
        (
            "Redis setting 'sentinels' contains an invalid address at index \u0661\u0662.",
            False,
        ),
    ],
)
def test_indexed_redis_message_pattern_accepts_only_canonical_ascii(
    message: str, expected: bool
) -> None:
    assert _settings_message_is_safe(message) is expected


def test_trusted_settings_fields_requires_exact_dict_metadata(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _FieldsSubclass(dict[str, object]):
        pass

    monkeypatch.setattr(
        RedisSettings, "model_fields", _FieldsSubclass({"port": object()})
    )

    assert _trusted_settings_fields(RedisSettings) is None


def test_redacted_validation_error_fails_closed_when_detail_extraction_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _ExplodingValidationError:
        @classmethod
        def from_exception_data(
            cls, title: str, lines: list[dict[str, object]]
        ) -> tuple[str, str, list[dict[str, object]]]:
            return title, "rebuilt", lines

        def errors(self) -> list[dict[str, object]]:
            raise RuntimeError("hostile errors() during redaction")

    sentinel = _ExplodingValidationError()
    monkeypatch.setattr(redacted_module, "ValidationError", _ExplodingValidationError)

    result = _redacted_validation_error(sentinel, frozenset({"port"}))  # type: ignore[arg-type]

    title, marker, lines = result  # type: ignore[misc]
    assert title == "Settings"
    assert marker == "rebuilt"
    assert [detail["loc"] for detail in lines] == [("configuration",)]
    assert all(detail["input"] is None for detail in lines)


def test_settings_lazy_exports_resolve_without_eager_imports() -> None:
    import scrapy_extension.settings as settings_package

    assert settings_package.__all__ == sorted(set(settings_package.__all__))
    assert set(settings_package.__all__) == {
        "Settings",
        *settings_package._LAZY_EXPORTS,
    }
    for name, module_path in settings_package._LAZY_EXPORTS.items():
        assert getattr(settings_package, name) is getattr(
            import_module(module_path), name
        )
    assert settings_package.redis is import_module("scrapy_extension.settings.redis")
    with pytest.raises(AttributeError, match="has no attribute"):
        getattr(settings_package, "does_not_exist")
