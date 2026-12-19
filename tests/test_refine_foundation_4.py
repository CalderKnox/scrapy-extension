"""Round-4 regression tests for foundation redaction and validation boundaries."""

from __future__ import annotations

import traceback

import pytest
from pydantic import ValidationError, field_validator

from scrapy_extension.core.types import validate_key_name
from scrapy_extension.exceptions import (
    ConfigurationError,
    SerializationError,
    configuration_error_boundary,
)
from scrapy_extension.settings import MemcachedSettings, Settings
from scrapy_extension.settings._redacted import RedactedBaseSettings
from scrapy_extension.settings.memcached import validate_memcached_timeout
from tests._package_frames import is_package_frame

_REDACTED = "***REDACTED***"


def _package_frame_locals(error: BaseException) -> list[tuple[str, dict[str, object]]]:
    """Return locals for every frame owned by the package."""
    frames: list[tuple[str, dict[str, object]]] = []
    trace = error.__traceback__
    while trace is not None:
        frame = trace.tb_frame
        if is_package_frame(frame.f_code.co_filename):
            frames.append((frame.f_code.co_name, dict(frame.f_locals)))
        trace = trace.tb_next
    return frames


# ---------------------------------------------------------------------------
# Sensitive mapping keys supplied as bytes
# ---------------------------------------------------------------------------


def test_configuration_redaction_recognizes_sensitive_bytes_mapping_keys() -> None:
    marker = "bytes-mapping-key-secret-marker"

    error = ConfigurationError(
        f"invalid settings: {marker}",
        setting_value={b"password": marker},
    )

    assert error.setting_value == {_REDACTED: _REDACTED}
    assert marker not in str(error)
    assert marker not in repr(error.args)
    assert marker not in repr(error.__dict__)

    serialization = SerializationError(
        f"failed to serialize: {marker}",
        data={b"token": marker},
    )

    assert serialization.data == {_REDACTED: _REDACTED}
    assert marker not in str(serialization)
    assert marker not in repr(serialization.__dict__)


# ---------------------------------------------------------------------------
# Shared key-name validator: exact type and hostile subclass contracts
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("value", [None, 123, b"abc", ["abc"], object()])
def test_validate_key_name_rejects_non_strings_with_value_error(value: object) -> None:
    with pytest.raises(ValueError, match="Invalid name"):
        validate_key_name(value, "name")  # type: ignore[arg-type]


def test_validate_key_name_does_not_dispatch_hostile_str_subclass_protocols() -> None:
    class _HostileKey(str):
        def __new__(cls, value: str) -> _HostileKey:
            return str.__new__(cls, value)

        def __bool__(self) -> bool:
            raise AssertionError("str.__bool__ must not be called")

        def __len__(self) -> int:
            raise AssertionError("str.__len__ must not be called")

    with pytest.raises(ValueError, match="Invalid name"):
        validate_key_name(_HostileKey("queue"))


def test_validate_key_name_does_not_let_str_subclass_bypass_max_length() -> None:
    class _ShortLengthKey(str):
        def __new__(cls, value: str) -> _ShortLengthKey:
            return str.__new__(cls, value)

        def __len__(self) -> int:
            return 1

    with pytest.raises(ValueError, match="Invalid key"):
        validate_key_name(_ShortLengthKey("a" * 300), "key", max_length=250)

    validate_key_name("a" * 250, "key", max_length=250)


# ---------------------------------------------------------------------------
# Huge programmatic integers crossing float conversion boundaries
# ---------------------------------------------------------------------------


def test_memcached_timeout_overflow_is_a_typed_configuration_error() -> None:
    huge = 10**400

    with pytest.raises(ConfigurationError) as direct_error:
        validate_memcached_timeout(huge, "connect_timeout")

    assert direct_error.value.setting_name == "connect_timeout"
    assert direct_error.value.args[0] == (
        "Memcached timeout must be finite, greater than 0, and at most 86400 seconds."
    )

    with pytest.raises(ConfigurationError) as settings_error:
        MemcachedSettings(connect_timeout=huge)  # type: ignore[arg-type]

    assert settings_error.value.setting_name == "connect_timeout"
    assert settings_error.value.setting_value is None
    assert settings_error.value.args[0] == (
        "Memcached timeout must be finite, greater than 0, and at most 86400 seconds."
    )


def test_base_settings_huge_float_overflow_is_a_redacted_validation_error() -> None:
    huge = 10**400
    raw_digits = str(huge)

    with pytest.raises(ValidationError) as exc_info:
        Settings(retry_delay=huge)  # type: ignore[arg-type]

    error = exc_info.value
    assert all(detail["input"] is None for detail in error.errors())
    assert raw_digits not in error.json()
    assert raw_digits not in "".join(traceback.format_exception(error))
    for _name, frame_locals in _package_frame_locals(error):
        assert raw_digits not in repr(frame_locals)


# ---------------------------------------------------------------------------
# Wrapper frames release arguments on pass-through/control exceptions
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "failure",
    [RuntimeError("operation failed"), KeyboardInterrupt("operator interrupt")],
    ids=["unexpected-exception", "control-exception"],
)
def test_configuration_error_boundary_releases_arguments_on_propagation(
    failure: BaseException,
) -> None:
    marker = "boundary-argument-secret-marker"

    @configuration_error_boundary(
        "configuration failed",
        frozenset({"value"}),
        catch_unexpected=False,
    )
    def operation(*_args: object, **_kwargs: object) -> None:
        raise failure

    with pytest.raises(type(failure)):
        operation(marker, secret=marker)

    for _name, frame_locals in _package_frame_locals(failure):
        assert marker not in repr(frame_locals)


class _SettingsInterrupt(BaseException):
    pass


class _InterruptingSettings(RedactedBaseSettings):
    value: str = "configured"

    @field_validator("value", mode="before")
    @classmethod
    def _raise_interrupt(cls, value: object) -> object:
        del value
        raise _SettingsInterrupt("interrupt")


def test_redacted_settings_releases_inputs_on_control_exception() -> None:
    marker = "settings-control-exception-marker"

    with pytest.raises(_SettingsInterrupt):
        _InterruptingSettings(value=marker)

    with pytest.raises(_SettingsInterrupt):
        _InterruptingSettings.model_validate({"value": marker})

    # Re-run to inspect the live traceback frames of each path.
    for call in (
        lambda: _InterruptingSettings(value=marker),
        lambda: _InterruptingSettings.model_validate({"value": marker}),
    ):
        try:
            call()
        except _SettingsInterrupt as error:
            frames = _package_frame_locals(error)
            assert frames
            for _name, frame_locals in frames:
                assert marker not in repr(frame_locals)
