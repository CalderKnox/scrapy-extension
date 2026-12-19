"""Round-9 coverage closure tests for exception redaction, sanitizers, and config."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, cast

import pytest

import scrapy_extension.exceptions._redaction as redaction_module
import scrapy_extension.exceptions.base as exceptions_base
import scrapy_extension.utils._config as config_module
from scrapy_extension.exceptions import (
    BackendError,
    ConfigurationError,
    StorageBackpressureError,
    sanitize_backend_error,
    sanitize_configuration_error,
)
from scrapy_extension.exceptions._redaction import (
    _matches_exception_types,
    _type_mro,
    _type_namespace,
)
from scrapy_extension.exceptions.base import (
    _mapping_has_sensitive_key,
    _redact_message,
)
from scrapy_extension.utils._config import parse_bool_setting

pytestmark = pytest.mark.unit

_REDACTED = "***REDACTED***"


class _ExplodingStateDescriptor:
    def __set__(self, instance: object, value: object) -> None:
        del instance, value
        raise RuntimeError("exception state descriptor failure")


class _UnexpectedSliceByteArray(bytearray):
    def __getitem__(self, key: object) -> object:
        del key
        return memoryview(b"unexpected")


class _UnexpectedSliceValue(_UnexpectedSliceByteArray):
    pass


class _ByteArraySubclass(bytearray):
    pass


class _SlottedError(Exception):
    __slots__ = ("token",)

    def __init__(self, token: str) -> None:
        self.token = token


def test_config_boundary_skips_failing_public_state_descriptor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        config_module,
        "_PUBLIC_EXCEPTION_STATE_DESCRIPTORS",
        (
            (_ExplodingStateDescriptor(), None),
            *config_module._PUBLIC_EXCEPTION_STATE_DESCRIPTORS,
        ),
    )

    with pytest.raises(ConfigurationError, match="must be one of") as exc_info:
        parse_bool_setting("maybe", "SCRAPY_FLAG")

    assert exc_info.value.setting_name == "SCRAPY_FLAG"
    assert exc_info.value.__cause__ is None
    assert exc_info.value.__context__ is None


@pytest.mark.parametrize(
    ("text", "open_index", "end", "expected"),
    [
        ("{", 0, 1, False),
        ("{}", 0, 2, False),
        ('{"abc"', 0, 5, False),
        ('{"abc" x}', 0, 9, False),
        ("{password=x}", 0, 12, True),
        ("{host=x}", 0, 8, False),
        ("{host}", 0, 6, False),
        ("{host", 0, 5, False),
        ('{host="abcdef"', 0, 10, False),
        ("{host=[abc", 0, 8, False),
        ("{host=[a], x}", 0, 13, False),
    ],
    ids=[
        "empty-loop",
        "immediate-close",
        "truncated-quoted-key",
        "malformed-quoted-key",
        "sensitive-unquoted-key",
        "safe-unquoted-assignment",
        "safe-unquoted-close",
        "safe-unquoted-truncated",
        "quoted-value-past-limit",
        "nested-container-past-limit",
        "nested-container-in-limit",
    ],
)
def test_mapping_has_sensitive_key_handles_malformed_and_nested_shapes(
    text: str,
    open_index: int,
    end: int,
    expected: bool,
) -> None:
    assert _mapping_has_sensitive_key(text, open_index, end) is expected


def test_quoted_wrapper_preserves_safe_sibling_and_masks_unsafe_wrapper() -> None:
    preserved = _redact_message("token={'host': 'safe', password: 'secretvalue'}")
    assert preserved == "token={'host': 'safe', password=***REDACTED***}"

    masked = _redact_message("token={'host': [a], note: x}")
    assert masked == f"token={_REDACTED}"


def test_many_value_replacement_aborts_to_ordered_single_passes() -> None:
    message = "a" * 30_000
    values = ["a" * length for length in range(1, 11)]

    redacted = _redact_message(message, values, force_setting_value=True)

    assert redacted == _REDACTED * 3_000


def test_many_value_replacement_allows_single_char_after_masked_word_interval() -> None:
    redacted = _redact_message("abcdx", ["abcd", "x"], force_setting_value=True)

    assert redacted == _REDACTED * 2


def test_redact_message_collects_bytearray_scalars_and_subclasses() -> None:
    assert (
        _redact_message("failed secret", bytearray(b"secret"), force_setting_value=True)
        == f"failed {_REDACTED}"
    )
    assert (
        _redact_message("failed", bytearray(b"\xff"), force_setting_value=True)
        == "Invalid configuration."
    )
    assert (
        _redact_message(
            "failed secret", _ByteArraySubclass(b"secret"), force_setting_value=True
        )
        == f"failed {_REDACTED}"
    )
    assert (
        _redact_message("failed", _ByteArraySubclass(b"\xff"), force_setting_value=True)
        == "Invalid configuration."
    )
    assert (
        _redact_message("failed", _ByteArraySubclass(), force_setting_value=True)
        == "failed"
    )


def test_redact_message_fails_closed_for_unexpected_bytearray_slice(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        exceptions_base,
        "bytearray",
        _UnexpectedSliceByteArray,
        raising=False,
    )

    assert (
        _redact_message(
            "failed secret",
            _UnexpectedSliceValue(b"secret"),
            force_setting_value=True,
        )
        == "Invalid configuration."
    )


def test_credential_shaped_key_redacts_malformed_ipv6_text() -> None:
    assert exceptions_base._is_credential_shaped_key("//[::1") is True
    assert exceptions_base._is_credential_shaped_key("host") is False


def test_low_level_redaction_descriptors_fail_closed_for_non_types() -> None:
    hostile = cast(Any, object())

    assert _type_mro(hostile) is None
    assert _type_namespace(hostile) is None
    assert redaction_module._instance_state(hostile) is None


def test_type_namespace_rejects_unexpected_namespace_type(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(redaction_module, "_TYPE_NAMESPACE_TYPE", dict)

    assert _type_namespace(int) is None


def test_exception_type_matching_skips_non_type_metadata() -> None:
    hostile = cast(Any, object())

    assert _matches_exception_types(hostile, (ValueError,), subclasses=True) is False
    assert (
        _matches_exception_types(ValueError, (hostile, ValueError), subclasses=True)
        is True
    )
    assert (
        _matches_exception_types(ValueError, (hostile, ValueError), subclasses=False)
        is True
    )


def test_sanitize_backpressure_operation_falls_back_to_static_allowlist() -> None:
    error = StorageBackpressureError(operation="drop")

    dropped = sanitize_backend_error(
        error,
        message="static failure",
        safe_storage_operations=("store",),
    )
    assert type(dropped) is StorageBackpressureError
    assert dropped.operation is None

    fallback = sanitize_backend_error(
        error,
        message="static failure",
        safe_storage_operations=("store",),
        fallback_storage_operation="store",
    )
    assert type(fallback) is StorageBackpressureError
    assert fallback.operation == "store"


def test_sanitize_unknown_subclass_requires_backend_error_membership() -> None:
    class _UnrelatedError(Exception):
        pass

    rebuilt = sanitize_backend_error(_UnrelatedError("secret"), message="static")

    assert type(rebuilt) is BackendError
    assert rebuilt.args == ("static",)


def test_sanitize_rejects_unavailable_and_incomplete_metadata(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _PluginError(BackendError):
        pass

    error = BaseException.__new__(_PluginError)
    BaseException.__init__(error, "secret")

    monkeypatch.setattr(redaction_module, "_type_mro", lambda candidate: None)
    unavailable = sanitize_backend_error(error, message="static")
    assert type(unavailable) is BackendError
    assert unavailable.args == ("static",)

    monkeypatch.setattr(redaction_module, "_type_mro", lambda candidate: ())
    incomplete = sanitize_backend_error(error, message="static")
    assert type(incomplete) is BackendError
    assert incomplete.args == ("static",)


def test_clear_instance_attributes_skips_when_metadata_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    error = _SlottedError("secret")
    monkeypatch.setattr(redaction_module, "_type_mro", lambda candidate: None)

    redaction_module._clear_instance_attributes(error)

    assert error.token == "secret"


def test_clear_instance_attributes_continues_past_missing_namespace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    error = _SlottedError("secret")
    real_namespace = redaction_module._type_namespace

    def namespace_for(base: object) -> Mapping[str, object] | None:
        if base is _SlottedError:
            return None
        return real_namespace(base)

    monkeypatch.setattr(redaction_module, "_type_namespace", namespace_for)

    redaction_module._clear_instance_attributes(error)

    assert error.token == "secret"


def test_sanitize_configuration_error_handles_missing_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    error = ConfigurationError("failed", setting_name="host")
    monkeypatch.setattr(redaction_module, "_instance_state", lambda _error: None)

    rebuilt = sanitize_configuration_error(
        error, {"host"}, message="static configuration failure"
    )

    assert type(rebuilt) is ConfigurationError
    assert rebuilt.setting_name == "configuration"
    assert rebuilt.args == ("static configuration failure",)
