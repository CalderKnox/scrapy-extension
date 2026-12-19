"""Round-9 regression tests for redaction, boundary, and sanitizer hardening."""

from __future__ import annotations

import re
import traceback
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

import scrapy_extension.backends._redaction as backend_redaction
import scrapy_extension.exceptions.base as exceptions_base
from scrapy_extension.exceptions import (
    BackendConnectionError,
    BackendError,
    BackendOperationTimeout,
    ConfigurationError,
    QueueError,
    SerializationError,
    SetOutcomeIndeterminateError,
    StorageBackpressureError,
    StorageError,
    control_exception_traceback_boundary,
    import_error_traceback_boundary,
    not_implemented_error_boundary,
    queue_operation_error_boundary,
    sanitize_backend_error,
    sanitize_configuration_error,
    serialization_error_boundary,
    set_operation_error_boundary,
    storage_operation_error_boundary,
)
from scrapy_extension.exceptions._redaction import (
    _matches_exception_types,
    _type_mro,
    _type_namespace,
)
from scrapy_extension.exceptions.base import (
    _looks_sensitive_text,
    _redact_message,
    _redact_setting_value,
)

_REDACTED = "***REDACTED***"
_PACKAGE_SOURCE_MARKER = "/src/scrapy_extension/"


def _package_frame_locals(error: BaseException) -> list[tuple[str, dict[str, object]]]:
    frames: list[tuple[str, dict[str, object]]] = []
    trace = error.__traceback__
    while trace is not None:
        frame = trace.tb_frame
        if _PACKAGE_SOURCE_MARKER in frame.f_code.co_filename:
            frames.append((frame.f_code.co_name, dict(frame.f_locals)))
        trace = trace.tb_next
    return frames


def _reference_replace(message: str, values: set[str]) -> str:
    """Deterministic sequential reference for non-mask-sensitive values."""
    for value in sorted(values, key=lambda item: (-len(item), item)):
        if not value or value.isspace():
            continue
        if len(value) == 1 and (value.isalnum() or value == "_"):
            message = re.sub(
                rf"(?<![A-Za-z0-9_]){re.escape(value)}(?![A-Za-z0-9_])",
                _REDACTED,
                message,
            )
        else:
            message = message.replace(value, _REDACTED)
    return message


def test_repeated_leaf_classification_and_replacement_are_single_pass(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    leaf = "password=paSS-123456"
    occurrences = 60
    message = "failed: " + " ".join([leaf] * occurrences)

    classify_calls: list[int] = []
    original_looks_sensitive = exceptions_base._looks_sensitive_text

    def counting_looks_sensitive(value: object) -> bool:
        classify_calls.append(1)
        return original_looks_sensitive(value)

    monkeypatch.setattr(
        exceptions_base,
        "_looks_sensitive_text",
        counting_looks_sensitive,
    )
    replacement_calls: list[int] = []
    original_replace = exceptions_base._replace_sensitive_values

    def counting_replace(value: str, values: set[str]) -> str:
        replacement_calls.append(1)
        return original_replace(value, values)

    monkeypatch.setattr(
        exceptions_base,
        "_replace_sensitive_values",
        counting_replace,
    )

    rendered = _redact_message(message, {"items": [leaf] * occurrences})

    assert "paSS-123456" not in rendered
    assert rendered.count(_REDACTED) == occurrences
    assert len(classify_calls) == 1
    assert len(replacement_calls) == 1


def test_distinct_values_use_trie_replacement_and_keep_longest_precedence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    leaves = [f"password=secret-{index}-end" for index in range(40)]
    message = " | ".join(leaves)
    many_calls: list[int] = []
    single_calls: list[int] = []
    original_many = exceptions_base._replace_many_values
    original_single = exceptions_base._replace_single_value

    def counting_many(text: str, patterns: Any) -> str:
        many_calls.append(1)
        return original_many(text, patterns)

    def counting_single(text: str, value: str, boundary: bool) -> str:
        single_calls.append(1)
        return original_single(text, value, boundary)

    monkeypatch.setattr(exceptions_base, "_replace_many_values", counting_many)
    monkeypatch.setattr(exceptions_base, "_replace_single_value", counting_single)

    rendered = _redact_message(message, leaves)

    for index in range(40):
        assert f"secret-{index}-end" not in rendered
    assert many_calls == [1]
    assert single_calls == []

    overlap = _redact_message(
        "failed alpha-beta alpha",
        ["alpha", "alpha-beta"],
        force_setting_value=True,
    )
    assert overlap == f"failed {_REDACTED} {_REDACTED}"


def test_value_replacement_preserves_overlap_boundary_and_fixed_point() -> None:
    # A one-character value that becomes standalone only after a longer
    # replacement is still masked, matching sequential longest-first behavior.
    assert (
        _redact_message(
            " 12cb0",
            ["2c", "1"],
            force_setting_value=True,
        )
        == f" {_REDACTED}{_REDACTED}b0"
    )

    # Values that overlap the fixed mask never rewrite an existing mask and
    # reach a fixed point.
    for message, values in (
        ("RED", ["RED"]),
        ("***REDACTED***", ["RED"]),
        ("aREDb", ["RED", "ED"]),
        ("one***REDACTED***two", ["***", "REDACTED"]),
    ):
        once = _redact_message(message, values, force_setting_value=True)
        assert _redact_message(once, values, force_setting_value=True) == once

    # Hyphenated values inside a mask fragment must not expand indefinitely.
    masked = _redact_message("prefix ***REDACTED*** suffix", ["***"])
    assert masked == "prefix ***REDACTED*** suffix"


@settings(max_examples=80, deadline=None, derandomize=True)
@given(
    message=st.text(alphabet="abc12 XYZ", max_size=24),
    values=st.lists(
        st.text(alphabet="abc12 XYZ", min_size=1, max_size=4),
        max_size=4,
    ),
)
def test_redaction_matches_sequential_reference_without_mask_text(
    message: str,
    values: list[str],
) -> None:
    sensitive = {value for value in values if value and not value.isspace()}
    if not sensitive:
        return
    assert _redact_message(message, sensitive, force_setting_value=True) == (
        _reference_replace(message, sensitive)
    )


@settings(max_examples=60, deadline=None, derandomize=True)
@given(
    message=st.text(alphabet="ab*REDCTED ", max_size=28),
    values=st.lists(
        st.text(alphabet="ab*REDCTED ", min_size=1, max_size=5),
        max_size=3,
    ),
)
def test_redaction_with_mask_text_is_a_fixed_point(
    message: str,
    values: list[str],
) -> None:
    sensitive = {value for value in values if value and not value.isspace()}
    if not sensitive:
        return
    once = _redact_message(message, sensitive, force_setting_value=True)
    assert _redact_message(once, sensitive, force_setting_value=True) == once


def test_unicode_case_fold_fragments_are_recognized_everywhere() -> None:
    long_s = "pa\u017f\u017fword=hunter2"
    assert _looks_sensitive_text(long_s) is True
    assert _redact_setting_value(long_s, "safe") == _REDACTED
    redacted = _redact_message(f"failed {long_s}")
    assert "hunter2" not in redacted
    assert redacted == f"failed pa\u017f\u017fword={_REDACTED}"
    assert backend_redaction._diagnostic_repr("\u017fecret-value") == "<redacted>"


def test_credential_shaped_mapping_keys_are_redacted_as_values() -> None:
    marker = "AKIAABCDEFGHIJKLMNOP"
    configuration = ConfigurationError(
        f"invalid {marker}",
        setting_value={marker: "value", "host": "safe"},
    )
    serialization = SerializationError(
        f"invalid {marker}",
        data={marker: "value", "host": "safe"},
    )
    for error in (configuration, serialization):
        assert marker not in str(error)
        assert marker not in repr(error.__dict__)
    assert configuration.setting_value == {
        _REDACTED: "value",
        "host": "safe",
    }
    assert serialization.data == {_REDACTED: "value", "host": "safe"}

    # Ordinary sensitive field labels remain mapping keys while values redact.
    assert _redact_setting_value(
        {"pass": "secret", "pwd": "secret", "host": "safe"},
        None,
    ) == {"pass": _REDACTED, "pwd": _REDACTED, "host": "safe"}


def test_container_mapping_exemption_requires_real_sensitive_key() -> None:
    # Credential-looking text inside a quoted value must not exempt the outer
    # sensitive container from whole-container masking.
    for raw in (
        "token={'note': \"password=x\", 'real': 'secretvalue'}",
        "headers={'note': 'password=x', 'real': 'secretvalue'}",
    ):
        redacted = _redact_message(raw)
        assert "secretvalue" not in redacted
        assert redacted.endswith(_REDACTED)
        assert _redact_message(redacted) == redacted

    # A real sensitive inner key keeps safe siblings visible.
    message = "headers={'X-Api-Key': 'opaque key', 'X-Other': 'safe'}"
    redacted = _redact_message(message)
    assert "opaque key" not in redacted
    assert "'X-Other': 'safe'" in redacted


def test_sanitizers_fail_closed_for_uninitialized_and_deleted_attributes() -> None:
    queue = BaseException.__new__(QueueError)
    rebuilt_queue = sanitize_backend_error(queue, message="static queue failure")
    assert type(rebuilt_queue) is QueueError
    assert str(rebuilt_queue) == "static queue failure"
    assert rebuilt_queue.operation is None

    storage = BaseException.__new__(StorageError)
    rebuilt_storage = sanitize_backend_error(
        storage,
        message="static storage failure",
        fallback_storage_operation="store",
        safe_storage_operations=("store",),
    )
    assert type(rebuilt_storage) is StorageError
    assert rebuilt_storage.operation == "store"

    configured = BaseException.__new__(ConfigurationError)
    rebuilt_config = sanitize_configuration_error(
        configured,
        {"host"},
        message="static configuration failure",
    )
    assert type(rebuilt_config) is ConfigurationError
    assert rebuilt_config.setting_name == "configuration"

    deleted = QueueError("failed", operation="pop")
    del deleted.operation
    rebuilt_deleted = sanitize_backend_error(
        deleted,
        message="static queue failure",
        fallback_queue_operation="pop",
        safe_queue_operations=("pop",),
    )
    assert rebuilt_deleted.operation == "pop"

    deleted_config = ConfigurationError("failed", setting_name="host")
    del deleted_config.setting_name
    rebuilt_deleted_config = sanitize_configuration_error(
        deleted_config,
        {"host"},
        message="static configuration failure",
    )
    assert rebuilt_deleted_config.setting_name == "configuration"


def test_sanitizer_rebuilds_known_package_subclasses_with_static_metadata() -> None:
    timeout = BackendOperationTimeout("pop", 1.5)
    rebuilt_timeout = sanitize_backend_error(timeout, message="static failure")
    assert type(rebuilt_timeout) is BackendOperationTimeout
    assert rebuilt_timeout.operation == "pop"
    assert rebuilt_timeout.timeout == 1.5
    assert "static failure" not in str(rebuilt_timeout)

    backpressure = StorageBackpressureError(operation="store")
    rebuilt_backpressure = sanitize_backend_error(
        backpressure,
        message="static failure",
        safe_storage_operations=("store",),
        fallback_storage_operation="store",
    )
    assert type(rebuilt_backpressure) is StorageBackpressureError
    assert rebuilt_backpressure.operation == "store"
    assert str(rebuilt_backpressure) == "Batched storage is at capacity."
    assert rebuilt_backpressure.key is None


def test_hostile_metaclass_hooks_are_not_dispatched_by_sanitizers() -> None:
    marker = "r9-hostile-metaclass-marker"
    calls: list[str] = []

    class _HostileMeta(type):
        def __getattribute__(cls, name: str) -> object:
            if name in {"__mro__", "__dict__", "__new__"}:
                calls.append(name)
                raise RuntimeError(marker)
            return super().__getattribute__(name)

        def __subclasscheck__(cls, _sub: object) -> bool:
            calls.append("__subclasscheck__")
            raise RuntimeError(marker)

    class _HostileError(BackendError, metaclass=_HostileMeta):
        pass

    error = BaseException.__new__(_HostileError)
    BaseException.__init__(error, marker)
    rebuilt = sanitize_backend_error(error, message="static failure")
    assert rebuilt.args == ("static failure",)
    assert marker not in str(rebuilt)
    assert calls == []

    assert _type_mro(_HostileError) is not None
    assert _type_namespace(_HostileError) is not None
    assert (
        _matches_exception_types(ValueError, (_HostileError,), subclasses=True) is False
    )
    assert calls == []


def test_hostile_metaclass_name_not_dispatched_by_secret_detection() -> None:
    marker = "r9-hostile-name-marker"
    calls: list[str] = []

    class _HostileMeta(type):
        @property
        def __name__(cls) -> str:
            calls.append("__name__")
            raise RuntimeError(marker)

    class _HostileNamed(metaclass=_HostileMeta):
        pass

    value = _HostileNamed()
    assert _redact_message("failed", value, force_setting_value=True) == (
        "Invalid configuration."
    )
    assert _redact_setting_value(value, "safe") == _REDACTED
    assert calls == []


@pytest.mark.parametrize(
    "decorator",
    [
        lambda function: queue_operation_error_boundary(
            "push", "queue failed", validator=_bad_validator
        )(function),
        lambda function: set_operation_error_boundary(
            "set failed", "redis", validator=_bad_validator
        )(function),
        lambda function: storage_operation_error_boundary(
            "store", "storage failed", "redis", validator=_bad_validator
        )(function),
        lambda function: not_implemented_error_boundary(
            "unsupported", validator=_bad_validator
        )(function),
    ],
)
def test_validator_failure_releases_wrapper_argument_locals(
    decorator: Any,
) -> None:
    marker = "r9-validator-frame-marker"

    @decorator
    def operation(secret: str, *, payload: str = "") -> None:
        del secret, payload

    with pytest.raises(ValueError, match="invalid input"):
        operation(marker, payload=marker)

    # Re-run to inspect the live wrapper frame locals.
    try:
        operation(marker, payload=marker)
    except ValueError as caught:
        for _name, frame_locals in _package_frame_locals(caught):
            assert marker not in repr(frame_locals)


def _bad_validator(*_args: object, **_kwargs: object) -> None:
    raise ValueError("invalid input")


@pytest.mark.parametrize(
    "decorator",
    [
        lambda function: queue_operation_error_boundary("push", "queue failed")(
            function
        ),
        lambda function: set_operation_error_boundary("set failed", "redis")(function),
        lambda function: storage_operation_error_boundary(
            "store", "storage failed", "redis"
        )(function),
        lambda function: serialization_error_boundary(
            "serialization failed", serializer="json"
        )(function),
        lambda function: not_implemented_error_boundary("unsupported")(function),
        lambda function: import_error_traceback_boundary(function),
        lambda function: control_exception_traceback_boundary(function),
    ],
)
def test_control_exception_boundaries_scrub_protected_frames(
    decorator: Any,
) -> None:
    marker = "r9-control-frame-marker"

    @decorator
    def operation(secret: str) -> None:
        del secret
        raise KeyboardInterrupt("interrupt")

    with pytest.raises(KeyboardInterrupt) as exc_info:
        operation(marker)

    assert exc_info.value.args == ("interrupt",)
    for _name, frame_locals in _package_frame_locals(exc_info.value):
        assert marker not in repr(frame_locals)
    assert "".join(traceback.format_exception(exc_info.value))


def test_control_exception_scrub_preserves_ordinary_exception_identity() -> None:
    marker = "r9-ordinary-frame-marker"
    failure = RuntimeError("ordinary")

    @serialization_error_boundary("serialization failed", serializer="json")
    def raise_ordinary(secret: str) -> None:
        del secret
        raise failure

    with pytest.raises(RuntimeError) as exc_info:
        raise_ordinary(marker)
    assert exc_info.value is failure
    for _name, frame_locals in _package_frame_locals(exc_info.value):
        assert marker not in repr(frame_locals)

    # Subclass and control identities through set/storage boundaries.
    class _PluginSetError(SetOutcomeIndeterminateError):
        pass

    plugin = _PluginSetError("plugin")

    @set_operation_error_boundary("set failed", "redis")
    def raise_plugin() -> None:
        raise plugin

    with pytest.raises(SetOutcomeIndeterminateError) as plugin_info:
        raise_plugin()
    assert plugin_info.value is plugin


def test_import_error_boundary_keeps_identity_and_releases_frames() -> None:
    marker = "r9-import-frame-marker"
    failure = ModuleNotFoundError("missing dependency")

    @import_error_traceback_boundary
    def load(secret: str) -> None:
        local = secret
        del local
        raise failure

    with pytest.raises(ModuleNotFoundError) as exc_info:
        load(marker)
    assert exc_info.value is failure
    for _name, frame_locals in _package_frame_locals(exc_info.value):
        assert marker not in repr(frame_locals)

    # Non-ImportError ordinary exceptions remain untouched.
    ordinary = ValueError("bad")
    assert not isinstance(ordinary, ImportError)
    assert isinstance(ordinary, Exception)
    assert BackendConnectionError("x").args == ("x",)
