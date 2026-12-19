"""Round-8 regression tests for redaction, codec, and backoff hardening."""

from __future__ import annotations

import base64
import datetime
import json
import pathlib
import traceback
import uuid
from enum import Enum
from typing import Any

import pytest
from pydantic import SecretBytes, SecretStr

import scrapy_extension.backends._retry as retry_module
from scrapy_extension.backends._json_codec import (
    JSONSerializer,
    _json_default,
    secret_value,
)
from scrapy_extension.backends._redaction import _diagnostic_repr, _redact
from scrapy_extension.exceptions import (
    BackendConnectionError,
    BackendError,
    ConfigurationError,
    QueueError,
    SerializationError,
    StorageError,
)
from scrapy_extension.exceptions._redaction import (
    backend_connection_error_boundary,
    configuration_error_boundary,
    control_exception_traceback_boundary,
    import_error_traceback_boundary,
    queue_operation_error_boundary,
    sanitize_backend_error,
    sanitize_configuration_error,
    serialization_error_boundary,
    storage_operation_error_boundary,
)
from scrapy_extension.exceptions.base import (
    _looks_sensitive_text,
    _redact_message,
    _redact_setting_value,
    _secret_text,
)

_REDACTED = "***REDACTED***"
_PACKAGE_SOURCE_MARKER = "/src/scrapy_extension/"


def _graph_contains(root: object, marker: str) -> bool:
    """Iteratively check an object graph for ``marker`` without dispatching hooks."""
    marker_bytes = marker.encode("utf-8")
    stack = [root]
    seen: set[int] = set()
    while stack:
        value = stack.pop()
        value_id = id(value)
        if value_id in seen:
            continue
        seen.add(value_id)
        value_type = type(value)
        if value_type is str:
            if marker in value:
                return True
            continue
        if value_type is bytes:
            if marker_bytes in value:
                return True
            continue
        if value_type is dict:
            stack.extend(dict.keys(value))
            stack.extend(dict.values(value))
            continue
        if (
            value_type is list
            or value_type is tuple
            or value_type is set
            or value_type is frozenset
        ):
            stack.extend(value)
            continue
        if value_type.__name__ in {"SecretStr", "SecretBytes"}:
            raw = value.get_secret_value()
            if isinstance(raw, bytes):
                if marker_bytes in raw:
                    return True
            elif marker in raw:
                return True
            continue
        if isinstance(value, BaseException):
            stack.extend(
                item
                for item in (
                    value.args,
                    value.__dict__,
                    value.__cause__,
                    value.__context__,
                )
                if item is not None
            )
            continue
        if (
            value is None
            or value_type is bool
            or value_type is int
            or value_type is float
            or value_type is type
        ):
            continue
        try:
            stack.append(vars(value))
        except TypeError:
            continue
    return False


def _package_frame_locals(error: BaseException) -> list[tuple[str, dict[str, object]]]:
    frames: list[tuple[str, dict[str, object]]] = []
    trace = error.__traceback__
    while trace is not None:
        frame = trace.tb_frame
        if _PACKAGE_SOURCE_MARKER in frame.f_code.co_filename:
            frames.append((frame.f_code.co_name, dict(frame.f_locals)))
        trace = trace.tb_next
    return frames


def _assert_clean_error(error: BaseException, marker: str) -> None:
    assert marker not in str(error)
    assert marker not in repr(error)
    assert marker not in repr(error.args)
    assert marker not in repr(getattr(error, "__dict__", {}))
    assert marker not in "".join(traceback.format_exception(error))
    assert not _graph_contains(error, marker)
    assert error.__cause__ is None
    assert error.__context__ is None
    for name, frame_locals in _package_frame_locals(error):
        assert not _graph_contains(frame_locals, marker), name


class _Signal(BaseException):
    pass


class _HostileMeta(type):
    """Metaclass whose hash/equality hooks explode with the marker."""

    def __hash__(self) -> int:
        raise RuntimeError("hostile metaclass hash")

    def __eq__(self, other: object) -> bool:
        del other
        raise RuntimeError("hostile metaclass equality")


def test_hostile_metaclass_hash_and_equality_never_escape_redaction() -> None:
    marker = "r8-hostile-metaclass-marker"

    class _HostileValue(metaclass=_HostileMeta):
        pass

    value = _HostileValue()
    assert _redact_message("failed", {"nested": [value]}) == "Invalid configuration."
    assert _redact_message(f"failed {marker}", value, force_setting_value=True) == (
        "Invalid configuration."
    )
    assert _redact_setting_value(value, "safe") == _REDACTED
    assert _redact_message("failed", {"password": value}) == "Invalid configuration."
    for error in (
        ConfigurationError("failed", setting_value=value),
        QueueError("failed", queue_name=value),
        StorageError("failed", key=value, operation="store"),
        SerializationError("failed", data=value, serializer="json"),
        BackendConnectionError("failed", backend_type=value),
    ):
        assert marker not in str(error)
        assert marker not in repr(error.__dict__)
        assert isinstance(error, BackendError)
    assert not _looks_sensitive_text(value)


def test_sanitize_backend_error_clears_allocator_attributes_and_hostile_meta() -> None:
    marker = "r8-sanitize-allocator-marker"

    class _Sneaky(BackendError):
        __slots__ = ("slot_secret",)

        def __new__(cls) -> _Sneaky:
            instance = super().__new__(cls)
            instance.secret = marker
            instance.slot_secret = marker
            return instance

    raw = type.__getattribute__(_Sneaky, "__new__")(_Sneaky)
    BaseException.__init__(raw, marker)
    sanitized = sanitize_backend_error(raw, message="static failure")
    assert type(sanitized) is _Sneaky
    assert sanitized.args == ("static failure",)
    assert getattr(sanitized, "secret", None) is None
    assert getattr(sanitized, "slot_secret", None) is None
    assert not _graph_contains(sanitized, marker)

    hostile_error_type = _HostileMeta("HostileBackendError", (BackendError,), {})
    hostile_error = type.__getattribute__(hostile_error_type, "__new__")(
        hostile_error_type
    )
    BaseException.__init__(hostile_error, marker)
    sanitized_hostile = sanitize_backend_error(hostile_error, message="static failure")
    assert sanitized_hostile.args == ("static failure",)
    assert marker not in str(sanitized_hostile)
    assert not _graph_contains(sanitized_hostile, marker)

    calls: list[str] = []

    class _HostileCollection:
        def __contains__(self, _item: object) -> bool:
            calls.append("contains")
            raise RuntimeError(marker)

        def __iter__(self) -> Any:
            calls.append("iter")
            raise RuntimeError(marker)

    queue_error = QueueError("failed", operation="pop")
    rebuilt = sanitize_backend_error(
        queue_error,
        message="static queue failure",
        safe_queue_operations=_HostileCollection(),  # type: ignore[arg-type]
        fallback_queue_operation="pop",
    )
    assert rebuilt.operation is None
    assert calls == []
    assert marker not in str(rebuilt)

    class _HostileMetaGetattr(type):
        def __getattribute__(self, name: str) -> object:
            if name == "__new__":
                raise RuntimeError(marker)
            return super().__getattribute__(name)

    meta_error_type = _HostileMetaGetattr(
        "MetaGetattrBackendError", (BackendError,), {}
    )
    meta_error = type.__getattribute__(meta_error_type, "__new__")(meta_error_type)
    BaseException.__init__(meta_error, marker)
    rebuilt_meta = sanitize_backend_error(meta_error, message="static failure")
    assert rebuilt_meta.args == ("static failure",)
    assert marker not in str(rebuilt_meta)


def test_fake_secret_wrappers_cannot_hide_values_or_bypass_container_scan() -> None:
    marker = "r8-fake-secret-marker"
    real_string_secret = SecretStr("r8-real-secret-string")
    real_bytes_secret = SecretBytes(b"r8-real-secret-bytes")
    assert _secret_text(real_string_secret) == "r8-real-secret-string"
    assert _secret_text(real_bytes_secret) == b"r8-real-secret-bytes"

    class _FakeSecretStr(dict[str, object]):
        def get_secret_value(self) -> str:
            return "benign-decoy"

    _FakeSecretStr.__name__ = "SecretStr"
    fake_mapping = _FakeSecretStr({"password": marker})
    assert _secret_text(fake_mapping) is None
    assert _redact_message(
        f"failed {marker}", fake_mapping, force_setting_value=True
    ) == ("failed ***REDACTED***")
    config = ConfigurationError(f"failed {marker}", setting_value=fake_mapping)
    assert marker not in str(config)
    assert marker not in repr(config.setting_value)

    class _FakePlainSecret:
        def get_secret_value(self) -> str:
            return "benign-decoy"

    _FakePlainSecret.__name__ = "SecretStr"
    assert _secret_text(_FakePlainSecret()) is None
    plain_config = ConfigurationError(
        f"failed {marker}", setting_value=_FakePlainSecret()
    )
    assert str(plain_config) == "Invalid configuration."
    assert marker not in repr(plain_config.__dict__)

    class _RealSecretSubclass(SecretStr):
        def get_secret_value(self) -> str:
            raise RuntimeError(marker)

    _RealSecretSubclass.__name__ = "SecretStr"
    subclass = object.__new__(_RealSecretSubclass)
    assert _secret_text(subclass) is None


def test_secret_value_ignores_hostile_class_metadata_and_unwraps_safely() -> None:
    marker = "r8-secret-value-marker"

    class _Hostile:
        @property
        def __class__(self) -> type[object]:
            raise RuntimeError(marker)

    hostile = _Hostile()
    assert secret_value(hostile) is hostile  # type: ignore[arg-type]

    class _HostileString(str):
        def __new__(cls, value: str) -> _HostileString:
            return str.__new__(cls, value)

        def __str__(self) -> str:
            raise RuntimeError(marker)

    converted = secret_value(_HostileString("plain"))  # type: ignore[arg-type]
    assert type(converted) is str
    assert converted == "plain"
    assert secret_value(SecretStr("value")) == "value"


def test_shared_container_aliases_under_sensitive_names_are_redacted() -> None:
    marker = "Xab12"
    shared_list = [marker]
    shared_cycle: list[object] = [marker]
    shared_cycle.append(shared_cycle)
    value = {
        "password": shared_list,
        "other_list": shared_list,
        "secret": shared_cycle,
        "other_cycle": shared_cycle,
        "nested_token": {"deep": marker},
        "ordinary": [marker, [marker]],
        "wrapper": SecretStr(marker),
        "wrapper_alias": marker,
    }

    redacted = _redact_setting_value(value, None)
    assert redacted == {
        "password": _REDACTED,
        "other_list": _REDACTED,
        "secret": _REDACTED,
        "other_cycle": _REDACTED,
        "nested_token": _REDACTED,
        "ordinary": [_REDACTED, [_REDACTED]],
        "wrapper": _REDACTED,
        "wrapper_alias": _REDACTED,
    }
    assert _redact_setting_value(redacted, None) == redacted

    class _AliasString(str):
        def __new__(cls, value: str) -> _AliasString:
            return str.__new__(cls, value)

    cross_type = {
        "password": marker,
        "bytes_alias": marker.encode(),
        "subclass_alias": _AliasString(marker),
    }
    assert _redact_setting_value(cross_type, None) == {
        "password": _REDACTED,
        "bytes_alias": _REDACTED,
        "subclass_alias": _REDACTED,
    }
    assert _redact_setting_value(
        {"password": bytearray(marker.encode()), "text_alias": marker}, None
    ) == {"password": _REDACTED, "text_alias": _REDACTED}

    error = ConfigurationError(f"failed {marker}", setting_value=value)
    assert marker not in str(error)
    assert marker not in repr(error.__dict__)
    assert marker not in repr(error.setting_value)

    serialization = SerializationError(f"failed {marker}", data=value)
    assert marker not in str(serialization)
    assert marker not in repr(serialization.data)

    # Force propagation also follows shared containers reached through a
    # sensitive key without looping forever on cycles.
    shared = [marker]
    message_error = SerializationError(
        f"failed {marker}", data={"safe": shared, "password": shared}
    )
    assert marker not in str(message_error)


def test_control_and_import_boundaries_scrub_hostile_exception_state() -> None:
    marker = "r8-control-boundary-marker"

    class _HostileControl(BaseException):
        def __setattr__(self, name: str, value: object) -> None:
            del name, value
            raise RuntimeError(marker)

        def __getattribute__(self, name: str) -> object:
            if name in {
                "__traceback__",
                "__cause__",
                "__context__",
                "__suppress_context__",
            }:
                raise RuntimeError(marker)
            return super().__getattribute__(name)

    control = BaseException.__new__(_HostileControl)
    BaseException.__init__(control, "interrupt")

    @control_exception_traceback_boundary
    def interrupt() -> None:
        raise control

    with pytest.raises(_HostileControl) as control_info:
        interrupt()
    assert control_info.value is control
    assert BaseException.__dict__["__context__"].__get__(control, BaseException) is None
    assert BaseException.__dict__["__cause__"].__get__(control, BaseException) is None
    assert (
        BaseException.__dict__["__suppress_context__"].__get__(control, BaseException)
        is True
    )
    assert (
        BaseException.__dict__["__traceback__"].__get__(control, BaseException)
        is not None
    )

    class _HostileImportError(ImportError):
        def __setattr__(self, name: str, value: object) -> None:
            del name, value
            raise RuntimeError(marker)

    import_failure = ImportError.__new__(_HostileImportError)
    ImportError.__init__(import_failure, "broken optional import")

    @import_error_traceback_boundary
    def broken_import() -> None:
        raise import_failure

    with pytest.raises(_HostileImportError) as import_info:
        broken_import()
    assert import_info.value is import_failure
    assert (
        BaseException.__dict__["__context__"].__get__(import_failure, BaseException)
        is None
    )
    assert import_failure.__traceback__ is not None


def test_sanitize_configuration_error_rejects_hostile_subclass_and_collection() -> None:
    marker = "r8-sanitize-config-marker"

    class _HostileConfigurationError(ConfigurationError):
        @property
        def setting_name(self) -> str:
            raise RuntimeError(marker)

    hostile = BaseException.__new__(_HostileConfigurationError)
    BaseException.__init__(hostile, "failed")
    calls: list[str] = []

    class _HostileCollection:
        def __contains__(self, _item: object) -> bool:
            calls.append("contains")
            raise RuntimeError(marker)

        def __iter__(self) -> Any:
            calls.append("iter")
            raise RuntimeError(marker)

    sanitized = sanitize_configuration_error(
        hostile,
        _HostileCollection(),  # type: ignore[arg-type]
        message="static configuration failure",
    )
    assert type(sanitized) is ConfigurationError
    assert sanitized.setting_name == "configuration"
    assert sanitized.args == ("static configuration failure",)
    assert calls == []
    assert marker not in str(sanitized)


def test_boundaries_fail_closed_for_hostile_predicates_and_allowlists() -> None:
    marker = "r8-boundary-hostile-marker"
    calls: list[str] = []

    class _HostileCollection:
        def __contains__(self, _item: object) -> bool:
            calls.append("contains")
            raise RuntimeError(marker)

        def __iter__(self) -> Any:
            calls.append("iter")
            raise RuntimeError(marker)

    class _ExplosiveBool:
        def __bool__(self) -> bool:
            raise _Signal(marker)

    def exploding_predicate(_message: str) -> bool:
        raise _Signal(marker)

    @backend_connection_error_boundary(
        "connect failed",
        "redis",
        safe_messages=_HostileCollection(),  # type: ignore[arg-type]
        safe_message_predicate=exploding_predicate,
    )
    def connect() -> None:
        raise BackendConnectionError("opaque connect failure")

    with pytest.raises(BackendConnectionError) as connect_info:
        connect()
    assert str(connect_info.value) == "connect failed"
    assert calls == []
    _assert_clean_error(connect_info.value, marker)

    @storage_operation_error_boundary(
        "get failed",
        "storage failed",
        "redis",
        safe_messages=_HostileCollection(),  # type: ignore[arg-type]
        safe_connection_messages=_HostileCollection(),  # type: ignore[arg-type]
        safe_message_predicate=exploding_predicate,
    )
    def read() -> None:
        raise StorageError("opaque storage failure")

    with pytest.raises(StorageError) as storage_info:
        read()
    assert str(storage_info.value) == "storage failed"
    assert calls == []
    _assert_clean_error(storage_info.value, marker)

    @configuration_error_boundary(
        "configuration failed",
        frozenset({"host"}),
        preserve_static_message=True,
        safe_messages=_HostileCollection(),  # type: ignore[arg-type]
        safe_message_predicate=lambda _message: _ExplosiveBool(),
    )
    def configure() -> None:
        raise ConfigurationError("opaque configuration failure", setting_name="host")

    with pytest.raises(ConfigurationError) as config_info:
        configure()
    assert str(config_info.value) == "configuration failed"
    assert calls == []
    _assert_clean_error(config_info.value, marker)

    @queue_operation_error_boundary(
        "push",
        "queue failed",
        safe_messages=_HostileCollection(),  # type: ignore[arg-type]
    )
    def push() -> None:
        raise QueueError("opaque queue failure")

    with pytest.raises(QueueError) as queue_info:
        push()
    assert str(queue_info.value) == "queue failed"
    assert calls == []
    _assert_clean_error(queue_info.value, marker)


def test_serialization_boundary_isolates_monitor_control_failure() -> None:
    marker = "r8-monitor-control-marker"

    class _ControlMonitor:
        def on_error(self, operation: str, error: BaseException) -> None:
            del operation, error
            raise KeyboardInterrupt(marker)

    class _Backend:
        _monitor = _ControlMonitor()

    @serialization_error_boundary(
        "serialization failed",
        serializer="json",
        monitor_operation="encode",
        monitor_messages={"encode failed"},
    )
    def fail(backend: object) -> None:
        del backend
        raise SerializationError("encode failed")

    with pytest.raises(SerializationError) as exc_info:
        fail(_Backend())
    assert str(exc_info.value) == "serialization failed"
    assert exc_info.value.serializer == "json"
    _assert_clean_error(exc_info.value, marker)


@pytest.mark.parametrize(
    "raw",
    [
        "see https://broker.example/queue",
        "connect user:pw@host failed",
        "connect Bearer opaque123",
        "prefix redis://host/x",
        "server said Cookie: session=abc",
        "upstream Bearer opaque-value",
    ],
)
def test_diagnostic_repr_masks_embedded_transport_shapes(raw: str) -> None:
    assert _diagnostic_repr(raw) == "<redacted>"
    assert _diagnostic_repr("<redacted>") == "<redacted>"


@pytest.mark.parametrize(
    "text",
    [
        "plain diagnostic",
        "ok-value",
        "queue.internal:5672",
        "mail admin@example.com about the 3:4 retry ratio",
        "The tutorial covers basic stuff before advanced topics.",
        "token=None",
    ],
)
def test_diagnostic_repr_preserves_non_transport_controls(text: str) -> None:
    assert _diagnostic_repr(text) == repr(text)


def test_redaction_helpers_ignore_armed_hostile_hash_set_elements() -> None:
    marker = "armed-hash-marker"

    class _ArmedHash:
        def __init__(self) -> None:
            self.armed = False

        def __hash__(self) -> int:
            if self.armed:
                raise RuntimeError(marker)
            return 1

        def __eq__(self, other: object) -> bool:
            if self.armed:
                raise RuntimeError(marker)
            return self is other

        def __repr__(self) -> str:
            raise RuntimeError(marker)

    item = _ArmedHash()
    values = {item, marker}
    item.armed = True
    error = ConfigurationError(f"failed {marker}", setting_value=values)
    assert str(error) == "Invalid configuration."
    assert marker not in repr(error.setting_value)
    assert marker not in repr(error.__dict__)


def test_control_and_import_error_scrubbing_keeps_errors_typed() -> None:
    # Control exceptions preserve identity while ordinary exceptions pass through.
    class _Ordinary(RuntimeError):
        pass

    failure = _Ordinary("ordinary")

    @control_exception_traceback_boundary
    def raise_ordinary() -> None:
        raise failure

    with pytest.raises(_Ordinary) as exc_info:
        raise_ordinary()
    assert exc_info.value is failure


# --------------------------------------------------------------------------- JSON codec


def test_codec_ignores_hostile_metaclass_and_container_subclass_hooks() -> None:
    marker = "r8-codec-hostile-marker"
    serializer = JSONSerializer()
    metaclass_calls: list[str] = []

    class _HostileMetaName(type):
        @property
        def __name__(cls) -> str:
            metaclass_calls.append("name")
            raise RuntimeError(marker)

    class _Unsupported(metaclass=_HostileMetaName):
        pass

    with pytest.raises(TypeError, match="not JSON serializable") as unsupported:
        serializer.serialize(_Unsupported())
    assert metaclass_calls == []
    _assert_clean_error(unsupported.value, marker)

    set_calls: list[str] = []

    class _HostileSet(set[int]):
        def __iter__(self) -> Any:
            set_calls.append("iter")
            raise RuntimeError(marker)

        def __len__(self) -> int:
            set_calls.append("len")
            raise RuntimeError(marker)

        def __contains__(self, _item: object) -> bool:
            set_calls.append("contains")
            raise RuntimeError(marker)

    class _HostileFrozen(frozenset[int]):
        def __iter__(self) -> Any:
            set_calls.append("frozen-iter")
            raise RuntimeError(marker)

    assert sorted(json.loads(serializer.serialize(_HostileSet([1, 2])))) == [1, 2]
    assert sorted(json.loads(serializer.serialize(_HostileFrozen([3, 4])))) == [3, 4]
    assert set_calls == []

    bytes_calls: list[str] = []

    class _HostileBytes(bytes):
        def __bytes__(self) -> bytes:
            bytes_calls.append("bytes")
            raise RuntimeError(marker)

        def decode(self, *_args: object, **_kwargs: object) -> str:
            bytes_calls.append("decode")
            raise RuntimeError(marker)

        def __getitem__(self, _item: object) -> object:
            bytes_calls.append("getitem")
            raise RuntimeError(marker)

    class _HostileByteArray(bytearray):
        def __bytes__(self) -> bytes:
            bytes_calls.append("ba-bytes")
            raise RuntimeError(marker)

        def __getitem__(self, _item: object) -> object:
            bytes_calls.append("ba-getitem")
            raise RuntimeError(marker)

        def __iter__(self) -> Any:
            bytes_calls.append("ba-iter")
            raise RuntimeError(marker)

    raw_bytes = _HostileBytes(b"abc")
    assert json.loads(serializer.serialize(raw_bytes)) == {
        "__scrapy_extension_json_type__": "bytes",
        "data": base64.b64encode(b"abc").decode("ascii"),
    }
    assert json.loads(serializer.serialize(_HostileByteArray(b"xyz"))) == {
        "__scrapy_extension_json_type__": "bytes",
        "data": base64.b64encode(b"xyz").decode("ascii"),
    }
    assert serializer.deserialize(_HostileBytes(b'{"a": 1}')) == {"a": 1}
    assert serializer.deserialize(_HostileByteArray(b'{"a": 2}')) == {"a": 2}
    assert bytes_calls == []


def test_codec_ignores_hostile_enums_uuids_paths_and_datetime_zones() -> None:
    marker = "r8-codec-rich-marker"
    serializer = JSONSerializer()
    property_calls: list[str] = []

    class _HostileEnum(Enum):
        A = 1

        @property
        def value(self) -> object:
            property_calls.append("value")
            raise RuntimeError(marker)

    class _HostileEnumGetAttr(Enum):
        A = 2

    def _hostile_getattribute(self: object, name: str) -> object:
        if name != "_value_":
            property_calls.append(f"enum:{name}")
            raise RuntimeError(marker)
        return object.__getattribute__(self, name)

    _HostileEnumGetAttr.__getattribute__ = _hostile_getattribute  # type: ignore[method-assign]
    assert serializer.serialize(_HostileEnum.A) == b"1"
    assert serializer.serialize(_HostileEnumGetAttr.A) == b"2"
    assert property_calls == []

    class _HostileUUID(uuid.UUID):
        @property
        def int(self) -> int:
            property_calls.append("uuid-int")
            raise RuntimeError(marker)

        @property
        def hex(self) -> str:
            property_calls.append("uuid-hex")
            raise RuntimeError(marker)

    hostile_uuid = object.__new__(_HostileUUID)
    uuid.UUID.__dict__["int"].__set__(hostile_uuid, 0x12345678123456781234567812345678)
    assert serializer.serialize(hostile_uuid) == (
        b'"12345678-1234-5678-1234-567812345678"'
    )
    assert property_calls == []

    class _HostilePath(pathlib.Path):
        def __str__(self) -> str:
            property_calls.append("path-str")
            raise RuntimeError(marker)

        def __getattribute__(self, name: str) -> object:
            property_calls.append(f"path:{name}")
            raise RuntimeError(marker)

    hostile_path = object.__new__(_HostilePath)
    pure_path_dict = pathlib.PurePath.__dict__
    if "_parts" in pure_path_dict:
        tail_name, tail_value = "_parts", ["/", "tmp", "x"]
    else:
        tail_name, tail_value = "_tail_cached", ["tmp", "x"]
    for name, item in (
        ("_drv", ""),
        ("_root", "/"),
        (tail_name, tail_value),
    ):
        pure_path_dict[name].__set__(hostile_path, item)
    assert serializer.serialize(hostile_path) == b'"/tmp/x"'
    assert property_calls == []

    class _HostileTZ(datetime.tzinfo):
        def utcoffset(self, _dt: object) -> datetime.timedelta:
            raise RuntimeError(marker)

        def tzname(self, _dt: object) -> str:
            raise RuntimeError(marker)

        def dst(self, _dt: object) -> datetime.timedelta:
            raise RuntimeError(marker)

    aware = datetime.datetime(2026, 1, 1, tzinfo=_HostileTZ())
    with pytest.raises(TypeError, match="not JSON serializable") as exc_info:
        serializer.serialize(aware)
    _assert_clean_error(exc_info.value, marker)


def test_codec_serialization_failures_release_secret_payloads() -> None:
    marker = "r8-codec-secret-payload-marker"
    serializer = JSONSerializer()

    cyclic: list[object] = []
    cyclic.append(cyclic)
    cyclic.append(SecretStr(marker))
    deep: object = SecretStr(marker)
    for _ in range(1500):
        deep = [deep]
    unsupported = [object(), SecretStr(marker)]
    non_finite = [float("nan"), SecretStr(marker)]
    secret_key = {SecretStr(marker): "value"}

    for payload in (cyclic, deep, unsupported, non_finite, secret_key):
        with pytest.raises((TypeError, ValueError)) as exc_info:
            serializer.serialize(payload)
        _assert_clean_error(exc_info.value, marker)


def test_codec_deserialization_failures_release_payload_bytes() -> None:
    marker = "r8-codec-wire-marker"
    serializer = JSONSerializer()
    malformed_marker = marker.encode("utf-8")

    cases: list[tuple[bytes, type[BaseException], str]] = [
        (
            b'{"' + malformed_marker + b'": 1, "' + malformed_marker + b'": 2}',
            ValueError,
            "Duplicate JSON object key",
        ),
        (
            b'{"__scrapy_extension_json_type__": "dict", "data": [["'
            + malformed_marker
            + b'", 1], ["'
            + malformed_marker
            + b'", 2]]}',
            ValueError,
            "Duplicate escaped JSON object key",
        ),
        (
            b'{"a": NaN, "' + malformed_marker + b'": 1}',
            ValueError,
            "JSON numbers must be finite",
        ),
        (
            b'{"a": 1e309, "' + malformed_marker + b'": 1}',
            ValueError,
            "JSON numbers must be finite",
        ),
        (
            b'{"a": "' + malformed_marker,
            json.JSONDecodeError,
            "Unterminated string starting at",
        ),
        (
            b"\xff\xfe" + malformed_marker,
            UnicodeDecodeError,
            "invalid UTF-8 input",
        ),
        (b"[" * 2000 + b"0" + b"]" * 2000, ValueError, "nesting is too deep"),
    ]
    for wire, expected_type, expected_message in cases:
        with pytest.raises(expected_type) as exc_info:
            serializer.deserialize(wire)
        error = exc_info.value
        assert expected_message in str(error)
        assert marker not in str(error)
        assert marker not in repr(error.args)
        assert marker not in repr(getattr(error, "__dict__", {}))
        assert not _graph_contains(error, marker)
        assert error.__cause__ is None
        assert error.__context__ is None
        for name, frame_locals in _package_frame_locals(error):
            assert not _graph_contains(frame_locals, marker), name
        if isinstance(error, json.JSONDecodeError):
            assert error.doc == ""
        if isinstance(error, UnicodeDecodeError):
            assert error.object == b"\x00"

    class _HostileInput:
        @property
        def __class__(self) -> type[object]:
            raise RuntimeError(marker)

        def __str__(self) -> str:
            raise RuntimeError(marker)

    with pytest.raises(TypeError, match="JSON input must be bytes or bytearray") as bad:
        serializer.deserialize(_HostileInput())  # type: ignore[arg-type]
    _assert_clean_error(bad.value, marker)


def test_codec_rejects_cyclic_enum_and_matches_stdlib_on_plain_json() -> None:
    class _CyclicEnum(Enum):
        A = 1

    _CyclicEnum.A._value_ = _CyclicEnum.A  # type: ignore[misc]
    serializer = JSONSerializer()
    with pytest.raises(ValueError, match="Circular reference detected"):
        serializer.serialize(_CyclicEnum.A)

    plain = {
        "a": [1, True, None, -0.0, 2.5, "unicode-\u00e9", "\ud800"],
        "b": {"nested": ["x", 42, False]},
    }
    assert serializer.serialize(plain) == json.dumps(plain, allow_nan=False).encode(
        "utf-8"
    )
    payload = {
        **plain,
        "c": b"\x00\xff",
        "d": datetime.datetime(2026, 1, 2, 3, 4, 5),
        "e": datetime.date(2026, 1, 2),
    }
    expected = {
        **json.loads(json.dumps(plain, allow_nan=False)),
        "c": b"\x00\xff",
        "d": datetime.datetime(2026, 1, 2, 3, 4, 5),
        "e": datetime.date(2026, 1, 2),
    }
    wire = serializer.serialize(payload)
    decoded = serializer.deserialize(wire)
    assert decoded == expected
    assert serializer.serialize(decoded) == wire


def test_json_default_failures_do_not_retain_hostile_object_or_path() -> None:
    marker = "r8-json-default-marker"

    class _HostileValue:
        def __init__(self) -> None:
            self.secret = marker

    with pytest.raises(TypeError, match="not JSON serializable") as exc_info:
        _json_default(_HostileValue())
    _assert_clean_error(exc_info.value, marker)

    class _HostilePath(pathlib.Path):
        def __getattribute__(self, name: str) -> object:
            raise RuntimeError(marker)

    path = object.__new__(_HostilePath)
    with pytest.raises(TypeError, match="not JSON serializable") as path_info:
        _json_default(path)
    _assert_clean_error(path_info.value, marker)

    # The terminal helper still preserves the public message for real wrappers.
    with pytest.raises(TypeError, match="SecretStr values cannot be JSON serialized"):
        _json_default(SecretStr(marker))


# --------------------------------------------------------------------------- retry


def test_full_jitter_backoff_caps_huge_integer_delays(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(retry_module.random, "uniform", lambda _low, high: high)
    cap = retry_module._MAX_BACKOFF_S

    for base_delay in (10**400, 10**1000, float("inf")):
        value = retry_module.compute_full_jitter_backoff(0, base_delay)
        assert value == cap
    assert retry_module.compute_full_jitter_backoff(0, -(10**400)) == 0.0
    assert retry_module.compute_full_jitter_backoff(10**400, 1.0) == cap
    assert retry_module.compute_full_jitter_backoff(-(10**400), 1.0) == 0.0
    assert retry_module.compute_full_jitter_backoff(3, float("nan")) == 0.0


def test_redaction_and_diagnostic_helpers_remain_fixed_points() -> None:
    marker = "Xab12"
    raw = _redact("secret-value")
    assert repr(_redact(raw)) == "<redacted>"
    assert _redact_setting_value(
        _redact_setting_value({"password": marker}, None), None
    ) == {"password": _REDACTED}
    rendered = _diagnostic_repr("see https://broker.example/queue")
    assert rendered == "<redacted>"
    assert _diagnostic_repr(rendered) == rendered
    message = _redact_message(f"password={marker} and token: {marker}")
    assert marker not in message
    assert _redact_message(message) == message
