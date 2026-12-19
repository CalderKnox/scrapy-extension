"""Round-9 refinement tests for the JSON codec seam.

Covers the plain-tree serialization fast path (no container cloning), shared
mixed-tree subtrees, hostile-subclass dispatch hardening, secret-wrapper
subclasses, duplicate normalized mapping keys, bounded non-finite diagnostics,
and cycle/depth parity.
"""

from __future__ import annotations

import base64
import decimal
import json
import pathlib
import traceback
import uuid
from datetime import date, datetime
from enum import Enum
from typing import Any

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from pydantic import SecretBytes, SecretStr

import scrapy_extension.backends._json_codec as json_codec
from scrapy_extension.backends._json_codec import (
    JSONSerializer,
    _encode_json_value,
    _json_default,
    secret_value,
)
from tests._package_frames import is_package_frame


def _assert_clean_error(error: BaseException, marker: str) -> None:
    assert marker not in str(error)
    assert marker not in repr(error)
    assert marker not in repr(error.args)
    assert marker not in repr(error.__dict__)
    assert error.__cause__ is None
    assert error.__context__ is None
    assert marker not in "".join(traceback.format_exception(error))
    trace = error.__traceback__
    while trace is not None:
        frame = trace.tb_frame
        if is_package_frame(frame.f_code.co_filename):
            assert marker not in repr(frame.f_locals)
        trace = trace.tb_next


# --------------------------------------------------------------------------- plain fast path


def test_plain_serialize_bypasses_encoder_and_uses_original_tree(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Plain JSON-native payloads go straight to json.dumps without a clone."""
    serializer = JSONSerializer()
    payload = {
        "items": [
            {
                "id": index,
                "url": f"https://example.com/{index}",
                "tags": ["a", "b"],
                "score": 1.5,
                "ok": True,
                "missing": None,
                "tuple": (1, 2),
            }
            for index in range(40)
        ]
    }

    def forbidden_encoder(value: object, _active: object = None) -> object:
        raise AssertionError("plain payload reached _encode_json_value")

    dumped_objects: list[object] = []
    original_dumps = json.dumps

    def spy_dumps(value: object, *args: Any, **kwargs: Any) -> str:
        dumped_objects.append(value)
        return original_dumps(value, *args, **kwargs)

    monkeypatch.setattr(json_codec, "_encode_json_value", forbidden_encoder)
    monkeypatch.setattr(json_codec.json, "dumps", spy_dumps)

    wire = serializer.serialize(payload)

    assert dumped_objects == [payload]
    assert wire == json.dumps(payload, allow_nan=False).encode("utf-8")
    assert serializer.deserialize(wire) == {
        **payload,
        "items": [{**item, "tuple": [1, 2]} for item in payload["items"]],
    }


def test_plain_codec_identity_and_mixed_shared_subtrees() -> None:
    """Plain trees are returned untouched; mixed trees share plain subtrees."""
    plain = {"a": [1, 2], "b": {"c": "d"}, "t": (1, 2)}
    assert _encode_json_value(plain) is plain

    serializer = JSONSerializer()
    payload = {
        "bytes": b"payload",
        "marker_like": {"__scrapy_extension_json_type__": "bytes", "data": "abc"},
        "nested": [1, 2, {"k": "v"}],
        "tuple": (3, 4),
    }
    before = {
        "bytes": payload["bytes"],
        "marker_like": dict(payload["marker_like"]),
        "nested": [1, 2, {"k": "v"}],
        "tuple": (3, 4),
    }

    encoded = _encode_json_value(payload)
    assert payload == before
    assert isinstance(encoded, dict)
    assert encoded["nested"] is payload["nested"]
    assert encoded["tuple"] is payload["tuple"]
    assert encoded["bytes"] == {
        "__scrapy_extension_json_type__": "bytes",
        "data": base64.b64encode(b"payload").decode("ascii"),
    }
    assert encoded["marker_like"] == {
        "__scrapy_extension_json_type__": "dict",
        "data": [("__scrapy_extension_json_type__", "bytes"), ("data", "abc")],
    }

    wire = serializer.serialize(payload)
    decoded = serializer.deserialize(wire)
    assert decoded == {
        "bytes": b"payload",
        "marker_like": {
            "__scrapy_extension_json_type__": "bytes",
            "data": "abc",
        },
        "nested": [1, 2, {"k": "v"}],
        "tuple": [3, 4],
    }


@given(
    payload=st.recursive(
        st.one_of(
            st.none(),
            st.booleans(),
            st.integers(min_value=-(1 << 64), max_value=1 << 64),
            st.floats(allow_nan=False, allow_infinity=False),
            st.text(max_size=12),
        ),
        lambda children: st.one_of(
            st.lists(children, max_size=3),
            st.dictionaries(
                st.sampled_from(["a", "b", "c", "data", "value"]),
                children,
                max_size=3,
            ),
            st.tuples(children, children),
        ),
        max_leaves=4,
    )
)
@settings(
    max_examples=80,
    deadline=None,
    derandomize=True,
    suppress_health_check=[HealthCheck.too_slow],
)
def test_marker_free_payload_serialization_matches_stdlib(
    payload: object,
) -> None:
    """Fast path preserves stdlib ordering, spacing, numbers, and escaping."""
    serializer = JSONSerializer()
    wire = serializer.serialize(payload)
    assert wire == json.dumps(payload, allow_nan=False).encode("utf-8")


# --------------------------------------------------------------------------- correctness


class _CollidingKey(str):
    """Distinct str subclass key that can coexist with same-text exact keys."""

    def __hash__(self) -> int:
        return hash(str.__str__(self))

    def __eq__(self, other: object) -> bool:
        return self is other


@pytest.mark.parametrize("subclass_first", [True, False])
def test_normalized_duplicate_mapping_keys_raise_instead_of_overwriting(
    subclass_first: bool,
) -> None:
    """Two keys normalizing to one JSON name cannot silently drop a value."""
    payload: dict[object, object] = {}
    if subclass_first:
        payload[_CollidingKey("a")] = 1
        payload["a"] = 2
    else:
        payload["a"] = 1
        payload[_CollidingKey("a")] = 2
    assert len(payload) == 2

    with pytest.raises(ValueError, match="^Duplicate JSON object key$"):
        JSONSerializer().serialize(payload)


def test_normalized_duplicate_mapping_keys_in_dict_subclass() -> None:
    """Slow dict-subclass dispatch applies the same duplicate-key guard."""

    class _Mapping(dict[object, object]):
        pass

    payload = _Mapping()
    payload["a"] = 1
    payload[_CollidingKey("a")] = 2
    assert len(payload) == 2

    with pytest.raises(ValueError, match="^Duplicate JSON object key$"):
        JSONSerializer().serialize(payload)


def test_marker_shaped_dict_with_subclass_key_is_escaped_and_round_trips() -> None:
    """Key normalization happens before marker-collision escaping."""
    serializer = JSONSerializer()
    payload = {
        "outer": {
            _CollidingKey("__scrapy_extension_json_type__"): "bytes",
            "data": "YQ==",
        }
    }
    wire = serializer.serialize(payload)
    assert b'"dict"' in wire
    assert serializer.deserialize(wire) == {
        "outer": {"__scrapy_extension_json_type__": "bytes", "data": "YQ=="}
    }


def test_cycles_and_shared_dags_in_plain_fast_path() -> None:
    """The fast scan keeps json.dumps cycle semantics and accepts shared DAGs."""
    serializer = JSONSerializer()
    cyclic_list: list[object] = []
    cyclic_list.append(cyclic_list)
    cyclic_dict: dict[str, object] = {}
    cyclic_dict["self"] = cyclic_dict
    inner: list[object] = []
    cyclic_tuple = (inner,)
    inner.append(cyclic_tuple)

    for payload in (cyclic_list, cyclic_dict, cyclic_tuple):
        with pytest.raises(ValueError, match="Circular reference detected"):
            serializer.serialize(payload)

    shared = {"values": [1, 2]}
    dag = {"left": shared, "right": [shared, shared]}
    wire = serializer.serialize(dag)
    assert serializer.deserialize(wire) == dag


def test_deep_plain_payload_raises_typed_nesting_error() -> None:
    payload: object = 0
    for _ in range(1500):
        payload = [payload]
    with pytest.raises(ValueError, match="nesting is too deep"):
        JSONSerializer().serialize(payload)


# --------------------------------------------------------------------------- secret retention


@pytest.mark.parametrize(
    ("wrapper_type", "secret_value_raw", "label"),
    [
        (SecretStr, "r9-sub-secret-string", "SecretStr"),
        (SecretBytes, b"r9-sub-secret-bytes", "SecretBytes"),
    ],
)
def test_secret_wrapper_subclasses_are_rejected_terminally(
    wrapper_type: type[SecretStr] | type[SecretBytes],
    secret_value_raw: str | bytes,
    label: str,
) -> None:
    """Secret wrapper subclasses cross the same clean terminal boundary."""
    marker = (
        secret_value_raw.decode()
        if isinstance(secret_value_raw, bytes)
        else secret_value_raw
    )

    class _SubSecret(wrapper_type):  # type: ignore[misc,valid-type]
        pass

    wrapper = _SubSecret(secret_value_raw)
    serializer = JSONSerializer()
    payloads = [
        wrapper,
        {"nested": [wrapper]},
        {wrapper: "value"},
        {"nested": {wrapper: "value"}},
    ]
    for payload in payloads:
        with pytest.raises(TypeError) as exc_info:
            serializer.serialize(payload)
        error = exc_info.value
        assert str(error).startswith(f"{label} values cannot be JSON serialized")
        _assert_clean_error(error, marker)


def test_secret_value_reads_instance_secret_without_hostile_dispatch() -> None:
    """Explicit secret unwrapping bypasses hostile attribute hooks."""
    marker = "r9-secret-value-hostile"
    calls: list[str] = []

    class _HostileSecret(SecretStr):
        def __getattribute__(self, name: str) -> object:
            calls.append(name)
            raise RuntimeError(marker)

    initialized = object.__new__(_HostileSecret)
    object.__setattr__(initialized, "_secret_value", "actual-secret")
    assert secret_value(initialized) == "actual-secret"
    assert calls == []

    uninitialized = object.__new__(_HostileSecret)
    assert secret_value(uninitialized) is None
    assert calls == []


def test_fake_secret_named_container_rejected_before_protocol_dispatch() -> None:
    """A class merely named SecretStr is rejected before container iteration."""
    calls: list[str] = []

    class FakeSecretSet(set[int]):
        def __iter__(self) -> Any:
            calls.append("iter")
            raise RuntimeError("hostile iteration")

    FakeSecretSet.__name__ = "SecretStr"
    fake = FakeSecretSet([1])
    for operation in (
        lambda: _json_default(fake),
        lambda: JSONSerializer().serialize({"value": fake}),
    ):
        with pytest.raises(TypeError, match="SecretStr values cannot be JSON"):
            operation()
    assert calls == []


# --------------------------------------------------------------------------- hostile subclasses


def test_enum_value_ignores_hostile_value_descriptor_and_dict_property() -> None:
    """Enum value extraction reads the member dict without descriptor dispatch."""
    calls: list[str] = []

    class _ValueDescriptor:
        def __get__(self, obj: object, owner: type | None = None) -> object:
            del obj, owner
            calls.append("value-get")
            return "hostile"

        def __set__(self, obj: object, value: object) -> None:
            del obj, value
            calls.append("value-set")
            raise RuntimeError("hostile descriptor")

    class _DescriptorEnum(Enum):
        A = 1

    _DescriptorEnum._value_ = _ValueDescriptor()  # type: ignore[attr-defined]

    class _DictPropertyEnum(Enum):
        A = 1

        @property
        def __dict__(self) -> dict[str, object]:  # type: ignore[override]
            calls.append("dict-property")
            return {"_value_": "hostile"}

    serializer = JSONSerializer()
    assert serializer.serialize(_DescriptorEnum.A) == b"1"
    assert serializer.serialize(_DictPropertyEnum.A) == b"1"
    assert calls == []


def test_hostile_path_without_slots_fails_closed_without_lookup_dispatch() -> None:
    """Path fallback never invokes a hostile ``__getattribute__`` override."""
    marker = "r9-hostile-path-marker"
    calls: list[str] = []

    class _HostilePath(pathlib.Path):
        def __getattribute__(self, name: str) -> object:
            calls.append(name)
            raise RuntimeError(marker)

    hostile = object.__new__(_HostilePath)
    with pytest.raises(TypeError, match="not JSON serializable") as exc_info:
        JSONSerializer().serialize(hostile)
    assert calls == []
    _assert_clean_error(exc_info.value, marker)

    assert JSONSerializer().serialize(pathlib.Path("/tmp/x")) == b'"/tmp/x"'


def test_hostile_container_attribute_lookup_is_never_dispatched() -> None:
    """Base container protocols bypass hostile ``__getattribute__`` hooks."""
    marker = "r9-hostile-container-marker"
    calls: list[str] = []

    class _HostileDict(dict[str, object]):
        def __getattribute__(self, name: str) -> object:
            calls.append(f"dict:{name}")
            raise RuntimeError(marker)

    class _HostileList(list[object]):
        def __getattribute__(self, name: str) -> object:
            calls.append(f"list:{name}")
            raise RuntimeError(marker)

    class _HostileTuple(tuple[object, ...]):
        def __getattribute__(self, name: str) -> object:
            calls.append(f"tuple:{name}")
            raise RuntimeError(marker)

    class _HostileSet(set[int]):
        def __getattribute__(self, name: str) -> object:
            calls.append(f"set:{name}")
            raise RuntimeError(marker)

    payload = {
        "mapping": _HostileDict(a=1),
        "list": _HostileList([2]),
        "tuple": _HostileTuple([3]),
        "set": _HostileSet([4]),
    }
    serializer = JSONSerializer()
    wire = serializer.serialize(payload)
    assert calls == []
    assert serializer.deserialize(wire) == {
        "mapping": {"a": 1},
        "list": [2],
        "tuple": [3],
        "set": [4],
    }


def test_hostile_scalars_and_rich_subclasses_keep_clean_errors() -> None:
    """Rich subclasses are read via base descriptors without hostile hooks."""
    marker = "r9-hostile-rich-marker"
    calls: list[str] = []

    class _HostileBytes(bytes):
        def __getattribute__(self, name: str) -> object:
            calls.append(f"bytes:{name}")
            raise RuntimeError(marker)

    class _HostileByteArray(bytearray):
        def __getattribute__(self, name: str) -> object:
            calls.append(f"bytearray:{name}")
            raise RuntimeError(marker)

    class _HostileDecimal(decimal.Decimal):
        def __getattribute__(self, name: str) -> object:
            calls.append(f"decimal:{name}")
            raise RuntimeError(marker)

    class _HostileUUID(uuid.UUID):
        def __getattribute__(self, name: str) -> object:
            calls.append(f"uuid:{name}")
            raise RuntimeError(marker)

    serializer = JSONSerializer()
    assert serializer.serialize(_HostileBytes(b"abc")) == (
        b'{"__scrapy_extension_json_type__": "bytes", "data": "YWJj"}'
    )
    assert serializer.serialize(_HostileByteArray(b"xyz")) == (
        b'{"__scrapy_extension_json_type__": "bytes", "data": "eHl6"}'
    )
    decimal_value = decimal.Decimal.__new__(_HostileDecimal, "19.99")
    uuid_value = object.__new__(_HostileUUID)
    uuid.UUID.__dict__["int"].__set__(uuid_value, 5)
    assert serializer.serialize(decimal_value) == b'"19.99"'
    assert serializer.serialize(uuid_value) == (
        b'"00000000-0000-0000-0000-000000000005"'
    )
    assert calls == []


# --------------------------------------------------------------------------- diagnostics / decode


def test_non_finite_deserialization_error_is_fixed_text_without_token_echo() -> None:
    """Non-finite numbers use fixed text and never retain the raw token."""
    serializer = JSONSerializer()
    huge_exponent = b"1e" + b"9" * 20_000
    wires = [
        b'{"a": 1e309}',
        b'{"a": ' + huge_exponent + b"}",
        b'{"a": NaN}',
        b'{"a": Infinity}',
        b'{"a": -Infinity}',
    ]
    for wire in wires:
        with pytest.raises(ValueError) as exc_info:
            serializer.deserialize(wire)
        error = exc_info.value
        assert type(error) is ValueError
        assert error.args == ("JSON numbers must be finite",)
        assert str(error) == "JSON numbers must be finite"
        assert "999" not in str(error)
        assert error.__cause__ is None
        assert error.__context__ is None


def test_rich_round_trip_and_marker_escape_still_work_after_fast_path() -> None:
    """Fast path does not disturb rich types or marker-shaped caller data."""
    serializer = JSONSerializer()
    payload = {
        "blob": b"\x00\xff",
        "when": datetime(2026, 1, 2, 3, 4, 5),
        "day": date(2026, 1, 2),
        "legacy": {"__b64__": "YWJj"},
        "typed": {"__scrapy_extension_json_type__": "date", "data": "2026-01-02"},
    }
    wire = serializer.serialize(payload)
    restored = serializer.deserialize(wire)
    assert restored == payload
    assert serializer.serialize(restored) == wire
