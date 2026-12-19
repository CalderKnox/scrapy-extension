r"""The escaped recursive JSON codec for queue/storage payloads.

P3-2 (R144): this codec is a cohesive seam of ``backends/base.py`` — the
bytes/datetime/date markers, the escaped-dict collision guards, the
SecretStr terminal rejection, ``Serializer``, ``secret_value``, and
``JSONSerializer`` move together so the backend-interface module carries
only interfaces. ``backends.base`` re-exports the public names.

Wire contract summary (unchanged by the move):

- ``datetime`` / ``date`` / ``bytes`` round-trip through escaped tagged
  markers; caller-owned dicts shaped like a marker are escaped, never
  retyped (the legacy ``__b64__`` marker is still READ for rolling
  upgrades but no longer written).
- SecretStr / SecretBytes are terminal ``TypeError``\ s — secrets reach
  persistent stores only through explicit caller unwrapping.
"""

from __future__ import annotations

import base64
import binascii
import json
import math
import uuid
from collections.abc import Mapping
from datetime import date, datetime
from decimal import Decimal
from enum import Enum
from pathlib import Path, PurePath, PurePosixPath, PureWindowsPath
from typing import Any, NoReturn, Protocol, cast

from pydantic import SecretBytes, SecretStr

#: Legacy bytes marker retained for reading payloads written before the escaped
#: codec. New writes use ``_CODEC_TAG`` and escape marker-shaped user dicts.
_BYTES_TAG = "__b64__"

# New bytes markers are escaped before JSON encoding so caller-owned dictionaries
# can use any key/value shape without being retyped during deserialize.
_CODEC_TAG = "__scrapy_extension_json_type__"
_CODEC_DATA = "data"
_CODEC_BYTES = "bytes"
_CODEC_DICT = "dict"
_CODEC_DATETIME = "datetime"
_CODEC_DATE = "date"

_TYPE_NAME_DESCRIPTOR = type.__dict__["__name__"]
_TYPE_DICT_DESCRIPTOR = type.__dict__["__dict__"]
_TYPE_MRO_DESCRIPTOR = type.__dict__["__mro__"]
_GETSET_DESCRIPTOR_TYPE = type(_TYPE_NAME_DESCRIPTOR)
#: Explicit nesting ceiling so serialization/deserialization behavior does not
#: depend on the interpreter's C-stack or Python recursion limits (CPython
#: 3.12+ removed the effective limit from the C JSON scanner).
_MAX_JSON_NESTING_DEPTH = 900
_MISSING = object()


def _safe_type_name(obj_type: type) -> str:
    """Read a class name without dispatching hostile metaclass hooks."""
    try:
        name = _TYPE_NAME_DESCRIPTOR.__get__(obj_type, type(obj_type))
    except BaseException:
        return "object"
    return name if type(name) is str else "object"


def _class_mro(obj_type: type) -> tuple[type, ...] | None:
    """Read a class MRO without dispatching hostile metaclass hooks."""
    try:
        mro = _TYPE_MRO_DESCRIPTOR.__get__(obj_type, type(obj_type))
    except BaseException:
        return None
    if type(mro) is not tuple:
        return None
    if not all(type(base) is type or issubclass(type(base), type) for base in mro):
        return None
    return cast("tuple[type, ...]", mro)


def _class_dict(obj_type: type) -> Mapping[str, object] | None:
    """Read a class mappingproxy without dispatching hostile metaclass hooks."""
    try:
        result = _TYPE_DICT_DESCRIPTOR.__get__(obj_type, type(obj_type))
    except BaseException:
        return None
    if type(result) is type(type.__dict__):
        return cast("Mapping[str, object]", result)
    return None


def _secret_wrapper_name(obj_type: type) -> str | None:
    """Return the public wrapper label for SecretStr/SecretBytes (sub)classes.

    Exact historical name matches stay supported for duck-typed stand-ins.
    Subclasses of the real pydantic wrappers cross the same terminal boundary
    even when they rename themselves.
    """
    type_name = _safe_type_name(obj_type)
    if type_name == "SecretStr" or type_name == "SecretBytes":
        return type_name
    try:
        if issubclass(obj_type, SecretStr):
            return "SecretStr"
        if issubclass(obj_type, SecretBytes):
            return "SecretBytes"
    except BaseException:
        return None
    return None


def _safe_instance_dict(value: object, obj_type: type) -> dict[object, object] | None:
    """Read an instance ``__dict__`` without dispatching class descriptors."""
    mro = _class_mro(obj_type)
    if mro is None:
        return None
    for base in mro:
        base_dict = _class_dict(base)
        if base_dict is None:
            continue
        descriptor = base_dict.get("__dict__", _MISSING)
        if descriptor is _MISSING or type(descriptor) is not _GETSET_DESCRIPTOR_TYPE:
            continue
        try:
            instance_dict = cast(Any, descriptor).__get__(value, obj_type)
        except BaseException:
            return None
        if type(instance_dict) is dict:
            return cast("dict[object, object]", instance_dict)
        return None
    return None


def _enum_instance_value(value: object, obj_type: type) -> object:
    """Read an Enum member's ``_value_`` without invoking class descriptors."""
    instance_dict = _safe_instance_dict(value, obj_type)
    if instance_dict is None:
        return _MISSING
    return dict.get(instance_dict, "_value_", _MISSING)


def _raw_bytes(value: object) -> bytes:
    """Copy bytes/bytearray content without invoking subclass protocol hooks."""
    value_type = type(value)
    if value_type is bytes:
        return cast(bytes, value)
    if value_type is bytearray:
        return bytes(cast(bytearray, value))
    if issubclass(value_type, bytes):
        return bytes.__bytes__(cast(bytes, value))
    if issubclass(value_type, bytearray):
        # Base slicing returns an exact bytearray, bypassing hostile
        # ``__getitem__``/``__bytes__``/``__iter__`` overrides.
        segment = bytearray.__getitem__(cast(bytearray, value), slice(None))
        if type(segment) is bytearray:
            return bytes(segment)
    raise TypeError("Unsupported bytes value")


def _datetime_text(value: object) -> str | None:
    try:
        text = datetime.isoformat(cast(datetime, value))
    except BaseException:
        return None
    return text if type(text) is str else None


def _date_text(value: object) -> str | None:
    try:
        text = date.isoformat(cast(date, value))
    except BaseException:
        return None
    return text if type(text) is str else None


def _enum_value(value: object) -> object:
    return _enum_instance_value(value, type(value))


def _uuid_text(value: object) -> str | None:
    descriptor = uuid.UUID.__dict__.get("int")
    if descriptor is None:
        try:
            candidate = uuid.UUID.__str__(cast(uuid.UUID, value))
        except BaseException:
            return None
        return candidate if type(candidate) is str else None
    try:
        raw_int = descriptor.__get__(value, uuid.UUID)
    except BaseException:
        return None
    if type(raw_int) is not int or not 0 <= raw_int < 1 << 128:
        return None
    hex_value = f"{raw_int:032x}"
    return (
        f"{hex_value[:8]}-{hex_value[8:12]}-{hex_value[12:16]}-"
        f"{hex_value[16:20]}-{hex_value[20:]}"
    )


def _path_subclass_overrides_lookup(obj_type: type) -> bool:
    """Whether a Path subclass intercepts attribute lookup used by ``__str__``."""
    if obj_type is PurePath:
        return False
    mro = _class_mro(obj_type)
    if mro is None:
        return True
    base_str_descriptor = PurePath.__dict__.get("_str")
    for base in mro:
        if base is PurePath:
            break
        base_dict = _class_dict(base)
        if base_dict is None:
            return True
        if "__getattribute__" in base_dict or "__getattr__" in base_dict:
            return True
        descriptor = base_dict.get("_str", _MISSING)
        if descriptor is not _MISSING and descriptor is not base_str_descriptor:
            return True
    return False


def _path_text(value: object) -> str | None:
    obj_type = type(value)
    cached = PurePath.__dict__.get("_str")
    if cached is not None:
        try:
            text_value = cached.__get__(value, PurePath)
        except BaseException:
            text_value = None
        if type(text_value) is str:
            return text_value
    pure_path_dict = PurePath.__dict__
    tail_name = "_parts" if "_parts" in pure_path_dict else "_tail_cached"
    try:
        drv = pure_path_dict["_drv"].__get__(value, PurePath)
        root = pure_path_dict["_root"].__get__(value, PurePath)
        tail = pure_path_dict[tail_name].__get__(value, PurePath)
    except BaseException:
        drv = root = tail = None
    if (
        type(drv) is str
        and type(root) is str
        and type(tail) is list
        and all(type(part) is str for part in tail)
    ):
        try:
            is_windows = issubclass(obj_type, PureWindowsPath)
        except BaseException:
            is_windows = False
        base_type = PureWindowsPath if is_windows else PurePosixPath
        try:
            formatter = getattr(base_type, "_format_parsed_parts")
            computed = formatter(drv, root, tail)
        except BaseException:
            computed = None
        if type(computed) is str:
            return computed
    if _path_subclass_overrides_lookup(obj_type):
        return None
    try:
        computed = PurePath.__str__(cast(PurePath, value))
    except BaseException:
        return None
    return computed if type(computed) is str else None


def _raise_unsupported_json_type(obj_type: type) -> NoReturn:
    type_name = _safe_type_name(obj_type)
    raise TypeError(
        f"Object of type {type_name} is not JSON serializable. "
        f"Pre-serialize {type_name} instances before pushing to the queue, "
        f"or extend scrapy_extension.backends.base._json_default."
    )


def _raise_non_string_key(type_name: str) -> NoReturn:
    raise TypeError(f"JSON object keys must be strings, got {type_name}")


class _SecretWrapperSerializationRejected(Exception):
    """Internal signal whose fields contain only a non-sensitive wrapper name."""

    def __init__(self, wrapper_name: str) -> None:
        super().__init__(wrapper_name)
        self.wrapper_name = wrapper_name


def _raise_terminal_secret_serialization_error(wrapper_name: str) -> NoReturn:
    """Raise the public error after all secret-bearing codec frames have unwound."""
    raise TypeError(
        f"{wrapper_name} values cannot be JSON serialized; explicitly encrypt or "
        "unwrap only after accepting persistence risk."
    ) from None


def _raise_terminal_serialization_error(
    error_type: type[BaseException], message: str
) -> NoReturn:
    """Raise a static codec failure after the payload-bearing frames unwind."""
    raise error_type(message) from None


def _raise_terminal_deserialize_error(
    kind: str,
    message: str,
    *,
    json_message: str,
    pos: int,
    lineno: int,
    colno: int,
) -> NoReturn:
    """Raise a payload-free deserialization error at a clean boundary."""
    if kind == "decode":
        error = json.JSONDecodeError(json_message, "", 0)
        error.args = (message,)
        error.pos = pos
        error.lineno = lineno
        error.colno = colno
        raise error from None
    if kind == "unicode":
        raise UnicodeDecodeError(
            "utf-8", b"\x00", 0, 1, "invalid UTF-8 input"
        ) from None
    raise ValueError(message) from None


def _json_default(obj: object) -> object:
    """JSON default handler for types Scrapy request dicts commonly contain.

    Handles the types that appear in real-world ``request.meta``:
    - ``datetime`` / ``date`` → tagged ISO 8601 marker (round-trips to the same
      type via ``fromisoformat``; the marker is escaped like the bytes marker so
      caller-owned dicts of the same shape survive untouched)
    - ``bytes`` / ``bytearray`` → tagged base64 marker (the recursive codec
      handles these before this fallback in normal ``JSONSerializer`` use)
    - ``Decimal`` → ``str`` for finite values (preserves exact decimal representation,
      avoids float drift); non-finite (``NaN``/``Infinity``) raises ``ValueError``,
      mirroring the float ``allow_nan=False`` guard
    - ``UUID`` → ``str`` (canonical hex form)
    - ``set`` / ``frozenset`` → ``list`` (JSON has no set type; order undefined)
    - ``Enum`` → ``.value`` (preserves the enum's declared value, not the member)
    - ``pathlib.Path`` → ``str`` (preserves the path representation)

    Everything else raises ``TypeError`` — surfacing the caller's bug rather
    than silently ``str()``-ing it (which produced ``"b'x'"`` for bytes and
    lost the original value).

    Args:
        obj: The non-JSON-native object to convert.

    Returns:
        A JSON-native representation (str, list, int, etc.).

    Raises:
        TypeError: If the object's type isn't handled.
    """
    obj_type = type(obj)
    wrapper_name = _secret_wrapper_name(obj_type)
    if wrapper_name is not None:
        del obj
        _raise_terminal_secret_serialization_error(wrapper_name)
    raw: Any = obj
    if issubclass(obj_type, datetime):
        text = _datetime_text(raw)
        if text is not None:
            return {
                _CODEC_TAG: _CODEC_DATETIME,
                _CODEC_DATA: text,
            }
        del obj, raw
        _raise_unsupported_json_type(obj_type)
    if issubclass(obj_type, date):
        text = _date_text(raw)
        if text is not None:
            return {
                _CODEC_TAG: _CODEC_DATE,
                _CODEC_DATA: text,
            }
        del obj, raw
        _raise_unsupported_json_type(obj_type)
    if issubclass(obj_type, (bytes, bytearray)):
        return {
            _CODEC_TAG: _CODEC_BYTES,
            _CODEC_DATA: base64.b64encode(_raw_bytes(raw)).decode("ascii"),
        }
    if issubclass(obj_type, Decimal):
        try:
            finite = Decimal.is_finite(raw)
            text_value = Decimal.__str__(raw)
        except BaseException:
            finite = None
            text_value = None
        if type(finite) is bool:
            if not finite:
                message = "Cannot serialize non-finite Decimal"
                del obj, raw
                raise ValueError(message)
            if type(text_value) is str:
                return text_value
    if issubclass(obj_type, uuid.UUID):
        text = _uuid_text(raw)
        if text is not None:
            return text
    if issubclass(obj_type, (set, frozenset)):
        iterator = (
            set.__iter__(raw) if issubclass(obj_type, set) else frozenset.__iter__(raw)
        )
        return list(iterator)
    if issubclass(obj_type, Enum):
        enum_value = _enum_value(raw)
        if enum_value is not _MISSING:
            return enum_value
    if issubclass(obj_type, Path):
        text = _path_text(raw)
        if text is not None:
            return text
    del obj, raw
    _raise_unsupported_json_type(obj_type)


def _decode_bytes_tag(obj: object) -> object:
    """Decode the legacy ``{"__b64__": ...}`` bytes marker when valid.

    New writes use the escaped recursive codec. It wraps a caller-owned dict with
    this exact shape, so new serialize → deserialize round trips cannot collide;
    the legacy decoder remains solely for rolling-upgrade compatibility.

    Args:
        obj: A decoded JSON value.

    Returns:
        ``bytes`` for a tagged marker dict; the original dict otherwise.
    """
    raw: Any = obj
    if issubclass(type(obj), dict) and len(raw) == 1:
        value = dict.get(raw, _BYTES_TAG)
        if isinstance(value, str):
            try:
                return base64.b64decode(value, validate=True)
            except (binascii.Error, ValueError):
                # A legitimately-stored dict shaped like {"__b64__": "<non-base64>"}
                # (a spider's own meta key, or a truncated/corrupt value) must NOT
                # crash the entire request deserialize (#31). Fall through: the dict
                # is returned unchanged so the value surfaces as a plain str instead
                # of dropping the whole pop.
                pass
    return obj


def _looks_like_codec_marker(obj: dict[str, object]) -> bool:
    """Whether a caller-owned dict would collide with a supported wire marker."""
    if len(obj) == 1 and isinstance(obj.get(_BYTES_TAG), str):
        return True
    return (
        len(obj) == 2
        and obj.get(_CODEC_TAG)
        # R57: tuple (not set) membership so an UNHASHABLE tag value (list/dict)
        # returns False instead of raising TypeError -- mirrors the decode-side
        # ``== _CODEC_*`` checks and restores encode/decode symmetry for the
        # escape contract.
        in (_CODEC_BYTES, _CODEC_DICT, _CODEC_DATETIME, _CODEC_DATE)
        and _CODEC_DATA in obj
    )


def _encode_dict_key(key: object) -> str:
    """Validate and normalize one non-exact-string mapping key."""
    key_type = type(key)
    wrapper_name = _secret_wrapper_name(key_type)
    if wrapper_name is not None:
        raise _SecretWrapperSerializationRejected(wrapper_name)
    if not issubclass(key_type, str):
        key_type_name = _safe_type_name(key_type)
        del key
        _raise_non_string_key(key_type_name)
    return str.__str__(cast(str, key))


def _is_plain_json_value(obj: object, active: set[int]) -> bool:
    """Whether ``obj`` is an unchanged JSON-native tree.

    Mirrors the fast exact-type dispatch in ``_encode_json_value`` and the
    same cycle/non-finite/marker-escape guards. A ``True`` result means
    ``json.dumps`` can consume the caller's tree directly without cloning any
    containers. Any node that requires rewriting returns ``False`` promptly so
    the recursive encoder can perform the transformation.
    """
    obj_type = type(obj)
    if obj_type is str or obj_type is int or obj_type is bool or obj is None:
        return True
    if obj_type is float:
        if not math.isfinite(cast(float, obj)):
            del obj
            raise ValueError("JSON numbers must be finite")
        return True
    if obj_type is list or obj_type is tuple:
        items = cast("list[object] | tuple[object, ...]", obj)
        node_id = id(obj)
        if node_id in active:
            raise ValueError("Circular reference detected")
        active.add(node_id)
        try:
            for value in items:
                if not _is_plain_json_value(value, active):
                    return False
            return True
        finally:
            active.remove(node_id)
    if obj_type is dict:
        mapping = cast("dict[object, object]", obj)
        node_id = id(obj)
        if node_id in active:
            raise ValueError("Circular reference detected")
        active.add(node_id)
        try:
            for key, value in dict.items(mapping):
                if type(key) is not str:
                    return False
                if not _is_plain_json_value(value, active):
                    return False
            if len(mapping) <= 2 and _looks_like_codec_marker(
                cast("dict[str, object]", obj)
            ):
                return False
            return True
        finally:
            active.remove(node_id)
    return False


def _is_plain_json_payload(obj: object) -> bool:
    """Return whether ``serialize`` can pass ``obj`` straight to ``json.dumps``."""
    return _is_plain_json_value(obj, set())


def _encode_json_value(obj: object, _active: set[int] | None = None) -> object:
    """Recursively encode rich types (bytes/datetime/date), escaping marker-shaped dicts.

    Exact built-in JSON-native types take a fast path that avoids subclass
    dispatch on every node; subclasses and rich types keep the historical slow
    path (including hostile protocol handling and secret-wrapper rejection).
    Exact plain containers are returned unchanged when every child is
    unchanged, so mixed payloads share untouched subtrees instead of cloning
    the whole tree. ``_active`` tracks the current container path so cyclic
    structures raise the standard ``json.dumps`` ``ValueError`` instead of
    recursing until the interpreter recursion limit, while shared (DAG)
    references remain valid.
    """
    obj_type = type(obj)
    if obj_type is str:
        return obj
    if obj_type is int or obj_type is bool or obj is None:
        return obj
    if obj_type is float:
        numeric_value = cast(float, obj)
        if not math.isfinite(numeric_value):
            del obj, numeric_value
            raise ValueError("JSON numbers must be finite")
        return obj
    if obj_type is bytes or obj_type is bytearray:
        return {
            _CODEC_TAG: _CODEC_BYTES,
            _CODEC_DATA: base64.b64encode(bytes(cast(bytes | bytearray, obj))).decode(
                "ascii"
            ),
        }
    if obj_type is datetime:
        text = _datetime_text(obj)
        if text is None:
            del obj
            _raise_unsupported_json_type(obj_type)
        return {
            _CODEC_TAG: _CODEC_DATETIME,
            _CODEC_DATA: text,
        }
    if obj_type is date:
        text = _date_text(obj)
        if text is None:
            del obj
            _raise_unsupported_json_type(obj_type)
        return {
            _CODEC_TAG: _CODEC_DATE,
            _CODEC_DATA: text,
        }
    if _active is None:
        _active = set()
    if obj_type is list or obj_type is tuple:
        node_id = id(obj)
        if node_id in _active:
            raise ValueError("Circular reference detected")
        _active.add(node_id)
        try:
            items: Any = obj
            encoded_items: list[object] | None = None
            for index, value in enumerate(items):
                encoded_value = _encode_json_value(value, _active)
                if encoded_items is not None:
                    encoded_items.append(encoded_value)
                elif encoded_value is not value:
                    encoded_items = list(items[:index])
                    encoded_items.append(encoded_value)
            if encoded_items is not None:
                return encoded_items
            return obj
        finally:
            _active.remove(node_id)
    if obj_type is dict:
        mapping = cast("dict[object, object]", obj)
        node_id = id(obj)
        if node_id in _active:
            raise ValueError("Circular reference detected")
        _active.add(node_id)
        try:
            encoded: dict[str, object] | None = None
            for index, (key, value) in enumerate(dict.items(mapping)):
                if type(key) is str:
                    normalized_key: str = key
                    key_changed = False
                else:
                    normalized_key = _encode_dict_key(key)
                    key_changed = True
                encoded_value = _encode_json_value(value, _active)
                value_changed = encoded_value is not value
                if encoded is None:
                    if key_changed or value_changed:
                        encoded = {}
                        for prefix_index, (prior_key, prior_value) in enumerate(
                            dict.items(mapping)
                        ):
                            if prefix_index == index:
                                break
                            encoded[cast(str, prior_key)] = prior_value
                        if normalized_key in encoded:
                            del encoded, encoded_value
                            raise ValueError("Duplicate JSON object key")
                        encoded[normalized_key] = encoded_value
                else:
                    if normalized_key in encoded:
                        del encoded, encoded_value
                        raise ValueError("Duplicate JSON object key")
                    encoded[normalized_key] = encoded_value
            if encoded is None:
                plain_dict = cast("dict[str, object]", obj)
                if len(plain_dict) <= 2 and _looks_like_codec_marker(plain_dict):
                    return {
                        _CODEC_TAG: _CODEC_DICT,
                        _CODEC_DATA: list(mapping.items()),
                    }
                return obj
            if len(encoded) <= 2 and _looks_like_codec_marker(encoded):
                return {
                    _CODEC_TAG: _CODEC_DICT,
                    _CODEC_DATA: list(encoded.items()),
                }
            return encoded
        finally:
            _active.remove(node_id)
    return _encode_json_value_slow(obj, _active)


def _encode_json_value_slow(obj: object, _active: set[int]) -> object:
    """Encode subclasses and rich types that need historical dispatch order."""
    obj_type = type(obj)
    raw: Any = obj
    wrapper_name = _secret_wrapper_name(obj_type)
    if wrapper_name is not None:
        raise _SecretWrapperSerializationRejected(wrapper_name)
    if issubclass(obj_type, (bytes, bytearray)):
        return {
            _CODEC_TAG: _CODEC_BYTES,
            _CODEC_DATA: base64.b64encode(_raw_bytes(raw)).decode("ascii"),
        }
    if issubclass(obj_type, datetime):
        text = _datetime_text(raw)
        if text is None:
            del obj, raw
            _raise_unsupported_json_type(obj_type)
        return {
            _CODEC_TAG: _CODEC_DATETIME,
            _CODEC_DATA: text,
        }
    if issubclass(obj_type, date):
        text = _date_text(raw)
        if text is None:
            del obj, raw
            _raise_unsupported_json_type(obj_type)
        return {
            _CODEC_TAG: _CODEC_DATE,
            _CODEC_DATA: text,
        }
    if issubclass(obj_type, dict):
        node_id = id(obj)
        if node_id in _active:
            raise ValueError("Circular reference detected")
        _active.add(node_id)
        try:
            encoded: dict[str, object] = {}
            for key, value in dict.items(cast(dict[object, object], raw)):
                normalized_key = key if type(key) is str else _encode_dict_key(key)
                encoded_value = _encode_json_value(value, _active)
                if normalized_key in encoded:
                    del encoded, encoded_value
                    raise ValueError("Duplicate JSON object key")
                encoded[cast(str, normalized_key)] = encoded_value
            if _looks_like_codec_marker(encoded):
                return {
                    _CODEC_TAG: _CODEC_DICT,
                    _CODEC_DATA: list(encoded.items()),
                }
            return encoded
        finally:
            _active.remove(node_id)
    if issubclass(obj_type, (list, tuple)):
        node_id = id(obj)
        if node_id in _active:
            raise ValueError("Circular reference detected")
        _active.add(node_id)
        try:
            items: Any = raw
            return [
                _encode_json_value(value, _active)
                for value in (
                    list.__iter__(items)
                    if issubclass(obj_type, list)
                    else tuple.__iter__(items)
                )
            ]
        finally:
            _active.remove(node_id)
    if issubclass(obj_type, float):
        numeric_value = float.__float__(raw)
        if not math.isfinite(numeric_value):
            del obj, raw, numeric_value
            raise ValueError("JSON numbers must be finite")
        return numeric_value
    if obj is None:
        return None
    if issubclass(obj_type, str):
        return str.__str__(raw)
    if issubclass(obj_type, bool):
        return bool(raw)
    if issubclass(obj_type, int):
        return int.__int__(raw)
    node_id = id(obj)
    if node_id in _active:
        raise ValueError("Circular reference detected")
    _active.add(node_id)
    try:
        return _encode_json_value(_json_default(obj), _active)
    finally:
        _active.remove(node_id)


def _decode_marker_dict(obj: dict[str, object]) -> object:
    """Decode one marker-shaped dict; return it unchanged when it is not one.

    Children are already decoded when this runs — ``json.loads`` parses
    depth-first, so by the time an object's pairs reach the hook (or, in the
    legacy two-pass form, by the time a parent dict is revisited) every
    nested value has been through this logic already. Marker decode failures
    (bad base64, bad ISO strings) deliberately fall through to the plain
    dict, matching the historical contract for corrupt-but-recoverable
    values.
    """
    length = len(obj)
    if length == 1:
        return _decode_bytes_tag(obj)
    if length != 2:
        return obj
    data_value: object = obj.get(_CODEC_DATA)
    tag: object = obj.get(_CODEC_TAG)
    if tag == _CODEC_DICT and isinstance(data_value, list):
        items: list[object] = data_value
        if all(
            isinstance(pair, list) and len(pair) == 2 and isinstance(pair[0], str)
            for pair in items
        ):
            decoded: dict[str, object] = {}
            for item in items:
                pair = cast("list[str]", item)
                if pair[0] in decoded:
                    raise ValueError("Duplicate escaped JSON object key")
                decoded[pair[0]] = pair[1]
            return decoded

    if isinstance(data_value, str):
        if tag == _CODEC_BYTES:
            try:
                return base64.b64decode(data_value, validate=True)
            except (binascii.Error, ValueError):
                pass
        elif tag == _CODEC_DATETIME:
            try:
                return datetime.fromisoformat(data_value)
            except ValueError:
                pass
        elif tag == _CODEC_DATE:
            try:
                return date.fromisoformat(data_value)
            except ValueError:
                pass

    return obj


def _reject_excessive_json_nesting(text: str) -> None:
    """Reject payloads deeper than the fixed nesting ceiling in linear time.

    CPython 3.11's C JSON scanner hit ``RecursionError`` near the interpreter
    recursion limit, while 3.12+ allows far deeper structures before failing.
    A version-independent scan keeps the ``"nesting is too deep"`` contract
    deterministic and avoids consuming C stack before ``json.loads`` runs.
    """
    depth = 0
    in_string = False
    escaped = False
    for character in text:
        if in_string:
            if escaped:
                escaped = False
            elif character == "\\":
                escaped = True
            elif character == '"':
                in_string = False
            continue
        if character == '"':
            in_string = True
        elif character == "[" or character == "{":
            depth += 1
            if depth > _MAX_JSON_NESTING_DEPTH:
                raise ValueError("JSON payload nesting is too deep")
        elif character == "]" or character == "}":
            if depth:
                depth -= 1


def _reject_non_finite_json_constant(value: str) -> object:
    """Reject Python's non-standard NaN/Infinity JSON extensions."""
    del value
    raise ValueError("JSON numbers must be finite")


def _parse_finite_json_float(value: str) -> float:
    """Parse a JSON float and reject exponent overflow to infinity.

    ``json.loads`` only invokes ``parse_constant`` for the non-standard literal
    spellings ``NaN`` and ``Infinity``.  A standards-compliant number such as
    ``1e309`` can still overflow Python's ``float`` conversion to ``inf``;
    validate the converted value here so all decoded numbers remain finite.
    """
    parsed = float(value)
    if not math.isfinite(parsed):
        del value, parsed
        raise ValueError("JSON numbers must be finite")
    return parsed


def _json_object_from_pairs(pairs: list[tuple[str, object]]) -> object:
    """Build one JSON object, decode markers, and reject duplicate names.

    Single pass (P1-5): the historical form built plain dicts here and
    re-walked the finished tree in ``_decode_json_value``. Because
    ``json.loads`` parses depth-first, every nested value is already decoded
    by the time its containing object's pairs arrive — so the marker decode
    folds into this hook and the second tree walk disappears. Duplicate
    member names are rejected while building, preserving the ambiguity
    contract; escaped-dict duplicates are rejected in ``_decode_marker_dict``.
    """
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate JSON object key")
        result[key] = value
    return _decode_marker_dict(result)


def secret_value(s: SecretStr | str | None) -> str | None:
    """Extract the raw string from a SecretStr (or pass through plain str).

    Bundled settings wrap post-construction string assignments immediately.
    Plain strings remain supported here for direct backend/plugin compatibility;
    this helper is not an assignment-validation or redaction boundary.

    Args:
        s: A SecretStr, compatibility plain string, or None.

    Returns:
        The secret's raw string value, or None.
    """
    if s is None:
        return None
    raw: object = s
    s_type = type(raw)
    if issubclass(s_type, SecretStr):
        instance_dict = _safe_instance_dict(raw, s_type)
        if instance_dict is None:
            return None
        candidate = dict.get(instance_dict, "_secret_value", _MISSING)
        if candidate is _MISSING:
            return None
        return cast("str | None", candidate)
    if s_type is str:
        return cast(str, raw)
    if issubclass(s_type, str):
        return cast("str | None", str.__str__(cast(str, raw)))
    return cast("str | None", raw)


class Serializer(Protocol):
    """Protocol for serializers.

    Any class implementing this protocol can be used for serializing
    and deserializing data for backend storage.
    """

    def serialize(self, obj: object) -> bytes:
        """Serialize an object to bytes.

        Args:
            obj: The object to serialize.

        Returns:
            The serialized bytes.
        """
        ...

    def deserialize(self, data: bytes) -> object:
        """Deserialize bytes to an object.

        Args:
            data: The bytes to deserialize.

        Returns:
            The deserialized object.
        """
        ...


class JSONSerializer:
    """JSON serializer implementation.

    Uses Python's json module for serialization. Suitable for
    serializing basic Python types and simple objects.
    """

    def serialize(self, obj: object) -> bytes:
        """Serialize an object to JSON bytes.

        Uses an escaped recursive codec plus ``_json_default`` for common
        non-JSON-native types found in Scrapy request dicts (``datetime`` / ``date``
        and ``bytes`` → tagged ISO / base64 markers that round-trip).
        Truly unexpected types raise TypeError with a clear message — no silent
        ``str()`` coercion.

        Args:
            obj: The object to serialize.

        Returns:
            JSON-encoded bytes.

        Raises:
            TypeError: If the object contains types not handled by _json_default.
        """
        failure_type: type[BaseException] | None = None
        failure_message = ""
        wrapper_name: str | None = None
        encoded: object = None
        wire: bytes | None = None
        try:
            if _is_plain_json_payload(obj):
                encoded = obj
            else:
                encoded = _encode_json_value(obj)
            wire = json.dumps(
                encoded,
                default=_json_default,
                allow_nan=False,
            ).encode("utf-8")
        except RecursionError:
            failure_type = ValueError
            failure_message = "JSON payload nesting is too deep"
        except _SecretWrapperSerializationRejected as source_error:
            wrapper_name = source_error.wrapper_name
        except Exception as error:  # noqa: BLE001 - normalize untrusted codec failures
            error_type = type(error)
            if error_type is ValueError or error_type is TypeError:
                failure_type = error_type
                failure_message = str(error)
            else:
                failure_type = TypeError
                failure_message = "Object is not JSON serializable."
        if wrapper_name is not None:
            del self, obj, encoded, wire
            _raise_terminal_secret_serialization_error(wrapper_name)
        if failure_type is not None:
            del self, obj, encoded, wire
            _raise_terminal_serialization_error(failure_type, failure_message)
        assert wire is not None
        return wire

    def deserialize(self, data: bytes) -> object:
        """Deserialize JSON bytes to an object.

        Reverses escaped current bytes markers and legacy ``{"__b64__": ...}``
        markers. Marker-shaped caller dictionaries remain dictionaries. The
        marker decode runs inside ``object_pairs_hook`` (single pass — the
        value tree is decoded as ``json.loads`` builds it).

        Args:
            data: The JSON bytes to deserialize.

        Returns:
            The deserialized object.
        """
        data_type = type(data)
        if not issubclass(data_type, (bytes, bytearray)):
            del self, data
            raise TypeError("JSON input must be bytes or bytearray")
        failure_kind = ""
        failure_message = ""
        json_message = ""
        failure_pos = 0
        failure_lineno = 1
        failure_colno = 1
        result: object = None
        succeeded = False
        raw_bytes: bytes | None = None
        text: str | None = None
        try:
            raw_bytes = _raw_bytes(data)
            text = bytes.decode(raw_bytes, "utf-8")
            _reject_excessive_json_nesting(text)
            result = json.loads(
                text,
                parse_constant=_reject_non_finite_json_constant,
                parse_float=_parse_finite_json_float,
                object_pairs_hook=_json_object_from_pairs,
            )
            succeeded = True
        except RecursionError:
            failure_kind = "value"
            failure_message = "JSON payload nesting is too deep"
        except UnicodeDecodeError:
            failure_kind = "unicode"
        except json.JSONDecodeError as error:
            failure_kind = "decode"
            json_message = error.msg
            failure_pos = error.pos
            failure_lineno = error.lineno
            failure_colno = error.colno
            failure_message = (
                f"{error.msg}: line {error.lineno} column {error.colno} "
                f"(char {error.pos})"
            )
        except Exception as error:  # noqa: BLE001 - normalize codec failures
            error_type = type(error)
            if error_type is ValueError:
                failure_kind = "value"
                failure_message = str(error)
            else:
                failure_kind = "value"
                failure_message = "Invalid JSON payload"
        if not succeeded:
            del self, data, raw_bytes, text, result
            _raise_terminal_deserialize_error(
                failure_kind,
                failure_message,
                json_message=json_message,
                pos=failure_pos,
                lineno=failure_lineno,
                colno=failure_colno,
            )
        return result
