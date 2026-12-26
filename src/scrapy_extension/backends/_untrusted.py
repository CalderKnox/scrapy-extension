"""Safe inspection primitives for untrusted payloads and SDK replies."""

from __future__ import annotations

from typing import Any, cast

__all__ = [
    "bounded_bytes",
    "is_mapping_like",
    "mapping_get",
    "raw_bytes",
    "safe_issubclass",
]


def bounded_bytes(value: object, maximum: int) -> bytes | None:
    """Freeze one serialized payload, returning None only if it exceeds the cap."""
    if type(value) is bytes:
        return value if len(value) <= maximum else None
    if issubclass(type(value), bytes):
        if bytes.__len__(cast(bytes, value)) > maximum:
            return None
        return raw_bytes(value)
    if issubclass(type(value), bytearray):
        source = cast(bytearray, value)
        if bytearray.__len__(source) > maximum:
            return None
        # A mutable reply can grow after the check. Bound the copy too, with
        # one extra byte to distinguish growth from an exact fit, never truncate.
        snapshot = bytearray.__getitem__(source, slice(maximum + 1))
        return bytes(snapshot) if len(snapshot) <= maximum else None
    raise TypeError("Unsupported bytes value")


def raw_bytes(value: object) -> bytes:
    """Copy bytes/bytearray contents without calling subclass conversion hooks."""
    value_type = type(value)
    if value_type is bytes:
        return cast(bytes, value)
    if value_type is bytearray:
        return bytes(cast(bytearray, value))
    if issubclass(value_type, bytes):
        return bytes.__bytes__(cast(bytes, value))
    if issubclass(value_type, bytearray):
        # memoryview(value) can call a subclass's __buffer__ on Python 3.12+.
        return bytes(bytearray.copy(cast(bytearray, value)))
    raise TypeError("Unsupported bytes value")


def safe_issubclass(
    value_type: type[object],
    expected: type[object] | tuple[type[object], ...],
) -> bool:
    """Dispatch ``issubclass`` on an actual type without instance hooks."""
    try:
        return issubclass(value_type, expected)
    except Exception:
        return False


def is_mapping_like(value: object) -> bool:
    """Return whether ``value`` is a safe mapping without invoking hooks."""
    value_type = type(value)
    return value_type is dict or safe_issubclass(value_type, dict)


def mapping_get(
    value: object,
    key: str,
    default: object,
    *,
    malformed: object,
) -> Any:
    """Read one key from an untrusted mapping without protocol dispatch.

    Only exact dicts and dict subclasses are accepted. Reading through the
    unbound ``dict.get`` descriptor bypasses subclass overrides and the generic
    ``Mapping`` protocol, so hostile SDK reply objects never run their own
    lookup hooks. A missing key returns ``default``; a non-mapping value or a
    lookup failure returns the caller's ``malformed`` sentinel.
    """
    value_type = type(value)
    if value_type is dict or safe_issubclass(value_type, dict):
        try:
            return dict.get(value, key, default)  # type: ignore[arg-type]
        except Exception:
            return malformed
    return malformed
