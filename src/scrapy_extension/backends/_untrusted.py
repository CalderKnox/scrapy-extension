"""Safe inspection primitives for untrusted payloads and SDK replies."""

from __future__ import annotations

from typing import Any, cast

__all__ = ["is_mapping_like", "mapping_get", "raw_bytes", "safe_issubclass"]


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
