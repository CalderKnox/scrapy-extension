"""Safe inspection primitives for untrusted SDK reply objects."""

from __future__ import annotations

from typing import Any

__all__ = ["is_mapping_like", "mapping_get", "safe_issubclass"]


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
