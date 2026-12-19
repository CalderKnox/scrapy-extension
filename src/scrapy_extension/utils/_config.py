"""Strict coercion helpers for Scrapy component settings."""

from __future__ import annotations

import math
import re
from collections.abc import Callable
from functools import wraps
from typing import Any, ParamSpec, TypeVar, cast

from scrapy_extension.exceptions import ConfigurationError

_P = ParamSpec("_P")
_T = TypeVar("_T")
_SAFE_SETTING_NAME = re.compile(r"^[A-Za-z][A-Za-z0-9_]*\Z")
_PUBLIC_EXCEPTION_STATE_DESCRIPTORS = (
    (BaseException.__dict__["__traceback__"], None),
    (BaseException.__dict__["__cause__"], None),
    (BaseException.__dict__["__context__"], None),
    (BaseException.__dict__["__suppress_context__"], True),
)


def _scrub_public_exception_state(error: BaseException) -> None:
    """Clear traceback/chain slots through base descriptors without overrides."""
    for descriptor, value in _PUBLIC_EXCEPTION_STATE_DESCRIPTORS:
        try:
            descriptor.__set__(error, value)
        except BaseException:
            pass


def _clean_error_boundary(function: Callable[_P, _T]) -> Callable[_P, _T]:
    """Re-raise after protected frames and raw inputs have unwound.

    Configuration helpers and validators receive caller-controlled values
    (including credential-shaped settings).  An exception that propagates
    directly out of that implementation frame keeps the frame in its
    traceback, exposing those values to traceback-local inspection.  Catch the
    failure only until the implementation frame exits, drop its traceback and
    exception chain, release the boundary arguments, then raise the same typed
    exception from a clean terminal frame.
    """

    @wraps(function)
    def wrapped(*args: _P.args, **kwargs: _P.kwargs) -> _T:
        caught: BaseException | None = None
        try:
            return function(*args, **kwargs)
        except BaseException as error:
            caught = error
        assert caught is not None
        _scrub_public_exception_state(caught)
        sanitized = caught
        del args
        del kwargs
        del caught
        raise sanitized

    return wrapped


def _is_ascii_decimal(value: str) -> bool:
    """Return whether ``value`` is non-empty ASCII base-10 digits."""
    return bool(value) and value.isascii() and value.isdecimal()


def _is_canonical_unsigned_decimal(value: str) -> bool:
    """Return whether text is canonical, unsigned ASCII base-10 notation."""
    return _is_ascii_decimal(value) and (value == "0" or value[0] != "0")


def _is_canonical_int_text(value: str) -> bool:
    """Return whether text is canonical signed ASCII base-10 notation."""
    if value.startswith("-"):
        digits = value[1:]
        return _is_canonical_unsigned_decimal(digits) and digits != "0"
    return _is_canonical_unsigned_decimal(value)


def _is_canonical_float_text(value: str) -> bool:
    """Return whether text is canonical ASCII decimal notation."""
    if value.startswith("-"):
        value = value[1:]
    if not value:
        return False
    integer, separator, fraction = value.partition(".")
    if not _is_canonical_unsigned_decimal(integer):
        return False
    return not separator or _is_ascii_decimal(fraction)


def _setting_label(setting_name: object) -> str:
    """Return a field label safe to include in a diagnostic.

    Setting names normally come from package constants, but these helpers are
    also part of the programmatic configuration surface.  Never let a caller
    turn a field label into a URI, header, or arbitrary diagnostic payload.
    """
    if type(setting_name) is str and _SAFE_SETTING_NAME.fullmatch(setting_name):
        return setting_name
    return "setting"


def _validated_int_bound(bound: object, label: str, setting_name: str) -> int | None:
    """Return an exact integer bound without invoking hostile comparisons."""
    if bound is None:
        return None
    if type(bound) is not int:
        bound = None
        raise ConfigurationError(
            f"{label} bound must be an integer.",
            setting_name=setting_name,
        )
    return bound


def _validated_float_bound(
    bound: object, label: str, setting_name: str
) -> float | None:
    """Return a finite numeric bound without invoking hostile conversions."""
    if bound is None:
        return None
    if type(bound) is int:
        return cast("float", bound)
    if type(bound) is float and math.isfinite(bound):
        return bound
    bound = None
    raise ConfigurationError(
        f"{label} bound must be a finite number.",
        setting_name=setting_name,
    )


@_clean_error_boundary
def parse_int_setting(
    raw: object,
    setting_name: str,
    *,
    minimum: int | None = None,
    maximum: int | None = None,
) -> int:
    """Parse an integer without accepting bools or truncating floats."""
    label = _setting_label(setting_name)
    try:
        minimum = _validated_int_bound(minimum, label, setting_name)
        maximum = _validated_int_bound(maximum, label, setting_name)
    except BaseException:
        del minimum
        del maximum
        raise
    if type(raw) is int:
        value = raw
    elif type(raw) is str:
        if not _is_canonical_int_text(raw):
            raise ConfigurationError(
                f"{label} must be an integer.",
                setting_name=setting_name,
                setting_value=raw,
            )
        try:
            value = int(raw, 10)
        except (ValueError, OverflowError):
            # Do not chain the conversion exception: it retains the raw input
            # in its message and traceback (notably for credential-shaped text).
            raise ConfigurationError(
                f"{label} must be an integer.",
                setting_name=setting_name,
                setting_value=raw,
            ) from None
    else:
        raise ConfigurationError(
            f"{label} must be an integer.",
            setting_name=setting_name,
            setting_value=raw,
        )
    if minimum is not None and value < minimum:
        raise ConfigurationError(
            f"{label} must be >= {minimum}.",
            setting_name=setting_name,
            setting_value=raw,
        )
    if maximum is not None and value > maximum:
        raise ConfigurationError(
            f"{label} must be <= {maximum}.",
            setting_name=setting_name,
            setting_value=raw,
        )
    return value


@_clean_error_boundary
def parse_float_setting(
    raw: object,
    setting_name: str,
    *,
    minimum: float | None = None,
    maximum: float | None = None,
    minimum_exclusive: bool = False,
    maximum_exclusive: bool = False,
) -> float:
    """Parse a finite float and enforce optional inclusive/exclusive bounds."""
    label = _setting_label(setting_name)
    try:
        minimum = _validated_float_bound(minimum, label, setting_name)
        maximum = _validated_float_bound(maximum, label, setting_name)
    except BaseException:
        del minimum
        del maximum
        raise
    if type(raw) in (int, float):
        try:
            value = float(cast("int | float", raw))
        except (TypeError, ValueError, OverflowError):
            raise ConfigurationError(
                f"{label} must be a finite number.",
                setting_name=setting_name,
                setting_value=raw,
            ) from None
    elif type(raw) is str and _is_canonical_float_text(raw):
        try:
            value = float(raw)
        except (TypeError, ValueError, OverflowError):
            raise ConfigurationError(
                f"{label} must be a finite number.",
                setting_name=setting_name,
                setting_value=raw,
            ) from None
    else:
        raise ConfigurationError(
            f"{label} must be a finite number.",
            setting_name=setting_name,
            setting_value=raw,
        )
    if not math.isfinite(value):
        raise ConfigurationError(
            f"{label} must be finite.",
            setting_name=setting_name,
            setting_value=raw,
        )
    if minimum is not None and (
        value <= minimum if minimum_exclusive else value < minimum
    ):
        operator = ">" if minimum_exclusive else ">="
        raise ConfigurationError(
            f"{label} must be {operator} {minimum}.",
            setting_name=setting_name,
            setting_value=raw,
        )
    if maximum is not None and (
        value >= maximum if maximum_exclusive else value > maximum
    ):
        operator = "<" if maximum_exclusive else "<="
        raise ConfigurationError(
            f"{label} must be {operator} {maximum}.",
            setting_name=setting_name,
            setting_value=raw,
        )
    return value


@_clean_error_boundary
def parse_bool_setting(raw: object, setting_name: str) -> bool:
    """Parse the boolean spellings supported by Scrapy without leaking errors."""
    if type(raw) is bool:
        return raw
    if type(raw) is int and raw in (0, 1):
        return bool(raw)
    if type(raw) is str:
        normalized = raw.lower()
        if normalized in {"1", "true"}:
            return True
        if normalized in {"0", "false"}:
            return False
    raise ConfigurationError(
        f"{_setting_label(setting_name)} must be one of 0/1 or true/false.",
        setting_name=setting_name,
        setting_value=raw,
    )


@_clean_error_boundary
def get_bool_setting(
    settings: Any,
    setting_name: str,
    default: bool = False,
) -> bool:
    """Read a Scrapy boolean setting using the documented strict grammar.

    ``Settings.getbool`` coerces any value accepted by ``int()`` (so ``2``,
    ``-1``, ``1.0`` and whitespace-padded text all become booleans), while its
    case-sensitive spelling check rejects documented ``TRUE`` / ``FALSE``
    inputs. Parse the raw setting value instead so the strict parser owns the
    accepted grammar. ``getbool`` is consulted only when ``get`` returned the
    caller-supplied default, preserving lightweight test doubles that expose
    their configured value through ``getbool`` alone; real Scrapy settings
    agree with the strict parse in that case, and conversion errors from the
    double never override a value the strict parser already accepted.
    """
    raw = settings.get(setting_name, default)
    parsed = parse_bool_setting(raw, setting_name)
    # Identity, not equality: ``0 == False`` and ``1 == True`` would otherwise
    # let a configured integer ``0``/``1`` masquerade as the caller-supplied
    # default and hand authority to ``getbool`` (which may coerce or lie).
    if raw is not default:
        return parsed
    try:
        value = settings.getbool(setting_name, default)
    except (AttributeError, TypeError, ValueError, OverflowError):
        return parsed
    # Some lightweight Settings test doubles leave getbool() as an unconfigured
    # mock. Fall back to the already-validated raw value in that case.
    candidate = value if type(value) in (bool, int, str) else raw
    if candidate is raw:
        return parsed
    try:
        candidate_parsed = parse_bool_setting(candidate, setting_name)
    except ConfigurationError:
        return parsed
    return candidate_parsed
