"""Backend type identity and policy ceilings — the dependency-free leaf.

P3-1 (R144): ``settings/base.py`` imported ``BackendType`` and
``CIRCUIT_BREAKER_MAX_RESET_TIMEOUT_S`` from ``backends``, executing the
backend package graph during settings import (the settings<->backends
cycle). Types and policy constants shared across the layer boundary live
in this leaf module; ``backends.base`` and ``backends.circuit_breaker``
re-export their former names, so every existing import keeps working.
"""

from __future__ import annotations

import math
import re
from enum import Enum
from typing import Any, cast

from scrapy_extension.exceptions.base import _looks_sensitive_text

__all__ = [
    "CIRCUIT_BREAKER_MAX_RESET_TIMEOUT_S",
    "DYNAMODB_MAX_PARTITION_KEY_BYTES",
    "ELASTICSEARCH_MAX_LOGICAL_NAME_BYTES",
    "KEY_NAME_PATTERN",
    "MEMCACHED_MAX_KEY_BYTES",
    "BackendType",
    "normalize_pop_timeout",
    "validate_item_byte_limit",
    "validate_key_name",
]

_TYPE_NAME_DESCRIPTOR = type.__dict__["__name__"]


def _safe_class_name(cls: object) -> str:
    """Return a class name without dispatching hostile metaclass hooks."""
    try:
        name = _TYPE_NAME_DESCRIPTOR.__get__(cls, type(cls))
    except BaseException:
        return "object"
    return name if type(name) is str else "object"


def _safe_type_name(value: object) -> str:
    """Return the type name of ``value`` without hostile metaclass dispatch."""
    try:
        value_type = type(value)
    except BaseException:
        return "object"
    return _safe_class_name(value_type)


class BackendType(str, Enum):
    """Supported backend types for distributed crawling.

    Attributes:
        REDIS: Redis backend for distributed crawling.
        MONGODB: MongoDB backend for distributed crawling.
        KAFKA: Kafka backend for distributed crawling.
        RABBITMQ: RabbitMQ backend for distributed crawling.
        ELASTICSEARCH: ElasticSearch backend for distributed crawling.
        ROCKETMQ: RocketMQ backend for distributed crawling.
        PULSAR: Pulsar backend for distributed crawling (queue-only).
        MEMCACHED: Memcached backend (StorageBackend — KV with TTL).
        SQS: Amazon SQS backend (queue-only MQ).
        DYNAMODB: DynamoDB backend (StorageBackend — NoSQL KV).
    """

    REDIS = "redis"
    MONGODB = "mongodb"
    KAFKA = "kafka"
    RABBITMQ = "rabbitmq"
    ELASTICSEARCH = "elasticsearch"
    ROCKETMQ = "rocketmq"
    PULSAR = "pulsar"
    MEMCACHED = "memcached"
    SQS = "sqs"
    DYNAMODB = "dynamodb"

    @classmethod
    def _missing_(cls, value: object) -> BackendType | None:
        """Reject unknown values with a descriptive error.

        Round-14 R14-B note: USER-FACING backend-type validation is routed
        through ``Settings._validate_backend_type`` (a ``field_validator``),
        which accepts ANY registry-known 3rd-party string AND raises
        ``ConfigurationError`` (the project's config-error family) for unknown
        values — never pydantic ``ValidationError``. This ``_missing_`` hook
        is a DEFENSIVE backstop for direct ``BackendType(x)`` calls that
        bypass the settings layer (e.g. internal code paths). It keeps the
        conventional ``ValueError`` for low-level callers; operators hitting
        this path through ``Settings`` see ``ConfigurationError`` instead
        (see ``settings/base.py::_validate_backend_type``).

        Args:
            value: The value that did not match any member.

        Raises:
            ValueError: Always — ``_missing_`` must return ``None`` or a
                member; we choose to raise for fail-fast UX.
        """
        message = _invalid_backend_type_message(cls, value)
        value = None
        raise ValueError(message)


def _backend_type_value_repr(value: object) -> str:
    """Render a rejected lookup value without invoking hostile ``__repr__``."""
    value_type = type(value)
    if value_type is str:
        return "<redacted>" if _looks_sensitive_text(value) else repr(value)
    # Use identity checks rather than set membership: ``type(value) in {...}``
    # hashes and compares the class object, dispatching a hostile metaclass's
    # ``__hash__`` / ``__eq__`` before this safe renderer can return "<redacted>".
    if value_type is bool or value_type is int or value_type is float or value is None:
        try:
            return repr(value)
        except Exception:
            # CPython refuses to render integers beyond its configured digit
            # limit; keep the diagnostic static rather than exposing that error.
            return "<redacted>"
    return "<redacted>"


def _invalid_backend_type_message(cls: Any, value: object) -> str:
    """Build the stable invalid-value diagnostic for ``BackendType`` lookups."""
    valid = ", ".join(repr(member.value) for member in cls)
    return (
        f"{_backend_type_value_repr(value)} is not a valid {cls.__name__}. "
        f"Valid values: {valid}."
    )


def _safe_backend_type_new(cls: Any, value: object) -> BackendType:
    """Resolve exact value lookups without CPython Enum's ``value!r`` path.

    ``Enum.__new__`` formats the rejected value with ``repr`` even after
    ``_missing_`` raises, so a caller-defined object could execute code or
    raise an unrelated exception through ``__repr__`` before the redacted
    ``ValueError`` is published.  This replacement keeps the exact same
    member lookup and diagnostic for supported exact strings while rejecting
    all other types with a static redacted error.
    """
    if type(value) is cls:
        return cast(BackendType, value)
    if type(value) is str:
        member = cls._value2member_map_.get(value)
        if member is not None:
            return cast(BackendType, member)
    message = _invalid_backend_type_message(cls, value)
    value = None
    raise ValueError(message)


BackendType.__new__ = _safe_backend_type_new  # type: ignore[method-assign]


# Policy ceiling (reject, not clamp): an OPEN breaker must always be able to
# recover, so the reset timeout is bounded even for pathological configs.
CIRCUIT_BREAKER_MAX_RESET_TIMEOUT_S: float = 3600.0


# P3-6: the key/queue/set-name grammar is a package-wide identity contract
# (P0-1: anchored with ``\Z`` so a trailing newline cannot leak into every
# key-derived physical name). It lives here — dependency-free — so the
# scheduler, dupefilter, pipeline, and snapshot layers validate through the
# public leaf instead of reaching into ``backends.base`` privates.
KEY_NAME_PATTERN = re.compile(r"^[a-zA-Z0-9._:-]+\Z")

# Snapshot manifests must fit the same logical key as a direct storage write.
# Check this before writing any chunks, without importing optional drivers.
DYNAMODB_MAX_PARTITION_KEY_BYTES = 2_048
MEMCACHED_MAX_KEY_BYTES = 250
# Elasticsearch uses logical names in keyword fields (ignore_above: 256).
# The 512-byte document ID ceiling alone would allow unqueryable names.
ELASTICSEARCH_MAX_LOGICAL_NAME_BYTES = 256

_SAFE_DIAGNOSTIC_LABEL = re.compile(r"^[A-Za-z][A-Za-z0-9_.]*\Z")


def _safe_diagnostic_label(value: object, fallback: str) -> str:
    """Keep static field labels out of validation exception injection paths."""
    if type(value) is str and _SAFE_DIAGNOSTIC_LABEL.fullmatch(value):
        return value
    return fallback


def validate_item_byte_limit(limit: object) -> None:
    """Require a resolved byte cap, not a raw setting or a coercible number."""
    if type(limit) is not int or limit < 1:
        limit = None
        raise ValueError("Item byte limit must be a positive integer.")


def validate_key_name(
    name: str,
    field_name: str = "name",
    *,
    max_length: int | None = None,
) -> None:
    """Validate key/queue/set/index names without echoing caller input.

    ``max_length`` optionally bounds the byte length of the logical name for
    backends with a server-side key limit (Memcached: 250 bytes). Length
    limits for other backends stay with their own pre-IO checks (DynamoDB
    partition keys, the snapshot repository's per-backend map) so the
    documented per-backend contracts are unchanged.
    """
    invalid = max_length is not None and (type(max_length) is not int or max_length < 0)
    safe_field_name = _safe_diagnostic_label(field_name, "name")
    try:
        if not invalid and type(name) is not str:
            invalid = True
        elif not invalid:
            invalid = (
                not name
                or KEY_NAME_PATTERN.match(name) is None
                or (max_length is not None and len(name) > max_length)
            )
    finally:
        # Validation failures are frequently translated at a public boundary.
        # Do not retain caller-supplied inputs in this private traceback frame.
        name = ""
        field_name = ""
        max_length = None
    if invalid:
        raise ValueError(
            f"Invalid {safe_field_name}. Only alphanumeric, dots, underscores, "
            "hyphens, and colons allowed."
        )


def normalize_pop_timeout(timeout: float) -> float:
    """Return a finite, non-negative queue pop timeout.

    ``NaN`` and ``inf`` never expire a monotonic deadline, so a blocking pop
    waits forever. Bools are rejected because ``True`` is an ``int`` and would
    otherwise wait one second. Call this before any backend I/O so the
    ``ValueError`` stays outside the queue error boundary.
    """
    # Identity checks avoid dispatching a hostile metaclass' ``__eq__`` via
    # tuple membership while still rejecting ``bool`` and every subclass.
    timeout_type = type(timeout)
    if timeout_type is not int and timeout_type is not float:
        raise ValueError("timeout must be a finite non-negative number")
    try:
        normalized = float(timeout)
    except (OverflowError, TypeError, ValueError):
        raise ValueError("timeout must be a finite non-negative number") from None
    if not math.isfinite(normalized) or normalized < 0:
        raise ValueError("timeout must be a finite non-negative number")
    return normalized
