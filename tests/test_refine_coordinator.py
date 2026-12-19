"""Coordinator regression tests for fuzz and performance findings."""

from __future__ import annotations

import traceback
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest
from scrapy import Request

from scrapy_extension.backends._json_codec import JSONSerializer
from scrapy_extension.backends._redaction import (
    _diagnostic_repr,
    _redact,
    _RedactedStr,
)
from scrapy_extension.backends.elasticsearch import (
    _validate_queue_push_arguments as validate_es_push,
)
from scrapy_extension.backends.mongodb import (
    _validate_queue_push_arguments as validate_mongo_push,
)
from scrapy_extension.backends.redis import (
    _validate_queue_push_arguments as validate_redis_push,
)
from scrapy_extension.exceptions import QueueError
from scrapy_extension.queue.queue import BackendQueue
from scrapy_extension.queue.strategies.ring_buffer import RingBufferQueueStrategy

_MARKER = "coordinator-hostile-marker"


class _Hostile:
    @property
    def __class__(self) -> type[object]:  # type: ignore[override]
        raise RuntimeError(_MARKER)


class _HostileFloat(float):
    def __float__(self) -> float:
        raise RuntimeError(_MARKER)


class _HostileStr(str):
    def __str__(self) -> str:
        raise RuntimeError(_MARKER)


class _HostileBytes(bytes):
    def decode(self, *_args: Any, **_kwargs: Any) -> str:
        raise RuntimeError(_MARKER)


class _HostileDict(dict[str, object]):
    def items(self) -> Any:
        raise RuntimeError(_MARKER)


@pytest.mark.parametrize(
    "validator",
    [validate_redis_push, validate_mongo_push, validate_es_push],
    ids=["redis", "mongodb", "elasticsearch"],
)
@pytest.mark.parametrize(
    "priority_kind", ["hostile", "hostile-float", "bool", "text", "none"]
)
def test_priority_validators_reject_hostile_values_statically(
    validator: Any, priority_kind: str
) -> None:
    priority: object
    if priority_kind == "hostile":
        priority = _Hostile()
    elif priority_kind == "hostile-float":
        priority = _HostileFloat(1.0)
    elif priority_kind == "bool":
        priority = True
    elif priority_kind == "text":
        priority = "1"
    else:
        priority = None

    with pytest.raises(ValueError, match="priority must be a finite") as exc_info:
        validator(MagicMock(), "q", b"x", priority)

    assert _MARKER not in str(exc_info.value)
    assert exc_info.value.__cause__ is None
    assert exc_info.value.__context__ is None


def _queue() -> BackendQueue:
    manager = MagicMock(name="ConnectionManager")
    return BackendQueue(manager, "q")


def test_queue_push_hostile_delay_is_classified_without_context_leak() -> None:
    queue = _queue()
    request = Request("https://example.com/", meta={"delay": _Hostile()})

    with pytest.raises(QueueError, match="Invalid queue delay") as exc_info:
        queue._push(request, 0)

    error = exc_info.value
    assert error.__cause__ is None
    assert error.__context__ is None
    assert _MARKER not in "".join(traceback.format_exception(error))


def test_queue_push_source_conversion_failure_does_not_chain_marker() -> None:
    class BrokenSource:
        def __str__(self) -> str:
            raise RuntimeError(_MARKER)

    queue = _queue()
    request = Request("https://example.com/", meta={"source": BrokenSource()})

    with pytest.raises(QueueError, match="Invalid queue source") as exc_info:
        queue._push(request, 0)

    error = exc_info.value
    assert error.__cause__ is None
    assert error.__context__ is None
    assert _MARKER not in "".join(traceback.format_exception(error))


def test_envelope_identity_hostile_stamp_fails_statically() -> None:
    queue = _queue()
    queue._spider = SimpleNamespace(name="spider")
    queue._allow_cross_spider = False

    with pytest.raises(QueueError, match="malformed") as exc_info:
        queue._validate_envelope_identity(
            {
                "_scrapy_extension_spider": _Hostile(),
                "_scrapy_extension_project": "project",
            }
        )

    assert _MARKER not in str(exc_info.value)


def test_redact_handles_hostile_and_subclass_strings_safely() -> None:
    hostile = _Hostile()
    assert _redact(hostile) is hostile

    redacted = _redact(_HostileStr("secret-value"))
    assert type(redacted) is _RedactedStr
    assert repr(redacted) == "<redacted>"
    assert str(redacted) == "secret-value"


def test_diagnostic_repr_masks_jwt_and_aws_credential_shapes() -> None:
    assert _diagnostic_repr("eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.signature") == (
        "<redacted>"
    )
    assert _diagnostic_repr("AKIAABCDEFGHIJKLMNOP") == "<redacted>"
    assert _diagnostic_repr("ok-value") == "'ok-value'"


def test_codec_rejects_hostile_objects_with_static_errors() -> None:
    serializer = JSONSerializer()

    with pytest.raises(TypeError, match="not JSON serializable") as exc_info:
        serializer.serialize(_Hostile())
    assert _MARKER not in str(exc_info.value)
    assert exc_info.value.__cause__ is None

    encoded = serializer.serialize(_HostileDict({"a": 1}))
    assert serializer.deserialize(encoded) == {"a": 1}

    assert serializer.deserialize(_HostileBytes(b'{"a": 1}')) == {"a": 1}


def test_codec_duplicate_key_errors_do_not_echo_keys() -> None:
    serializer = JSONSerializer()
    with pytest.raises(ValueError) as exc_info:
        serializer.deserialize(b'{"secret-key-name": 1, "secret-key-name": 2}')
    assert "secret-key-name" not in str(exc_info.value)


def test_ring_buffer_drop_oldest_fast_path_preserves_order_and_count() -> None:
    manager = MagicMock(name="ConnectionManager")
    strategy = RingBufferQueueStrategy(manager, capacity=4, full_policy="drop_oldest")
    for index in range(50):
        strategy.push("q", str(index).encode())

    assert strategy.queue_len("q") == 4
    assert strategy._dropped == 46
    assert [strategy.pop("q") for _ in range(4)] == [
        b"46",
        b"47",
        b"48",
        b"49",
    ]
