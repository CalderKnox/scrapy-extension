"""Serialization and queue consumption share the same wire depth ceiling."""

import sys
from collections.abc import Iterator
from unittest.mock import MagicMock

import pytest
from scrapy import Request

from scrapy_extension.backends.base import JSONSerializer
from scrapy_extension.exceptions import SerializationError
from scrapy_extension.queue.queue import BackendQueue
from scrapy_extension.queue.strategies.ring_buffer import RingBufferQueueStrategy


@pytest.fixture
def elevated_recursion() -> Iterator[None]:
    previous = sys.getrecursionlimit()
    try:
        sys.setrecursionlimit(5000)
        yield
    finally:
        sys.setrecursionlimit(previous)


def _nested(value: object, depth: int) -> object:
    for _ in range(depth):
        child: list[object] = [value]
        value = child
    return value


@pytest.mark.usefixtures("elevated_recursion")
@pytest.mark.parametrize(
    ("leaf", "extra"), [(0, 0), (b"data", 1), ({"__b64__": "YQ=="}, 3)]
)
def test_wire_depth_includes_generated_markers(leaf: object, extra: int) -> None:
    codec = JSONSerializer()
    allowed = _nested(leaf, 900 - extra)
    assert codec.deserialize(codec.serialize(allowed)) == allowed
    with pytest.raises(ValueError, match="nesting is too deep"):
        codec.serialize([allowed])
    with pytest.raises(ValueError, match="nesting is too deep"):
        codec.deserialize(b"[" * 901 + b"0" + b"]" * 901)


@pytest.mark.usefixtures("elevated_recursion")
def test_queue_round_trip_with_nested_markers() -> None:
    manager = MagicMock()
    manager.get_storage_backend.side_effect = NotImplementedError
    queue = BackendQueue(
        manager, "jobs", queue_strategy=RingBufferQueueStrategy(manager)
    )
    with pytest.raises(SerializationError):
        queue.push(Request("https://example.org/", meta={"nested": _nested(0, 901)}))
    assert queue.pop() is None
    value = _nested([b"data", {"__b64__": "YQ=="}], 880)
    queue.push(Request("https://example.org/", meta={"nested": value}))
    request = queue.pop()
    assert request is not None
    assert request.meta["nested"] == value
