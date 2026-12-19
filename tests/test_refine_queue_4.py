"""Round-4 regression tests for queue refinement fixes.

Covers:
- Invalid routing values supplied through numeric subclasses whose hooks raise
  arbitrary exceptions are classified as ``QueueError`` and still terminate an
  inherited replacement delivery.
- Deserialized wire meta cannot smuggle the internal backend ack-token key.
- A warnings-as-errors policy cannot turn a valid legacy body migration into a
  poison deserialization failure.
- Push-side callback/errback validation rejects dunder methods with the same
  fail-fast contract as pop-side reconstruction.
"""

from __future__ import annotations

import warnings
from typing import Any
from unittest.mock import MagicMock

import pytest
from scrapy import Spider
from scrapy.http import Request

from scrapy_extension.backends.base import JSONSerializer
from scrapy_extension.exceptions import QueueError, SerializationError
from scrapy_extension.queue.queue import BACKEND_ACK_TOKEN_META_KEY, BackendQueue


class _BrokenFloat(float):
    def __float__(self) -> float:
        raise RuntimeError("delay conversion exploded")


class _BrokenInt(int):
    def __float__(self) -> float:
        raise RuntimeError("priority conversion exploded")


def _queue() -> tuple[BackendQueue, MagicMock, MagicMock]:
    manager = MagicMock(name="queue-manager")
    manager.get_storage_backend.side_effect = NotImplementedError("queue only")
    backend = MagicMock(name="queue-backend")
    manager.get_queue_backend.return_value = backend
    queue = BackendQueue(
        connection_manager=manager,
        queue_name="q",
        monitor=MagicMock(name="monitor"),
    )
    return queue, manager, backend


def _serialized_request_payload(
    *, meta: dict[str, Any] | None = None, body: str | None = None
) -> bytes:
    payload: dict[str, Any] = {
        "url": "https://example.com",
        "method": "GET",
        "headers": {},
        "body": body,
        "cookies": {},
        "meta": dict(meta or {}),
        "cb_kwargs": {},
        "encoding": "utf-8",
        "priority": 0,
        "dont_filter": False,
        "flags": [],
        "callback": None,
        "errback": None,
    }
    return JSONSerializer().serialize(payload)


# ---------------------------------------------------------------------------
# Numeric subclass hook failures
# ---------------------------------------------------------------------------


def test_push_invalid_delay_subclass_hook_terminates_replacement() -> None:
    queue, _manager, backend = _queue()
    request = Request(
        "https://example.com/delay",
        meta={BACKEND_ACK_TOKEN_META_KEY: "source-token", "delay": _BrokenFloat(1)},
    )

    with pytest.raises(QueueError, match="Invalid queue delay"):
        queue.push(request)

    backend.ack.assert_called_once_with("q", token="source-token")
    backend.push.assert_not_called()
    assert BACKEND_ACK_TOKEN_META_KEY not in request.meta


def test_push_invalid_priority_subclass_hook_terminates_replacement() -> None:
    queue, _manager, backend = _queue()
    request = Request(
        "https://example.com/priority",
        meta={BACKEND_ACK_TOKEN_META_KEY: "source-token"},
    )

    with pytest.raises(QueueError, match="Invalid queue priority"):
        queue.push(request, priority=_BrokenInt(1))

    backend.ack.assert_called_once_with("q", token="source-token")
    backend.push.assert_not_called()
    assert BACKEND_ACK_TOKEN_META_KEY not in request.meta


def test_serialized_priority_subclass_hook_failure_is_malformed() -> None:
    payload: dict[str, Any] = {"priority": _BrokenInt(1)}

    with pytest.raises(TypeError, match="priority"):
        BackendQueue._validate_serialized_priority(payload)


# ---------------------------------------------------------------------------
# Wire meta ack-token sanitation
# ---------------------------------------------------------------------------


def test_atomic_pop_drops_smuggled_wire_ack_token_meta() -> None:
    queue, _manager, backend = _queue()
    backend.pop.return_value = _serialized_request_payload(
        meta={BACKEND_ACK_TOKEN_META_KEY: "smuggled-token", "keep": "value"}
    )

    request = queue.pop()

    assert request is not None
    assert request.meta == {"keep": "value"}
    backend.ack.assert_not_called()
    backend.nack.assert_not_called()


def test_broker_pop_installs_authoritative_token_over_wire_meta(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    queue, _manager, backend = _queue()
    data = _serialized_request_payload(
        meta={BACKEND_ACK_TOKEN_META_KEY: "smuggled-token", "keep": "value"}
    )
    monkeypatch.setattr(queue, "_pop_with_ack", lambda _timeout: (data, "real-token"))

    request = queue.pop()

    assert request is not None
    assert request.meta[BACKEND_ACK_TOKEN_META_KEY] == "real-token"
    assert request.meta["keep"] == "value"
    backend.ack.assert_not_called()
    backend.nack.assert_not_called()


# ---------------------------------------------------------------------------
# Legacy body warning-as-error must not poison the payload
# ---------------------------------------------------------------------------


def test_legacy_body_migration_survives_warnings_as_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    queue, _manager, backend = _queue()
    data = _serialized_request_payload(body="hello world")
    monkeypatch.setattr(queue, "_pop_with_ack", lambda _timeout: (data, "token-1"))

    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)
        request = queue.pop()

    assert request is not None
    assert request.body == b"hello world"
    backend.ack.assert_not_called()
    backend.nack.assert_not_called()


# ---------------------------------------------------------------------------
# Push-side dunder callback/errback fail-fast
# ---------------------------------------------------------------------------


class _DunderSpider(Spider):
    name = "dunder-spider"

    def parse_item(self, response: Any) -> Any:
        return response


@pytest.mark.parametrize("field", ["callback", "errback"])
def test_request_to_dict_rejects_dunder_callback_and_errback(field: str) -> None:
    spider = _DunderSpider()
    queue = BackendQueue(
        connection_manager=MagicMock(name="queue-manager"),
        queue_name="q",
        spider=spider,
        monitor=MagicMock(name="monitor"),
    )
    request = Request(
        "https://example.com/dunder",
        **{field: spider.__init__},
    )

    with pytest.raises(ValueError, match="dunder"):
        queue._request_to_dict(request)


@pytest.mark.parametrize("field", ["callback", "errback"])
def test_push_rejects_dunder_callback_and_errback_before_enqueue(
    field: str,
) -> None:
    spider = _DunderSpider()
    manager = MagicMock(name="queue-manager")
    manager.get_storage_backend.side_effect = NotImplementedError("queue only")
    backend = MagicMock(name="queue-backend")
    manager.get_queue_backend.return_value = backend
    queue = BackendQueue(
        connection_manager=manager,
        queue_name="q",
        spider=spider,
        monitor=MagicMock(name="monitor"),
    )
    request = Request(
        "https://example.com/dunder",
        **{field: spider.__init__},
    )

    with pytest.raises(SerializationError, match="Failed to serialize request"):
        queue.push(request)

    backend.push.assert_not_called()
