"""The item cap must apply to the bytes that reach the next component."""

from __future__ import annotations

import sys

import pytest
from scrapy.http import Request

from scrapy_extension.exceptions import SerializationError
from scrapy_extension.pipeline.pipeline import BackendPipeline
from scrapy_extension.queue.queue import BackendQueue


class _ShortBytes(bytes):
    def __len__(self) -> int:
        return 1

    def __bytes__(self) -> bytes:
        return b"x"

    def __buffer__(self, flags: int) -> memoryview:
        return memoryview(b"x")


class _ShortBytearray(bytearray):
    def __len__(self) -> int:
        return 1

    def __bytes__(self) -> bytes:
        return b"x"

    def __buffer__(self, flags: int) -> memoryview:
        return memoryview(b"x")


@pytest.mark.parametrize("component", ["queue", "pipeline"])
@pytest.mark.parametrize(
    ("serialized", "outcome"),
    [
        pytest.param(_ShortBytes(b"{}"), "accepted", id="exact"),
        pytest.param(_ShortBytes(b"{} "), "oversize", id="one-over"),
        pytest.param(_ShortBytearray(b"{}"), "accepted", id="mutable-exact"),
        pytest.param(_ShortBytearray(b"{} "), "oversize", id="mutable-one-over"),
        pytest.param("{} ", "invalid", id="text"),
        pytest.param(None, "invalid", id="missing"),
    ],
)
def test_serializer_output_is_bounded_before_publication(
    component, serialized, outcome, mock_connection_manager, mocker
):
    manager = mock_connection_manager
    spider = mocker.Mock()
    spider.name = "owner"
    if component == "queue":
        owner = BackendQueue(manager, "jobs", spider=spider, max_item_bytes=2)
        publish = manager.get_queue_backend().push
        stat = "scheduler/queue/oversize_dropped"

        def submit():
            owner.push(Request("https://example.com"))

    else:
        owner = BackendPipeline(manager, max_item_bytes=2)
        publish = manager.get_storage_backend().store
        stat = "pipeline/oversize_rejected"

        def submit():
            owner.process_item({"name": "example"}, spider)

    mocker.patch.object(owner._serializer, "serialize", return_value=serialized)
    if outcome == "accepted":
        submit()
        publish.assert_called_once()
        published = publish.call_args.args[1]
        assert type(published) is bytes
        assert published == b"{}"
    else:
        with pytest.raises(SerializationError):
            submit()
        publish.assert_not_called()

    stats = spider.crawler.stats.inc_value.call_args_list
    assert stats.count(mocker.call(stat)) == (1 if outcome == "oversize" else 0)


@pytest.mark.parametrize("buffer_type", [_ShortBytes, _ShortBytearray])
def test_oversized_delivery_is_terminated_before_json_decode(
    buffer_type, mock_connection_manager, mocker
):
    backend = mock_connection_manager.get_queue_backend()
    queue = BackendQueue(mock_connection_manager, "jobs", max_item_bytes=2)
    mocker.patch.object(
        queue, "_pop_with_ack", return_value=(buffer_type(b"{} "), "token")
    )
    decode = mocker.spy(queue._serializer, "deserialize")
    stats = mocker.spy(queue, "_inc_stat")

    with pytest.raises(SerializationError, match="Failed to deserialize request"):
        queue.pop()

    decode.assert_not_called()
    backend.ack.assert_called_once_with("jobs", token="token")
    backend.nack.assert_not_called()
    stats.assert_any_call("scheduler/queue/oversize_dropped")
    stats.assert_any_call("scheduler/queue/poison_dropped")


def test_nonbinary_delivery_is_malformed_not_oversize(mock_connection_manager, mocker):
    queue = BackendQueue(mock_connection_manager, "jobs", max_item_bytes=1)
    mocker.patch.object(queue, "_pop_with_ack", return_value=("{}", "token"))
    decode = mocker.spy(queue._serializer, "deserialize")
    stats = mocker.spy(queue, "_inc_stat")
    contexts = []

    def acknowledge(*, token):
        contexts.append((token, sys.exception()))

    mocker.patch.object(queue, "_ack", side_effect=acknowledge)
    with pytest.raises(SerializationError):
        queue.pop()

    decode.assert_not_called()
    assert contexts == [("token", None)]
    stats.assert_called_once_with("scheduler/queue/poison_dropped")


def test_failed_ack_does_not_count_as_poison_dropped(mock_connection_manager, mocker):
    backend = mock_connection_manager.get_queue_backend()
    backend.ack.side_effect = RuntimeError("ack failed")
    queue = BackendQueue(mock_connection_manager, "jobs", max_item_bytes=1)
    mocker.patch.object(queue, "_pop_with_ack", return_value=(b"{}", "token"))
    stats = mocker.spy(queue, "_inc_stat")

    with pytest.raises(SerializationError, match="Failed to deserialize request"):
        queue.pop()

    backend.ack.assert_called_once_with("jobs", token="token")
    backend.nack.assert_not_called()
    stats.assert_called_once_with("scheduler/queue/oversize_dropped")


@pytest.mark.parametrize("buffer_type", [_ShortBytes, _ShortBytearray])
def test_atomic_recovery_reuses_the_exact_bytes_decoded_at_the_limit(
    buffer_type, mock_connection_manager, mocker
):
    queue = BackendQueue(mock_connection_manager, "jobs")
    wire = queue._serializer.serialize(
        queue._request_to_dict(Request("https://example.com"))
    )
    queue.max_item_bytes = len(wire)
    source = buffer_type(wire)
    mocker.patch.object(queue, "_pop_with_ack", return_value=(source, None))
    decode = mocker.spy(queue._serializer, "deserialize")
    repush = mocker.patch.object(queue._strategy, "push")

    def interrupt():
        if buffer_type is _ShortBytearray:
            source.clear()
        raise KeyboardInterrupt

    mocker.patch.object(queue, "_emit_pop_monitor", side_effect=interrupt)
    with pytest.raises(KeyboardInterrupt):
        queue.pop()

    decoded = decode.call_args.args[0]
    assert type(decoded) is bytes
    assert decoded == wire
    assert repush.call_args.args[1] is decoded
