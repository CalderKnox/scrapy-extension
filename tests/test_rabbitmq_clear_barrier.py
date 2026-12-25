"""Lifecycle barrier contracts for RabbitMQ queue clearing."""

from __future__ import annotations

import threading
from unittest.mock import MagicMock

import pytest
from pika.exceptions import AMQPError

from scrapy_extension.backends.rabbitmq import (
    _MAX_IN_FLIGHT,
    RabbitMQBackend,
    _RabbitMQAckToken,
)
from scrapy_extension.exceptions import QueueError
from scrapy_extension.settings import RabbitMQSettings


def _connected_backend() -> tuple[RabbitMQBackend, MagicMock]:
    backend = RabbitMQBackend(RabbitMQSettings())
    channel = MagicMock(name="channel")
    backend._activate_channel(MagicMock(name="connection"), channel)
    return backend, channel


def _deliver(channel: MagicMock, tag: int, body: bytes = b"body") -> None:
    channel.basic_get.return_value = (MagicMock(delivery_tag=tag), None, body)


def test_clear_rejects_same_queue_token_delivery_before_purge() -> None:
    backend, channel = _connected_backend()
    _deliver(channel, 1)
    _body, token = backend.pop_with_ack("queue-a")

    with pytest.raises(QueueError, match="in-flight") as exc_info:
        backend.clear_queue("queue-a")

    assert token is not None
    assert exc_info.value.operation == "clear_queue"
    channel.queue_purge.assert_not_called()


def test_in_flight_delivery_does_not_block_an_unrelated_queue() -> None:
    backend, channel = _connected_backend()
    _deliver(channel, 1)
    backend.pop_with_ack("queue-a")

    backend.clear_queue("queue-b")

    channel.queue_purge.assert_called_once_with(queue="queue-b")


@pytest.mark.parametrize("operation", ["ack", "nack"])
def test_successful_settlement_releases_clear_barrier(operation: str) -> None:
    backend, channel = _connected_backend()
    _deliver(channel, 1)
    _body, token = backend.pop_with_ack("queue-a")

    getattr(backend, operation)("queue-a", token=token)
    backend.clear_queue("queue-a")

    channel.queue_purge.assert_called_once_with(queue="queue-a")


def test_failed_settlement_keeps_clear_barrier_closed() -> None:
    backend, channel = _connected_backend()
    _deliver(channel, 1)
    _body, token = backend.pop_with_ack("queue-a")
    channel.basic_ack.side_effect = [AMQPError("ambiguous ack"), None]

    with pytest.raises(QueueError, match="Failed to ack"):
        backend.ack("queue-a", token=token)
    with pytest.raises(QueueError, match="in-flight"):
        backend.clear_queue("queue-a")

    channel.queue_purge.assert_not_called()

    backend.ack("queue-a", token=token)
    backend.clear_queue("queue-a")

    assert channel.basic_ack.call_count == 2
    channel.queue_purge.assert_called_once_with(queue="queue-a")


def test_token_pop_does_not_populate_legacy_ack_slot() -> None:
    backend, channel = _connected_backend()
    _deliver(channel, 1)

    _body, token = backend.pop_with_ack("queue-a")
    backend.ack("queue-a")

    assert token is not None
    assert backend._last_delivery_tag is None
    channel.basic_ack.assert_not_called()
    with pytest.raises(QueueError, match="in-flight"):
        backend.clear_queue("queue-a")


def test_legacy_pop_blocks_clear_until_legacy_ack_succeeds() -> None:
    backend, channel = _connected_backend()
    _deliver(channel, 1)

    backend.pop("queue-a")
    with pytest.raises(QueueError, match="in-flight"):
        backend.clear_queue("queue-a")

    backend.ack("queue-a")
    backend.clear_queue("queue-a")

    channel.basic_ack.assert_called_once_with(delivery_tag=1)
    channel.queue_purge.assert_called_once_with(queue="queue-a")


@pytest.mark.parametrize("operation", ["ack", "nack"])
def test_legacy_settlement_keeps_a_callback_delivery_on_its_own_queue(
    operation: str,
) -> None:
    backend, channel = _connected_backend()
    _deliver(channel, 1)
    assert backend.pop("queue-a") == b"body"

    def pop_next(**_kwargs) -> None:
        _deliver(channel, 2, b"next")
        assert backend.pop("queue-b") == b"next"

    settle = getattr(channel, f"basic_{operation}")
    settle.side_effect = pop_next
    getattr(backend, operation)("queue-a")
    settle.side_effect = None

    with pytest.raises(QueueError, match="in-flight"):
        backend.clear_queue("queue-b")
    backend.clear_queue("queue-a")
    channel.queue_purge.assert_called_once_with(queue="queue-a")
    backend.ack("queue-b")
    channel.basic_ack.assert_called_with(delivery_tag=2)
    assert backend._pending_deliveries == {}


@pytest.mark.parametrize("operation", ["ack", "nack"])
def test_legacy_settlement_cannot_reenter_or_release_the_barrier_early(
    operation: str,
) -> None:
    backend, channel = _connected_backend()
    _deliver(channel, 1)
    backend.pop("queue-a")
    settle = getattr(channel, f"basic_{operation}")

    def settle_again(**_kwargs) -> None:
        settle.side_effect = None
        backend.ack("queue-a")
        backend.nack("queue-a")
        with pytest.raises(QueueError, match="in-flight"):
            backend.clear_queue("queue-a")

    settle.side_effect = settle_again
    getattr(backend, operation)("queue-a")

    settle.assert_called_once()
    assert channel.basic_ack.call_count + channel.basic_nack.call_count == 1
    channel.queue_purge.assert_not_called()
    backend.clear_queue("queue-a")
    channel.queue_purge.assert_called_once_with(queue="queue-a")


@pytest.mark.parametrize("operation", ["ack", "nack"])
@pytest.mark.parametrize("failure", [AMQPError, KeyboardInterrupt])
def test_failed_legacy_settlement_keeps_original_delivery_retryable(
    operation: str, failure: type[BaseException]
) -> None:
    backend, channel = _connected_backend()
    _deliver(channel, 3)
    backend.pop("queue-a")
    settle = getattr(channel, f"basic_{operation}")
    error = failure()
    settle.side_effect = [error, None]

    with pytest.raises(QueueError if failure is AMQPError else failure) as caught:
        getattr(backend, operation)("queue-a")
    if failure is KeyboardInterrupt:
        assert caught.value is error
    with pytest.raises(QueueError, match="in-flight"):
        backend.clear_queue("queue-a")

    getattr(backend, operation)("queue-a")
    assert [call.kwargs["delivery_tag"] for call in settle.call_args_list] == [3, 3]
    backend.clear_queue("queue-a")
    channel.queue_purge.assert_called_once_with(queue="queue-a")


def test_disconnect_resets_local_barrier_for_broker_requeue_and_reconnect() -> None:
    backend, old_channel = _connected_backend()
    _deliver(old_channel, 1)
    backend.pop_with_ack("queue-a")

    backend.disconnect()
    new_channel = MagicMock(name="new_channel")
    backend._activate_channel(MagicMock(name="new_connection"), new_channel)
    backend.clear_queue("queue-a")

    new_channel.queue_purge.assert_called_once_with(queue="queue-a")


def test_clear_barrier_remains_exact_after_diagnostic_token_cap() -> None:
    backend, channel = _connected_backend()
    for tag in range(_MAX_IN_FLIGHT):
        backend._in_flight_tags.add(_RabbitMQAckToken(tag, backend._channel_generation))
    # The diagnostic set's values are irrelevant; only its size triggers the cap.
    assert len(backend._in_flight_tags) == _MAX_IN_FLIGHT
    _deliver(channel, _MAX_IN_FLIGHT + 1)

    _body, token = backend.pop_with_ack("queue-a")

    assert token is not None
    assert token not in backend._in_flight_tags
    with pytest.raises(QueueError, match="in-flight"):
        backend.clear_queue("queue-a")


@pytest.mark.parametrize("stage", ["queue_declare", "queue_purge"])
@pytest.mark.parametrize("nested", ["pop", "pop_with_ack", "clear_queue"])
def test_clear_excludes_same_queue_callback_until_purge_returns(
    stage: str, nested: str
) -> None:
    backend, channel = _connected_backend()
    _deliver(channel, 10)
    hook = getattr(channel, stage)

    def during_clear(**_kwargs) -> None:
        hook.side_effect = None
        with pytest.raises(QueueError, match="re-enter") as caught:
            getattr(backend, nested)("queue-a")
        assert caught.value.operation == (
            "clear_queue" if nested == "clear_queue" else "pop"
        )

    hook.side_effect = during_clear
    backend.clear_queue("queue-a")
    channel.queue_purge.assert_called_once_with(queue="queue-a")
    channel.basic_get.assert_not_called()
    assert backend.pop("queue-a") == b"body"
    backend.ack("queue-a")


@pytest.mark.parametrize("stage", ["queue_declare", "basic_get"])
def test_get_excludes_callback_clear_until_delivery_is_registered(stage: str) -> None:
    backend, channel = _connected_backend()
    _deliver(channel, 11)
    hook = getattr(channel, stage)

    def during_get(**_kwargs):
        hook.side_effect = None
        with pytest.raises(QueueError, match="re-enter"):
            backend.clear_queue("queue-a")
        backend.clear_queue("queue-b")
        return hook.return_value

    hook.side_effect = during_get
    body, token = backend.pop_with_ack("queue-a")
    assert body == b"body"
    assert token is not None
    with pytest.raises(QueueError, match="in-flight"):
        backend.clear_queue("queue-a")
    channel.queue_purge.assert_called_once_with(queue="queue-b")
    backend.ack("queue-a", token=token)
    backend.clear_queue("queue-a")
    channel.queue_purge.assert_called_with(queue="queue-a")


def test_nested_empty_probe_does_not_release_the_outer_clear_barrier() -> None:
    backend, channel = _connected_backend()
    channel.basic_get.return_value = (None, None, None)

    def during_declaration(**_kwargs) -> None:
        channel.queue_declare.side_effect = None
        assert backend.pop("queue-a") is None
        with pytest.raises(QueueError, match="re-enter"):
            backend.clear_queue("queue-a")

    channel.queue_declare.side_effect = during_declaration
    assert backend.pop_with_ack("queue-a") == (None, None)
    assert channel.basic_get.call_count == 2
    channel.queue_purge.assert_not_called()
    backend.clear_queue("queue-a")
    channel.queue_purge.assert_called_once_with(queue="queue-a")


@pytest.mark.parametrize("stage", ["basic_get", "queue_purge"])
def test_interrupted_delivery_transition_releases_queue(stage: str) -> None:
    backend, channel = _connected_backend()
    hook = getattr(channel, stage)
    interrupt = KeyboardInterrupt()
    hook.side_effect = interrupt
    with pytest.raises(KeyboardInterrupt) as caught:
        if stage == "basic_get":
            backend.pop("queue-a")
        else:
            backend.clear_queue("queue-a")
    assert caught.value is interrupt
    hook.side_effect = None
    backend.clear_queue("queue-a")
    _deliver(channel, 12)
    assert backend.pop("queue-a") == b"body"


def test_clear_and_pop_are_linearized_around_broker_purge() -> None:
    backend, channel = _connected_backend()
    purge_started = threading.Event()
    allow_purge = threading.Event()
    pop_finished = threading.Event()
    failures: list[BaseException] = []

    def blocking_purge(*, queue: str) -> None:
        assert queue == "queue-a"
        purge_started.set()
        assert allow_purge.wait(timeout=2)

    def run_clear() -> None:
        try:
            backend.clear_queue("queue-a")
        except BaseException as exc:  # pragma: no cover - assertion reports the value
            failures.append(exc)

    def run_pop() -> None:
        try:
            backend.pop_with_ack("queue-a")
        except BaseException as exc:  # pragma: no cover - assertion reports the value
            failures.append(exc)
        finally:
            pop_finished.set()

    channel.queue_purge.side_effect = blocking_purge
    _deliver(channel, 1)
    clear_thread = threading.Thread(target=run_clear)
    pop_thread = threading.Thread(target=run_pop)

    clear_thread.start()
    assert purge_started.wait(timeout=2)
    pop_thread.start()
    assert pop_finished.wait(timeout=0.05) is False
    channel.basic_get.assert_not_called()

    allow_purge.set()
    clear_thread.join(timeout=2)
    pop_thread.join(timeout=2)

    assert not clear_thread.is_alive()
    assert not pop_thread.is_alive()
    assert failures == []
    channel.queue_purge.assert_called_once_with(queue="queue-a")
    channel.basic_get.assert_called_once_with(queue="queue-a", auto_ack=False)


def test_pop_issued_first_closes_clear_barrier_before_purge() -> None:
    backend, channel = _connected_backend()
    get_started = threading.Event()
    allow_get = threading.Event()
    clear_finished = threading.Event()
    failures: list[BaseException] = []

    def blocking_get(*, queue: str, auto_ack: bool):
        assert queue == "queue-a"
        assert auto_ack is False
        get_started.set()
        assert allow_get.wait(timeout=2)
        return (MagicMock(delivery_tag=1), None, b"body")

    def run_pop() -> None:
        backend.pop_with_ack("queue-a")

    def run_clear() -> None:
        try:
            backend.clear_queue("queue-a")
        except BaseException as exc:
            failures.append(exc)
        finally:
            clear_finished.set()

    channel.basic_get.side_effect = blocking_get
    pop_thread = threading.Thread(target=run_pop)
    clear_thread = threading.Thread(target=run_clear)

    pop_thread.start()
    assert get_started.wait(timeout=2)
    clear_thread.start()
    assert clear_finished.wait(timeout=0.05) is False
    channel.queue_purge.assert_not_called()

    allow_get.set()
    pop_thread.join(timeout=2)
    clear_thread.join(timeout=2)

    assert not pop_thread.is_alive()
    assert not clear_thread.is_alive()
    assert len(failures) == 1
    assert isinstance(failures[0], QueueError)
    assert "in-flight" in str(failures[0])
    channel.queue_purge.assert_not_called()
