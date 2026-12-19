"""Round-9 refinement tests for Pulsar, RocketMQ, and SQS broker backends.

Covers reentrant token settlement, cross-backend token ownership, hostile
payload extraction ordering, receive-pump recovery, SDK None-return handling,
mutable settings validation, malformed depth counts, and aliased handle closes.
"""

from __future__ import annotations

import base64
import sys
import threading
import time
from types import ModuleType
from typing import Any
from unittest.mock import MagicMock

import pytest
from hypothesis import given
from hypothesis import settings as hypothesis_settings
from hypothesis import strategies as st

import scrapy_extension.backends.pulsar as pulsar_module
import scrapy_extension.backends.sqs as sqs_module
from scrapy_extension.backends.pulsar import (
    PulsarBackend,
    _BufferedPulsarRecord,
    _PulsarAckToken,
    _PulsarReceivePump,
)
from scrapy_extension.backends.rocketmq import RocketMQBackend, _RocketMQAckToken
from scrapy_extension.backends.sqs import SqsBackend, _SqsAckToken
from scrapy_extension.exceptions import (
    BackendConnectionError,
    ConfigurationError,
    QueueError,
)
from scrapy_extension.settings import (
    PulsarSettings,
    RocketMQSettings,
    SqsSettings,
)


def _wait_until(predicate: Any, timeout: float = 2.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        threading.Event().wait(0.005)
    return bool(predicate())


def _run_with_deadline(operation: Any, timeout: float = 2.0) -> BaseException | None:
    """Run ``operation`` on a daemon thread and fail rather than hang forever."""
    errors: list[BaseException] = []

    def run() -> None:
        try:
            operation()
        except BaseException as error:  # pragma: no cover - assertion aid
            errors.append(error)

    worker = threading.Thread(target=run, daemon=True)
    worker.start()
    worker.join(timeout=timeout)
    assert not worker.is_alive(), "operation deadlocked"
    return errors[0] if errors else None


def _publish_pulsar(
    backend: PulsarBackend,
    client: Any,
    consumer: Any,
    topic: str = "scrapy-jobs",
) -> None:
    backend._client = client
    backend._lifecycle_generation = 1
    backend._consumers[topic] = consumer
    backend._consumer = consumer
    backend._subscribed_topic = topic
    backend._connection_snapshot = backend._capture_connection_snapshot()
    with backend._lifecycle_lock:
        backend._publish_generation_locked()


def _pulsar_pump(
    backend: PulsarBackend,
    consumer: Any,
    topic: str = "scrapy-jobs",
) -> _PulsarReceivePump:
    pump = _PulsarReceivePump(
        topic=topic,
        client=backend._client,
        snapshot=backend._connection_snapshot,
        generation=backend._lifecycle_generation,
        capacity=10,
        consumer=consumer,
    )
    backend._receive_pumps[topic] = pump
    return pump


def _pulsar_record(
    consumer: Any,
    *,
    data: bytes = b"payload",
    message_id: object | None = None,
    hostile_data: bool = False,
) -> _BufferedPulsarRecord:
    message = MagicMock(name="pulsar-message")
    if hostile_data:
        message.data.side_effect = RuntimeError("hostile pulsar payload")
    else:
        message.data.return_value = data
    if message_id is None:
        message_id = object()
    message.message_id.return_value = message_id
    return _BufferedPulsarRecord(
        message=message, message_id=message_id, consumer=consumer
    )


def _rocketmq_connected(
    *,
    consumer: Any | None = None,
    producer: Any | None = None,
) -> tuple[RocketMQBackend, Any, Any]:
    backend = RocketMQBackend(RocketMQSettings())
    producer_handle = producer or MagicMock(name="rocketmq-producer", is_running=True)
    consumer_handle = consumer or MagicMock(name="rocketmq-consumer", is_running=True)
    backend._producer = producer_handle
    backend._consumer = consumer_handle
    backend._consumer_generation = 1
    with backend._connection_lock:
        backend._publish_generation_locked()
    return backend, producer_handle, consumer_handle


def _sqs_connected(
    mocker: Any,
) -> tuple[SqsBackend, Any]:
    backend = SqsBackend(SqsSettings())
    client = mocker.MagicMock(name="sqs-client")
    client.get_queue_url.return_value = {"QueueUrl": "https://sqs/test"}
    client.list_queue_tags.return_value = {
        "Tags": {
            sqs_module._V2_QUEUE_OWNER_TAG_KEY: sqs_module._v2_queue_owner(
                SqsSettings().queue_name_prefix, "jobs"
            )
        }
    }
    session = mocker.MagicMock(name="sqs-session")
    session.client.return_value = client
    mocker.patch.object(sqs_module.boto3.session, "Session", return_value=session)
    backend.connect()
    return backend, client


def _sqs_pop_token(backend: SqsBackend, client: Any) -> tuple[bytes | None, Any]:
    client.receive_message.return_value = {
        "Messages": [
            {
                "Body": base64.b64encode(b"payload").decode("ascii"),
                "ReceiptHandle": "rh-1",
            }
        ]
    }
    return backend.pop_with_ack("jobs")


# ---------------------------------------------------------------------------
# Reentrant token settlement must not deadlock
# ---------------------------------------------------------------------------


def test_sqs_reentrant_token_settlement_runs_one_broker_action(mocker: Any) -> None:
    backend, client = _sqs_connected(mocker)
    body, token = _sqs_pop_token(backend, client)
    assert body == b"payload"
    assert token in backend._in_flight
    nested: list[str] = []

    def delete_callback(**_kwargs: object) -> None:
        nested.append("delete")
        backend.nack("jobs", token=token)
        backend.ack("jobs", token=token)

    client.delete_message.side_effect = delete_callback
    error = _run_with_deadline(lambda: backend.ack("jobs", token=token))

    assert error is None
    assert nested == ["delete"]
    client.delete_message.assert_called_once()
    client.change_message_visibility.assert_not_called()
    assert token._settlement_state == "acked"
    assert token not in backend._in_flight
    backend.disconnect()


def test_sqs_reentrant_nack_failure_keeps_token_retryable(mocker: Any) -> None:
    backend, client = _sqs_connected(mocker)
    _body, token = _sqs_pop_token(backend, client)

    def failing_delete(**_kwargs: object) -> None:
        backend.nack("jobs", token=token)
        raise RuntimeError("delete failed")

    client.delete_message.side_effect = failing_delete
    with pytest.raises(QueueError):
        backend.ack("jobs", token=token)

    assert token._settlement_state == "pending"
    assert token in backend._in_flight
    client.change_message_visibility.assert_not_called()
    backend.disconnect()


def test_pulsar_reentrant_token_settlement_runs_one_broker_action() -> None:
    backend = PulsarBackend(PulsarSettings())
    client = MagicMock(name="pulsar-client")
    consumer = MagicMock(name="pulsar-consumer")
    message_id = object()
    _publish_pulsar(backend, client, consumer)
    pump = _pulsar_pump(backend, consumer)
    pump.records.append(_pulsar_record(consumer, message_id=message_id))
    try:
        body, token = backend.pop_with_ack("jobs")
        assert body == b"payload"
        assert token is not None
        assert token in backend._in_flight
        nested: list[str] = []

        def acknowledge_callback(_message_id: object) -> None:
            nested.append("ack")
            backend.nack("jobs", token=token)
            backend.ack("jobs", token=token)

        consumer.acknowledge.side_effect = acknowledge_callback
        error = _run_with_deadline(lambda: backend.ack("jobs", token=token))

        assert error is None
        assert nested == ["ack"]
        consumer.acknowledge.assert_called_once_with(message_id)
        consumer.negative_acknowledge.assert_not_called()
        assert token._settlement_state == "acked"
        assert token not in backend._in_flight
    finally:
        backend.disconnect()


def test_pulsar_reentrant_nack_failure_keeps_token_in_flight() -> None:
    backend = PulsarBackend(PulsarSettings())
    client = MagicMock(name="pulsar-client")
    consumer = MagicMock(name="pulsar-consumer")
    _publish_pulsar(backend, client, consumer)
    pump = _pulsar_pump(backend, consumer)
    pump.records.append(_pulsar_record(consumer))
    try:
        _body, token = backend.pop_with_ack("jobs")
        assert token is not None

        def acknowledge_then_fail(_message_id: object) -> None:
            backend.nack("jobs", token=token)
            raise RuntimeError("ack failed")

        consumer.acknowledge.side_effect = acknowledge_then_fail
        with pytest.raises(QueueError):
            backend.ack("jobs", token=token)

        assert token._settlement_state == "pending"
        assert token in backend._in_flight
        consumer.negative_acknowledge.assert_not_called()
    finally:
        backend.disconnect()


def test_rocketmq_reentrant_token_settlement_runs_one_broker_action(
    mocker: Any,
) -> None:
    backend, _producer, consumer = _rocketmq_connected()
    message = MagicMock(name="rocketmq-message")
    message.body = b"payload"
    mocker.patch.object(
        backend, "_receive_delivery", return_value=(message, consumer, 1)
    )
    body, token = backend.pop_with_ack("jobs")
    assert body == b"payload"
    assert token is not None
    nested: list[str] = []

    def ack_callback(_target: object) -> None:
        nested.append("ack")
        backend.nack("jobs", token=token)
        backend.ack("jobs", token=token)

    consumer.ack.side_effect = ack_callback
    error = _run_with_deadline(lambda: backend.ack("jobs", token=token))

    assert error is None
    assert nested == ["ack"]
    consumer.ack.assert_called_once_with(message)
    consumer.change_invisible_duration.assert_not_called()
    assert token._settlement_state == "acked"
    backend.disconnect()


def test_rocketmq_reentrant_nack_failure_keeps_token_retryable(mocker: Any) -> None:
    backend, _producer, consumer = _rocketmq_connected()
    message = MagicMock(name="rocketmq-message")
    message.body = b"payload"
    mocker.patch.object(
        backend, "_receive_delivery", return_value=(message, consumer, 1)
    )
    _body, token = backend.pop_with_ack("jobs")
    assert token is not None

    def ack_then_fail(_target: object) -> None:
        backend.nack("jobs", token=token)
        raise RuntimeError("ack failed")

    consumer.ack.side_effect = ack_then_fail
    with pytest.raises(QueueError):
        backend.ack("jobs", token=token)

    assert token._settlement_state == "pending"
    consumer.change_invisible_duration.assert_not_called()
    backend.disconnect()


# ---------------------------------------------------------------------------
# Cross-backend tokens are ignored without terminalizing their owner
# ---------------------------------------------------------------------------


def test_sqs_token_from_another_backend_is_ignored(mocker: Any) -> None:
    backend_a, client_a = _sqs_connected(mocker)
    backend_b, client_b = _sqs_connected(mocker)
    try:
        _body, token = _sqs_pop_token(backend_a, client_a)
        assert token is not None
        assert token._settlement_state == "pending"

        backend_b.ack("jobs", token=token)
        backend_b.nack("jobs", token=token)

        client_b.delete_message.assert_not_called()
        client_b.change_message_visibility.assert_not_called()
        assert token._settlement_state == "pending"
        assert token in backend_a._in_flight

        backend_a.ack("jobs", token=token)
        client_a.delete_message.assert_called_once_with(
            QueueUrl="https://sqs/test", ReceiptHandle="rh-1"
        )
        assert token._settlement_state == "acked"
    finally:
        backend_a.disconnect()
        backend_b.disconnect()


def test_pulsar_token_from_another_backend_is_ignored() -> None:
    backend_a = PulsarBackend(PulsarSettings())
    client_a = MagicMock(name="pulsar-client-a")
    consumer_a = MagicMock(name="pulsar-consumer-a")
    message_id = object()
    _publish_pulsar(backend_a, client_a, consumer_a)
    pump_a = _pulsar_pump(backend_a, consumer_a)
    pump_a.records.append(_pulsar_record(consumer_a, message_id=message_id))

    backend_b = PulsarBackend(PulsarSettings())
    client_b = MagicMock(name="pulsar-client-b")
    consumer_b = MagicMock(name="pulsar-consumer-b")
    _publish_pulsar(backend_b, client_b, consumer_b)
    try:
        body, token = backend_a.pop_with_ack("jobs")
        assert body == b"payload"
        assert token is not None
        assert token._settlement_state == "pending"

        backend_b.ack("jobs", token=token)
        backend_b.nack("jobs", token=token)

        consumer_b.acknowledge.assert_not_called()
        consumer_b.negative_acknowledge.assert_not_called()
        assert token._settlement_state == "pending"
        assert token in backend_a._in_flight

        backend_a.ack("jobs", token=token)
        consumer_a.acknowledge.assert_called_once_with(message_id)
        assert token._settlement_state == "acked"
    finally:
        backend_a.disconnect()
        backend_b.disconnect()


def test_rocketmq_token_from_another_backend_is_ignored(mocker: Any) -> None:
    backend_a, _producer_a, consumer_a = _rocketmq_connected()
    message = MagicMock(name="rocketmq-message")
    message.body = b"payload"
    mocker.patch.object(
        backend_a, "_receive_delivery", return_value=(message, consumer_a, 1)
    )
    backend_b, _producer_b, consumer_b = _rocketmq_connected()
    try:
        body, token = backend_a.pop_with_ack("jobs")
        assert body == b"payload"
        assert token is not None
        assert token._settlement_state == "pending"

        backend_b.ack("jobs", token=token)
        backend_b.nack("jobs", token=token)

        consumer_b.ack.assert_not_called()
        consumer_b.change_invisible_duration.assert_not_called()
        assert token._settlement_state == "pending"

        backend_a.ack("jobs", token=token)
        consumer_a.ack.assert_called_once_with(message)
        assert token._settlement_state == "acked"
    finally:
        backend_a.disconnect()
        backend_b.disconnect()


# ---------------------------------------------------------------------------
# Hostile payload extraction must not arm settlement state or stall pumps
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("with_ack", [False, True])
def test_pulsar_hostile_payload_extraction_leaves_no_settlement_state(
    with_ack: bool,
) -> None:
    backend = PulsarBackend(PulsarSettings())
    client = MagicMock(name="pulsar-client")
    consumer = MagicMock(name="pulsar-consumer")
    _publish_pulsar(backend, client, consumer)
    pump = _pulsar_pump(backend, consumer)
    pump.records.append(_pulsar_record(consumer, hostile_data=True))
    notifications = 0
    original_notify = pump.condition.notify_all

    def counting_notify() -> None:
        nonlocal notifications
        notifications += 1
        original_notify()

    pump.condition.notify_all = counting_notify  # type: ignore[method-assign]
    try:
        with pytest.raises(QueueError):
            if with_ack:
                backend.pop_with_ack("jobs")
            else:
                backend.pop("jobs")

        assert backend._last_msg is None
        assert backend._last_delivery is None
        assert backend._in_flight == set()
        assert not pump.records
        assert notifications >= 1
    finally:
        backend.disconnect()


def test_rocketmq_hostile_payload_extraction_leaves_no_legacy_state(
    mocker: Any,
) -> None:
    class _HostileMessage:
        @property
        def body(self) -> bytes:
            raise RuntimeError("hostile rocketmq payload")

    backend, _producer, consumer = _rocketmq_connected()
    hostile = _HostileMessage()
    mocker.patch.object(
        backend, "_receive_delivery", return_value=(hostile, consumer, 1)
    )
    try:
        with pytest.raises(QueueError):
            backend.pop("jobs")
        assert backend._last_msg is None
        assert backend._last_delivery is None

        with pytest.raises(QueueError):
            backend.pop_with_ack("jobs")
        assert backend._last_msg is None
        assert backend._last_delivery is None
        consumer.ack.assert_not_called()
    finally:
        backend.disconnect()


# ---------------------------------------------------------------------------
# Receive pump bootstrap and reentrant subscribe callbacks
# ---------------------------------------------------------------------------


def test_pulsar_subscribe_returning_none_retires_pump_and_recovers(
    mocker: Any,
) -> None:
    subscribe_started = threading.Event()
    release_subscribe = threading.Event()
    subscribe_calls = 0

    def subscribe(*_args: Any, **_kwargs: Any) -> Any:
        nonlocal subscribe_calls
        subscribe_calls += 1
        if subscribe_calls == 1:
            subscribe_started.set()
            assert release_subscribe.wait(5.0)
            return None
        return consumer

    consumer = MagicMock(name="pulsar-consumer")
    consumer.receive.side_effect = pulsar_module.pulsar.Timeout("empty")
    client = MagicMock(name="pulsar-client")
    client.subscribe.side_effect = subscribe
    mocker.patch.object(pulsar_module.pulsar, "Client", return_value=client)
    backend = PulsarBackend(PulsarSettings())
    backend.connect()
    try:
        # The first non-blocking poll starts a pump whose subscribe call is
        # still in flight, so it deterministically returns None before failure.
        assert backend.pop("jobs", timeout=0) is None
        assert subscribe_started.wait(5.0)
        first_pump = backend._receive_pumps["scrapy-jobs"]
        release_subscribe.set()
        assert _wait_until(lambda: first_pump.failed)

        with pytest.raises(QueueError):
            backend.pop("jobs", timeout=0.2)

        assert backend.pop("jobs", timeout=0) is None
        second_pump = backend._receive_pumps["scrapy-jobs"]
        assert second_pump is not first_pump
        assert _wait_until(lambda: second_pump.consumer is consumer)
        assert client.subscribe.call_count == 2
    finally:
        backend.disconnect()


def test_pulsar_reentrant_disconnect_during_subscribe_defers_client_close(
    mocker: Any,
) -> None:
    events: list[str] = []
    close_started = threading.Event()
    stale_consumer = MagicMock(name="stale-subscribe-consumer")

    def close_consumer() -> None:
        events.append("consumer")
        close_started.set()

    stale_consumer.close.side_effect = close_consumer
    client = MagicMock(name="pulsar-client")

    def close_client() -> None:
        events.append("client")

    client.close.side_effect = close_client

    def subscribe_and_disconnect(*_args: Any, **_kwargs: Any) -> Any:
        backend.disconnect()
        return stale_consumer

    client.subscribe.side_effect = subscribe_and_disconnect
    mocker.patch.object(pulsar_module.pulsar, "Client", return_value=client)
    backend = PulsarBackend(PulsarSettings())
    backend.connect()

    assert backend.pop("jobs", timeout=1.0) is None
    assert close_started.wait(timeout=1.0)
    assert _wait_until(lambda: "client" in events)
    assert events == ["consumer", "client"]
    stale_consumer.close.assert_called_once_with()
    client.close.assert_called_once_with()
    assert backend._deferred_receive_clients == {}
    assert backend._consumer_retirements == {}


# ---------------------------------------------------------------------------
# SDK None returns, mutable settings validation, malformed depth counts
# ---------------------------------------------------------------------------


def test_pulsar_connect_rejects_none_client(mocker: Any) -> None:
    mocker.patch.object(pulsar_module.pulsar, "Client", return_value=None)
    backend = PulsarBackend(PulsarSettings())

    with pytest.raises(BackendConnectionError) as exc_info:
        backend.connect()

    assert str(exc_info.value) == "Failed to connect to Pulsar."
    assert backend.is_connected() is False
    assert backend._client is None
    assert backend._connection_snapshot is None
    assert backend._lifecycle_generation == 0
    assert backend._generation_gate.current is None


def test_sqs_connect_rejects_none_client(mocker: Any) -> None:
    session = mocker.MagicMock(name="sqs-session")
    session.client.return_value = None
    mocker.patch.object(sqs_module.boto3.session, "Session", return_value=session)
    backend = SqsBackend(SqsSettings())

    with pytest.raises(BackendConnectionError) as exc_info:
        backend.connect()

    assert str(exc_info.value) == "Failed to create SQS client."
    assert backend.is_connected() is False
    assert backend._generation is None
    assert backend._client is None


def test_rocketmq_connect_revalidates_mutated_consumer_group_before_sdk(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = RocketMQSettings()
    object.__setattr__(settings, "consumer_group", "bad group")
    backend = RocketMQBackend(settings)

    stub = ModuleType("rocketmq")

    def forbidden(*_args: object, **_kwargs: object) -> object:
        raise AssertionError("RocketMQ SDK must not be touched for invalid settings")

    for name in (
        "ClientConfiguration",
        "Credentials",
        "Producer",
        "SimpleConsumer",
        "Message",
    ):
        setattr(stub, name, forbidden)
    monkeypatch.setitem(sys.modules, "rocketmq", stub)

    with pytest.raises(ConfigurationError) as raised:
        backend.connect()

    assert raised.value.setting_name == "consumer_group"
    assert str(raised.value) == "RocketMQ consumer_group must be a non-empty string."


class _HostileStr(str):
    def __str__(self) -> str:
        raise AssertionError("hostile str conversion invoked")


class _HostileInt(int):
    called = False

    def __le__(self, _other: object) -> bool:  # type: ignore[override]
        type(self).called = True
        raise AssertionError("hostile integer comparison invoked")

    __ge__ = __le__
    __lt__ = __le__
    __gt__ = __le__


@pytest.mark.parametrize(
    ("field", "value", "setting_name"),
    [
        ("queue_name_prefix", _HostileStr("scrapy-"), "queue_name_prefix"),
        ("mode", "standalone", "mode"),
        ("queue_name_generation", "v2", "queue_name_generation"),
    ],
)
def test_sqs_snapshot_rejects_hostile_mutated_scalars(
    field: str, value: object, setting_name: str
) -> None:
    settings = SqsSettings()
    object.__setattr__(settings, field, value)
    backend = SqsBackend(settings)

    with pytest.raises(ConfigurationError) as raised:
        backend._capture_connection_snapshot()

    assert raised.value.setting_name == setting_name


def test_sqs_snapshot_rejects_hostile_visibility_timeout_without_comparison() -> None:
    _HostileInt.called = False
    settings = SqsSettings()
    object.__setattr__(settings, "visibility_timeout", _HostileInt(300))
    backend = SqsBackend(settings)

    with pytest.raises(ConfigurationError) as raised:
        backend._capture_connection_snapshot()

    assert raised.value.setting_name == "visibility_timeout"
    assert _HostileInt.called is False


@pytest.mark.parametrize(
    "bad_count",
    [True, -1, 1.5, " 1", "1.0", "not-a-number", None, "²"],
)
def test_sqs_queue_len_rejects_malformed_depth_counts(
    mocker: Any, bad_count: object
) -> None:
    backend, client = _sqs_connected(mocker)
    client.get_queue_attributes.return_value = {
        "Attributes": {
            "ApproximateNumberOfMessages": "1",
            "ApproximateNumberOfMessagesNotVisible": bad_count,
            "ApproximateNumberOfMessagesDelayed": "2",
        }
    }
    try:
        with pytest.raises(QueueError) as exc_info:
            backend.queue_len("jobs")
        assert exc_info.value.operation == "queue_len"
    finally:
        backend.disconnect()


def test_sqs_queue_len_accepts_exact_nonnegative_integer_counts(mocker: Any) -> None:
    backend, client = _sqs_connected(mocker)
    client.get_queue_attributes.return_value = {
        "Attributes": {
            "ApproximateNumberOfMessages": 1,
            "ApproximateNumberOfMessagesNotVisible": "2",
            "ApproximateNumberOfMessagesDelayed": "3",
        }
    }
    try:
        assert backend.queue_len("jobs") == 6
    finally:
        backend.disconnect()


# ---------------------------------------------------------------------------
# Aliased handles close exactly once
# ---------------------------------------------------------------------------


def test_pulsar_disconnect_deduplicates_aliased_consumers() -> None:
    backend = PulsarBackend(PulsarSettings())
    client = MagicMock(name="pulsar-client")
    shared = MagicMock(name="shared-consumer")
    backend._client = client
    backend._lifecycle_generation = 1
    backend._consumers = {"scrapy-a": shared, "scrapy-b": shared}
    backend._consumer = shared
    backend._subscribed_topic = "scrapy-a"
    backend._connection_snapshot = backend._capture_connection_snapshot()
    with backend._lifecycle_lock:
        backend._publish_generation_locked()

    backend.disconnect()

    shared.close.assert_called_once_with()
    client.close.assert_called_once_with()


def test_rocketmq_disconnect_deduplicates_aliased_client_handles() -> None:
    backend = RocketMQBackend(RocketMQSettings())
    shared = MagicMock(name="shared-client", is_running=True)
    backend._producer = shared
    backend._consumer = shared
    backend._consumer_generation = 1
    with backend._connection_lock:
        backend._publish_generation_locked()

    backend.disconnect()

    shared.shutdown.assert_called_once_with()


# ---------------------------------------------------------------------------
# Token state machine property (one terminal broker action, failures retryable)
# ---------------------------------------------------------------------------


def _token_for_kind(kind: str, owner: object) -> Any:
    if kind == "sqs":
        return _SqsAckToken(
            "https://sqs/test",
            "rh-1",
            generation_key=object(),
            queue_epoch=0,
            owner=owner,
        )
    if kind == "pulsar":
        return _PulsarAckToken(
            "message-id", "scrapy-jobs", object(), generation=1, owner=owner
        )
    return _RocketMQAckToken(object(), object(), 1, owner=owner)


def _settle_token(token: Any, operation: Any) -> bool:
    if isinstance(token, _SqsAckToken):

        def sqs_operation() -> str:
            operation()
            return "acked"

        return token._settle(sqs_operation)
    return token._settle("acked", operation)


@pytest.mark.parametrize("kind", ["sqs", "pulsar", "rocketmq"])
def test_token_owner_is_recorded_for_runtime_tokens(kind: str) -> None:
    owner = object()
    token = _token_for_kind(kind, owner)
    assert token._owner is owner
    assert token._settlement_state == "pending"


@hypothesis_settings(max_examples=60, deadline=None)
@given(
    kind=st.sampled_from(["sqs", "pulsar", "rocketmq"]),
    outcomes=st.lists(st.booleans(), max_size=10),
)
def test_token_settlement_is_one_shot_and_failures_remain_retryable(
    kind: str, outcomes: list[bool]
) -> None:
    token = _token_for_kind(kind, object())
    terminal = False
    for succeeds in outcomes:
        calls: list[int] = []

        def operation(succeeds: bool = succeeds, calls: list[int] = calls) -> None:
            calls.append(1)
            if not succeeds:
                raise RuntimeError("broker failure")

        if terminal:
            assert _settle_token(token, operation) is False
            assert calls == []
            assert token._settlement_state == "acked"
            continue
        try:
            settled = _settle_token(token, operation)
        except RuntimeError:
            assert calls == [1]
            assert token._settlement_state == "pending"
            continue
        assert settled is True
        assert calls == [1]
        assert token._settlement_state == "acked"
        terminal = True


@hypothesis_settings(max_examples=40, deadline=None)
@given(
    st.integers(min_value=0, max_value=10**9),
    st.integers(min_value=0, max_value=10**9),
    st.integers(min_value=0, max_value=10**9),
)
def test_sqs_depth_count_parser_accepts_decimal_strings(
    visible: int, in_flight: int, delayed: int
) -> None:
    assert sqs_module._parse_sqs_depth_count(str(visible)) == visible
    assert sqs_module._parse_sqs_depth_count(str(in_flight)) == in_flight
    assert sqs_module._parse_sqs_depth_count(str(delayed)) == delayed


# ---------------------------------------------------------------------------
# Reentrant clear-before-send barrier does not deadlock
# ---------------------------------------------------------------------------


def test_sqs_reentrant_clear_from_send_callback_fails_without_deadlock(
    mocker: Any,
) -> None:
    backend, client = _sqs_connected(mocker)
    sleep = mocker.patch("scrapy_extension.backends.sqs.time.sleep")

    def send_callback(**_kwargs: object) -> None:
        backend.clear_queue("jobs")

    client.send_message.side_effect = send_callback
    try:
        error = _run_with_deadline(lambda: backend.push("jobs", b"payload"))
        assert isinstance(error, QueueError)
        client.purge_queue.assert_not_called()
        sleep.assert_not_called()
        lifecycle = backend._generation.queue_lifecycles["https://sqs/test"]
        assert lifecycle._active_operations == 0
        assert lifecycle._active_threads == {}
        assert lifecycle._clearing is False
        assert lifecycle._clearing_owner is None
    finally:
        backend.disconnect()


def test_sqs_reentrant_push_from_purge_callback_fails_without_deadlock(
    mocker: Any,
) -> None:
    backend, client = _sqs_connected(mocker)
    sleep = mocker.patch("scrapy_extension.backends.sqs.time.sleep")

    def purge_callback(**_kwargs: object) -> None:
        backend.push("jobs", b"during-purge")

    client.purge_queue.side_effect = purge_callback
    try:
        error = _run_with_deadline(lambda: backend.clear_queue("jobs"))
        assert isinstance(error, QueueError)
        client.send_message.assert_not_called()
        sleep.assert_called_once_with(sqs_module._SQS_PURGE_WINDOW_SECONDS)
        lifecycle = backend._generation.queue_lifecycles["https://sqs/test"]
        assert lifecycle._active_operations == 0
        assert lifecycle._active_threads == {}
        assert lifecycle._clearing is False
    finally:
        backend.disconnect()
