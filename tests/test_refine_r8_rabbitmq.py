"""Round-8 regression tests for RabbitMQ settlement, validation, and teardown."""

from __future__ import annotations

import ssl
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pika.exceptions
import pytest
from hypothesis import given
from hypothesis import settings as hypothesis_settings
from hypothesis import strategies as st

import scrapy_extension.backends.rabbitmq as rabbitmq_module
from scrapy_extension.backends.rabbitmq import RabbitMQBackend, _RabbitMQAckToken
from scrapy_extension.exceptions import (
    BackendConnectionError,
    ConfigurationError,
    QueueError,
)
from scrapy_extension.settings import RabbitMQMode, RabbitMQSettings


def _connected(
    mocker: Any,
    *,
    connection_open: bool = True,
    channel_open: bool = True,
) -> tuple[RabbitMQBackend, MagicMock, MagicMock]:
    backend = RabbitMQBackend(RabbitMQSettings())
    connection = MagicMock(name="connection", is_open=connection_open)
    channel = MagicMock(name="channel", is_open=channel_open)
    connection.channel.return_value = channel
    mocker.patch(
        "scrapy_extension.backends.rabbitmq.pika.BlockingConnection",
        return_value=connection,
    )
    backend.connect()
    return backend, connection, channel


def _activated(name: str = "gen") -> tuple[RabbitMQBackend, MagicMock, MagicMock]:
    backend = RabbitMQBackend(RabbitMQSettings())
    connection = MagicMock(name=f"{name}-connection", is_open=True)
    channel = MagicMock(name=f"{name}-channel", is_open=True)
    backend._activate_channel(connection, channel)
    return backend, connection, channel


def _deliver(channel: MagicMock, tag: int) -> None:
    channel.basic_get.return_value = (
        SimpleNamespace(delivery_tag=tag),
        None,
        b"payload",
    )


# ---------------------------------------------------------------------------
# Token identity and cross-generation settlement isolation
# ---------------------------------------------------------------------------


def test_token_from_another_backend_instance_is_ignored() -> None:
    first, _connection_a, channel_a = _activated("a")
    second, _connection_b, channel_b = _activated("b")
    # Both synthetic generations have the same numeric channel_generation.
    assert first._channel_generation == second._channel_generation
    _deliver(channel_a, 5)
    body, token = first.pop_with_ack("jobs")
    assert body == b"payload"
    assert token is not None

    second.ack("jobs", token=token)
    second.nack("jobs", token=token)
    channel_b.basic_ack.assert_not_called()
    channel_b.basic_nack.assert_not_called()
    assert token._completed is False

    first.ack("jobs", token=token)
    channel_a.basic_ack.assert_called_once_with(delivery_tag=5, multiple=False)
    assert token._completed is True


def test_token_identity_includes_generation_key() -> None:
    key_a = object()
    key_b = object()
    same_a = _RabbitMQAckToken(1, 2, "jobs", generation_key=key_a)
    same_b = _RabbitMQAckToken(1, 2, "jobs", generation_key=key_a)
    other = _RabbitMQAckToken(1, 2, "jobs", generation_key=key_b)
    manual_same = _RabbitMQAckToken(1, 2, "jobs")

    assert same_a == same_b
    assert hash(same_a) == hash(same_b)
    assert same_a != other
    assert manual_same == _RabbitMQAckToken(1, 2, "jobs")


@given(
    tag=st.integers(min_value=0, max_value=10**6),
    generation=st.integers(min_value=0, max_value=10**6),
    queue_name=st.one_of(
        st.none(), st.from_regex(r"[A-Za-z0-9._:-]{1,24}", fullmatch=True)
    ),
)
@hypothesis_settings(max_examples=25, deadline=None)
def test_token_identity_properties(
    tag: int, generation: int, queue_name: str | None
) -> None:
    first = _RabbitMQAckToken(tag, generation, queue_name)
    copy = _RabbitMQAckToken(tag, generation, queue_name)
    restarted = _RabbitMQAckToken(tag, generation + 1, queue_name)
    keyed = _RabbitMQAckToken(tag, generation, queue_name, generation_key=object())

    assert first == copy
    assert hash(first) == hash(copy)
    assert first != restarted
    assert first != keyed
    assert first != tag


def test_token_and_snapshot_reprs_redact_transport_values() -> None:
    marker = "amqp://crawler:round8-secret@rabbit.internal/vhost"
    token = _RabbitMQAckToken(9, 1, marker)
    rendered = repr(token)
    assert "round8-secret" not in rendered
    assert "rabbit.internal" not in rendered
    assert "amqp://" not in rendered

    settings = RabbitMQSettings(
        host="localhost",
        username="crawler",
        password="round8-snapshot-secret",
    )
    snapshot = RabbitMQBackend(settings)._capture_connection_snapshot()
    snapshot_repr = repr(snapshot)
    assert "round8-snapshot-secret" not in snapshot_repr
    assert "<redacted>" in snapshot_repr
    # The underlying value remains usable for the driver.
    assert str(snapshot.password) == "round8-snapshot-secret"


# ---------------------------------------------------------------------------
# Reentrant / stale settlement semantics
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("operation", "sdk_method", "other_operation", "other_sdk_method"),
    [
        ("ack", "basic_ack", "nack", "basic_nack"),
        ("nack", "basic_nack", "ack", "basic_ack"),
    ],
)
def test_reentrant_token_settlement_runs_one_broker_action(
    mocker: Any,
    operation: str,
    sdk_method: str,
    other_operation: str,
    other_sdk_method: str,
) -> None:
    backend, _connection, channel = _activated()
    _deliver(channel, 11)
    _body, token = backend.pop_with_ack("jobs")
    assert token is not None
    assert backend._pending_deliveries == {"jobs": 1}
    assert token in backend._in_flight_tags

    nested_calls: list[str] = []

    def reentrant(**_kwargs: object) -> None:
        if len(nested_calls) == 0:
            nested_calls.append("entered")
            getattr(backend, other_operation)("jobs", token=token)
            getattr(backend, operation)("jobs", token=token)

    getattr(channel, sdk_method).side_effect = reentrant
    getattr(backend, operation)("jobs", token=token)

    assert nested_calls == ["entered"]
    getattr(channel, sdk_method).assert_called_once()
    getattr(channel, other_sdk_method).assert_not_called()
    assert token._completed is True
    assert token not in backend._in_flight_tags
    assert backend._pending_deliveries == {}
    # The token remains terminal for later retries or opposite settlements.
    getattr(backend, other_operation)("jobs", token=token)
    getattr(channel, other_sdk_method).assert_not_called()


def test_token_settlement_is_retryable_after_control_interrupt() -> None:
    backend, _connection, channel = _activated()
    _deliver(channel, 12)
    _body, token = backend.pop_with_ack("jobs")
    assert token is not None
    interrupt = KeyboardInterrupt("settlement interrupted")
    channel.basic_ack.side_effect = [interrupt, None]

    with pytest.raises(KeyboardInterrupt) as raised:
        backend.ack("jobs", token=token)

    assert raised.value is interrupt
    assert token._completed is False
    assert token in backend._in_flight_tags
    assert backend._pending_deliveries == {"jobs": 1}
    with pytest.raises(QueueError, match="in-flight"):
        backend.clear_queue("jobs")

    backend.ack("jobs", token=token)
    channel.basic_ack.assert_called_with(delivery_tag=12, multiple=False)
    assert token._completed is True
    assert backend._pending_deliveries == {}


@pytest.mark.parametrize(
    ("operation", "sdk_method"),
    [("ack", "basic_ack"), ("nack", "basic_nack")],
)
def test_stale_legacy_settlement_preserves_replacement_generation_slot(
    operation: str, sdk_method: str
) -> None:
    backend, old_connection, old_channel = _activated("old")
    _deliver(old_channel, 7)
    assert backend.pop("jobs") == b"payload"
    assert backend._last_delivery_tag == 7
    assert backend._pending_deliveries == {"jobs": 1}

    replacement_channel = MagicMock(name="new-channel", is_open=True)
    replacement_connection = MagicMock(name="new-connection", is_open=True)
    replacement_channel.basic_get.return_value = (
        SimpleNamespace(delivery_tag=99),
        None,
        b"replacement",
    )

    def replace_generation_and_pop(**_kwargs: object) -> None:
        backend._activate_channel(replacement_connection, replacement_channel)
        assert backend.pop("jobs") == b"replacement"
        assert backend._last_delivery_tag == 99

    getattr(old_channel, sdk_method).side_effect = replace_generation_and_pop

    with pytest.raises(QueueError, match="connection changed during publish"):
        getattr(backend, operation)("jobs")

    # The stale settlement must not clear the replacement generation's slot.
    assert backend._last_delivery_tag == 99
    assert backend._last_delivery_queue == "jobs"
    assert backend._pending_deliveries == {"jobs": 1}
    old_channel.close.assert_called_once_with()
    old_connection.close.assert_called_once_with()
    replacement_channel.close.assert_not_called()
    replacement_connection.close.assert_not_called()

    backend.disconnect()
    replacement_channel.close.assert_called_once_with()
    replacement_connection.close.assert_called_once_with()


# ---------------------------------------------------------------------------
# Closed-generation fail-closed behavior and teardown interrupts
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("connection_open", "channel_open"),
    [(False, True), (True, False), (False, False)],
)
def test_closed_generation_rejects_broker_operations_before_sdk_calls(
    mocker: Any, connection_open: bool, channel_open: bool
) -> None:
    backend, connection, channel = _connected(mocker)
    _deliver(channel, 21)
    _body, token = backend.pop_with_ack("jobs")
    assert token is not None
    channel.queue_declare.reset_mock()
    channel.basic_get.reset_mock()
    channel.basic_publish.reset_mock()

    connection.is_open = connection_open
    channel.is_open = channel_open
    assert backend.is_connected() is False

    with pytest.raises(QueueError, match="Not connected to RabbitMQ"):
        backend.push("jobs", b"payload")
    with pytest.raises(QueueError, match="Not connected to RabbitMQ"):
        backend.pop("jobs")
    with pytest.raises(QueueError, match="Not connected to RabbitMQ"):
        backend.queue_len("jobs")
    with pytest.raises(QueueError, match="Not connected to RabbitMQ"):
        backend.clear_queue("jobs")

    channel.queue_declare.assert_not_called()
    channel.basic_get.assert_not_called()
    channel.basic_publish.assert_not_called()
    channel.queue_purge.assert_not_called()

    backend.ack("jobs", token=token)
    backend.nack("jobs", token=token)
    channel.basic_ack.assert_not_called()
    channel.basic_nack.assert_not_called()
    assert token._completed is False

    backend.disconnect()
    channel.close.assert_called_once_with()
    connection.close.assert_called_once_with()


@pytest.mark.parametrize("persistent", [False, True])
def test_disconnect_detach_interrupt_still_closes_handles_and_clears_mirrors(
    mocker: Any, persistent: bool
) -> None:
    backend, connection, channel = _connected(mocker)
    interrupt = KeyboardInterrupt("detach interrupted")
    original_detach = RabbitMQBackend._detach_handles_locked
    calls = 0

    def interrupting_detach(self: RabbitMQBackend) -> None:
        nonlocal calls
        calls += 1
        if persistent or calls == 1:
            raise interrupt
        original_detach(self)

    mocker.patch.object(RabbitMQBackend, "_detach_handles_locked", interrupting_detach)

    with pytest.raises(KeyboardInterrupt) as raised:
        backend.disconnect()

    assert raised.value is interrupt
    assert backend._connection is None
    assert backend._channel is None
    assert backend._channel_session is None
    assert backend._connection_snapshot is None
    assert backend._declared_queues == set()
    assert backend._last_delivery_tag is None
    assert backend._last_delivery_queue is None
    assert backend._in_flight_tags == set()
    assert backend._pending_deliveries == {}
    assert backend.is_connected() is False
    channel.close.assert_called_once_with()
    connection.close.assert_called_once_with()


def test_disconnect_close_control_error_still_closes_peer_handle(
    mocker: Any,
) -> None:
    backend, connection, channel = _connected(mocker)
    interrupt = KeyboardInterrupt("channel close interrupted")
    channel.close.side_effect = interrupt

    with pytest.raises(KeyboardInterrupt) as raised:
        backend.disconnect()

    assert raised.value is interrupt
    channel.close.assert_called_once_with()
    connection.close.assert_called_once_with()
    assert backend.is_connected() is False
    assert backend._channel is None
    assert backend._connection is None

    # A later teardown must not close the detached handles again.
    backend.disconnect()
    channel.close.assert_called_once_with()
    connection.close.assert_called_once_with()


# ---------------------------------------------------------------------------
# Runtime snapshot validation hardening
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("attribute", "value", "setting_name"),
    [
        ("mode", "standalone", "mode"),
        ("cluster_nodes", {"localhost:5672": 1}, "cluster_nodes"),
        ("cluster_nodes", "localhost:5672", "cluster_nodes"),
        ("virtual_host", "bad\nvhost", "virtual_host"),
        ("virtual_host", "bad vhost", "virtual_host"),
        ("heartbeat", 65536, "heartbeat"),
        ("heartbeat", True, "heartbeat"),
        ("heartbeat", "10", "heartbeat"),
        ("blocked_connection_timeout", "10", "blocked_connection_timeout"),
        ("connection_attempts", 0, "connection_attempts"),
        ("retry_delay", -1, "retry_delay"),
        ("prefetch_count", "1", "prefetch_count"),
        ("durable", 1, "durable"),
        ("auto_delete", "no", "auto_delete"),
        ("exclusive", 0, "exclusive"),
        ("max_priority", 256, "max_priority"),
        ("max_priority", True, "max_priority"),
        ("delivery_mode", 3, "delivery_mode"),
        ("delivery_mode", True, "delivery_mode"),
    ],
)
def test_snapshot_rejects_mutated_invalid_settings(
    attribute: str, value: object, setting_name: str
) -> None:
    settings = RabbitMQSettings(host="localhost", username="crawler", password="secret")
    setattr(settings, attribute, value)

    with pytest.raises(ConfigurationError) as exc_info:
        RabbitMQBackend(settings)._capture_connection_snapshot()

    assert exc_info.value.setting_name == setting_name
    assert "secret" not in str(exc_info.value)


def test_snapshot_rejects_mutated_non_string_ha_mode() -> None:
    settings = RabbitMQSettings(
        mode=RabbitMQMode.MIRRORED_QUEUES,
        ha_mode="all",
        host="localhost",
        username="crawler",
        password="secret",
    )
    settings.ha_mode = 5  # type: ignore[assignment]
    with pytest.raises(ConfigurationError) as exc_info:
        RabbitMQBackend(settings)._capture_connection_snapshot()
    assert exc_info.value.setting_name == "ha_mode"


def test_snapshot_rejects_hostile_subclasses_without_invoking_methods() -> None:
    class _HostileStr(str):
        def strip(self) -> str:
            raise AssertionError("hostile strip called")

        def __str__(self) -> str:
            raise AssertionError("hostile str called")

    class _HostileInt(int):
        def __lt__(self, _other: object) -> bool:
            raise AssertionError("hostile comparison called")

        def __index__(self) -> int:
            raise AssertionError("hostile index called")

    settings = RabbitMQSettings(host="localhost", username="crawler", password="secret")
    settings.virtual_host = _HostileStr("bad")
    with pytest.raises(ConfigurationError) as raised:
        RabbitMQBackend(settings)._capture_connection_snapshot()
    assert raised.value.setting_name == "virtual_host"

    settings = RabbitMQSettings(host="localhost", username="crawler", password="secret")
    settings.heartbeat = _HostileInt(1)
    with pytest.raises(ConfigurationError) as raised:
        RabbitMQBackend(settings)._capture_connection_snapshot()
    assert raised.value.setting_name == "heartbeat"


def test_connect_rejects_mutated_invalid_mode_before_sdk_construction(
    mocker: Any,
) -> None:
    settings = RabbitMQSettings(host="localhost", username="crawler", password="secret")
    settings.mode = "standalone"  # type: ignore[assignment]
    construction = mocker.patch(
        "scrapy_extension.backends.rabbitmq.pika.BlockingConnection"
    )

    with pytest.raises(ConfigurationError) as exc_info:
        RabbitMQBackend(settings).connect()

    assert exc_info.value.setting_name == "mode"
    assert str(exc_info.value) == "Unsupported RabbitMQ mode."
    construction.assert_not_called()


def test_ssl_verify_mode_rejects_hostile_subclass_fail_closed() -> None:
    class _HostileStr(str):
        def __eq__(self, _other: object) -> bool:
            raise AssertionError("hostile equality called")

    backend = RabbitMQBackend(RabbitMQSettings())
    assert backend._get_ssl_verify_mode(_HostileStr("CERT_NONE")) is (  # type: ignore[arg-type]
        ssl.CERT_REQUIRED
    )


# ---------------------------------------------------------------------------
# Timeout validation and slicing
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("method", ["pop", "pop_with_ack"])
@pytest.mark.parametrize(
    ("lock_delay", "acquired", "event_wait"),
    [(0.03125, True, 0.03125), (0.0625, True, None), (0.0625, False, None)],
)
def test_empty_get_charges_channel_contention_before_next_wait(
    mocker: Any,
    method: str,
    lock_delay: float,
    acquired: bool,
    event_wait: float | None,
) -> None:
    backend, connection, channel = _activated()
    clock = mocker.patch.object(rabbitmq_module, "time")
    clock.monotonic.return_value = 100.0
    lock = MagicMock()
    backend._delivery_lock = lock

    def empty(**_kwargs):
        clock.monotonic.return_value += 0.0625
        return None, None, None

    def acquire(*, blocking=True, timeout=None):
        if not blocking:
            return False
        assert timeout == 0.0625
        clock.monotonic.return_value += lock_delay
        return acquired

    def enter() -> None:
        # The old unbounded lock path also pays for contention after the get.
        if channel.basic_get.called:
            clock.monotonic.return_value += lock_delay

    channel.basic_get.side_effect = empty
    lock.__enter__.side_effect = enter
    lock.acquire.side_effect = acquire
    result = getattr(backend, method)("jobs", timeout=0.125)
    assert result == (None if method == "pop" else (None, None))
    if event_wait is None:
        connection.process_data_events.assert_not_called()
        channel.basic_get.assert_called_once()
    else:
        connection.process_data_events.assert_called_once_with(time_limit=event_wait)
        assert channel.basic_get.call_count == 2
    assert lock.acquire.call_args_list[:2] == [
        mocker.call(blocking=False),
        mocker.call(timeout=0.0625),
    ]
    assert lock.release.call_count == int(acquired)
    assert backend._generation_gate.current.active_leases == 0


@pytest.mark.parametrize("method", ["pop", "pop_with_ack"])
def test_tiny_positive_wait_preserves_delivery_on_the_final_probe(
    mocker: Any, method: str
) -> None:
    backend, connection, channel = _activated()
    clock = mocker.patch.object(rabbitmq_module, "time")
    clock.monotonic.return_value = 1_000_000.0
    channel.basic_get.side_effect = [
        (None, None, None),
        (SimpleNamespace(delivery_tag=7), None, b""),
    ]

    def advance(**_kwargs) -> None:
        clock.monotonic.return_value += 1.0

    connection.process_data_events.side_effect = advance
    result = getattr(backend, method)("jobs", timeout=1e-12)
    connection.process_data_events.assert_called_once_with(time_limit=1e-12)
    if method == "pop":
        assert result == b""
        backend.ack("jobs")
    else:
        body, token = result
        assert body == b""
        assert token is not None
        backend.ack("jobs", token=token)
    assert channel.basic_ack.call_args.kwargs["delivery_tag"] == 7
    assert backend._pending_deliveries == {}


def test_interrupted_poll_clock_releases_channel_and_generation(mocker: Any) -> None:
    backend, connection, channel = _activated()
    channel.basic_get.return_value = (None, None, None)
    clock = mocker.patch.object(rabbitmq_module, "time")
    interrupt = KeyboardInterrupt()
    clock.monotonic.side_effect = [100.0, interrupt]
    lock = MagicMock()
    backend._delivery_lock = lock
    lock.acquire.return_value = True
    with pytest.raises(KeyboardInterrupt) as caught:
        backend.pop("jobs", timeout=1.0)
    assert caught.value is interrupt
    lock.release.assert_called_once_with()
    connection.process_data_events.assert_not_called()
    assert backend._generation_gate.current.active_leases == 0


def test_large_finite_pop_timeout_is_sliced(mocker: Any) -> None:
    backend, connection, channel = _activated()
    channel.basic_get.return_value = (None, None, None)
    now = [1_000.0]
    waits: list[float] = []

    def fake_events(*, time_limit: float) -> None:
        waits.append(time_limit)
        now[0] = 1e12

    connection.process_data_events.side_effect = fake_events
    mocker.patch.object(rabbitmq_module.time, "monotonic", side_effect=lambda: now[0])
    assert backend.pop("jobs", timeout=1e10) is None
    assert waits
    assert 0 < waits[0] <= 0.05


def test_pop_rejects_hostile_timeout_before_driver_call() -> None:
    class _HostileTimeout(float):
        def __float__(self) -> float:
            raise AssertionError("hostile float conversion invoked")

        def __mul__(self, _other: object) -> object:
            raise AssertionError("hostile multiplication invoked")

        __rmul__ = __mul__

    backend, _connection, channel = _activated()
    with pytest.raises(ValueError) as exc_info:
        backend.pop("jobs", timeout=_HostileTimeout(1.0))  # type: ignore[arg-type]
    assert str(exc_info.value) == "timeout must be a finite non-negative number"
    channel.basic_get.assert_not_called()


def test_connect_error_does_not_echo_mutated_credential_or_endpoint(
    mocker: Any,
) -> None:
    marker = "round8-connect-secret"
    settings = RabbitMQSettings(
        host="localhost",
        username="crawler",
        password=marker,
    )
    mocker.patch(
        "scrapy_extension.backends.rabbitmq.pika.BlockingConnection",
        side_effect=RuntimeError(f"driver failure {marker}"),
    )
    with pytest.raises(BackendConnectionError) as exc_info:
        RabbitMQBackend(settings).connect()
    assert marker not in str(exc_info.value)
    assert marker not in repr(exc_info.value.args)
    assert exc_info.value.__cause__ is None
    assert exc_info.value.__context__ is None


def test_amqp_get_error_is_redacted_without_driver_graph(mocker: Any) -> None:
    marker = "round8-amqp-marker"
    backend, _connection, channel = _activated()
    channel.basic_get.side_effect = pika.exceptions.AMQPError(marker)

    with pytest.raises(QueueError) as exc_info:
        backend.pop(marker)

    assert marker not in str(exc_info.value)
    assert marker not in repr(exc_info.value.args)
    assert exc_info.value.__cause__ is None
    assert exc_info.value.__context__ is None
