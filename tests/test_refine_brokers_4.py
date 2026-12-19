"""Round-4 regression tests for broker timeout, pump, and abort ownership fences."""

from __future__ import annotations

import math
import threading
import time
from unittest.mock import MagicMock

import pytest

from scrapy_extension.backends.kafka import KafkaBackend, _validate_pop_arguments
from scrapy_extension.backends.pulsar import PulsarBackend
from scrapy_extension.backends.rocketmq import RocketMQBackend
from scrapy_extension.settings import (
    KafkaSettings,
    PulsarSettings,
    RocketMQSettings,
)


@pytest.fixture(autouse=True)
def _authorize_legacy_remote_kafka_fixtures(monkeypatch) -> None:
    monkeypatch.setenv("SCRAPY_KAFKA_ALLOW_REMOTE_PLAINTEXT", "true")


def _wait_until(predicate, timeout: float = 2.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        threading.Event().wait(0.005)
    return bool(predicate())


def _capture_error(errors: list[BaseException], operation) -> None:
    try:
        operation()
    except BaseException as error:  # pragma: no cover - assertion aid
        errors.append(error)


class _HostileTimeout(float):
    """Float subclass that fails loudly if arithmetic or repr is attempted."""

    def __mul__(self, _other: object) -> object:
        raise AssertionError("hostile timeout multiplication invoked")

    __rmul__ = __mul__

    def __float__(self) -> float:
        raise AssertionError("hostile timeout conversion invoked")

    def __repr__(self) -> str:
        raise AssertionError("hostile timeout repr invoked")


def test_kafka_pop_validator_overflow_message_is_static() -> None:
    """A huge finite timeout must not echo its repr in the validation error."""
    with pytest.raises(ValueError) as exc_info:
        _validate_pop_arguments(None, "jobs", 1e308)

    assert str(exc_info.value) == "timeout must be a finite non-negative number"


@pytest.mark.parametrize(
    "timeout",
    [_HostileTimeout(1.0), 10**400, math.inf, True, object()],
    ids=["hostile-subclass", "huge-int", "infinity", "bool", "object"],
)
def test_kafka_poll_record_rejects_invalid_timeout_without_untrusted_methods(
    timeout: object,
) -> None:
    """Direct poll calls validate before arithmetic and never echo repr."""
    backend = KafkaBackend(KafkaSettings())
    consumer = MagicMock(name="kafka-consumer")
    backend._consumer = consumer
    backend._subscribed_topic = backend._topic_name("jobs")

    with pytest.raises(ValueError) as exc_info:
        backend._poll_record_unlocked("jobs", timeout)  # type: ignore[arg-type]

    assert str(exc_info.value) == "timeout must be a finite non-negative number"
    consumer.poll.assert_not_called()


def test_rocketmq_pump_self_clear_releases_stale_stop_event() -> None:
    """A pump that exits before disconnect joins it clears its stop reference."""
    backend = RocketMQBackend(RocketMQSettings())
    producer = MagicMock(name="producer", is_running=True)
    consumer = MagicMock(name="consumer", is_running=True)
    backend._producer = producer
    backend._consumer = consumer
    backend._consumer_generation = 1

    receive_entered = threading.Event()
    release_receive = threading.Event()
    shutdown_entered = threading.Event()
    release_shutdown = threading.Event()

    def receive(_maximum: int, _lease: int) -> list[object]:
        receive_entered.set()
        assert release_receive.wait(timeout=2.0)
        return []

    def shutdown() -> None:
        shutdown_entered.set()
        assert release_shutdown.wait(timeout=2.0)

    consumer.receive.side_effect = receive
    consumer.shutdown.side_effect = shutdown
    disconnect_errors: list[BaseException] = []
    disconnect_thread: threading.Thread | None = None
    try:
        assert backend.pop("jobs", timeout=0) is None
        assert receive_entered.wait(timeout=1.0)
        worker = backend._receive_worker
        assert worker is not None
        assert backend._receive_stop is not None

        disconnect_thread = threading.Thread(
            target=lambda: _capture_error(disconnect_errors, backend.disconnect),
            name="rocketmq-disconnect-helper",
        )
        disconnect_thread.start()
        assert shutdown_entered.wait(timeout=1.0)
        release_receive.set()
        # The pump self-clears its worker before the detached shutdown returns.
        assert _wait_until(lambda: backend._receive_worker is None)
        assert backend._receive_stop is None
        release_shutdown.set()
        disconnect_thread.join(timeout=2.0)
        assert not disconnect_thread.is_alive()
        assert disconnect_errors == []
        assert backend._receive_worker is None
        assert backend._receive_stop is None
        assert not worker.is_alive()
    finally:
        release_receive.set()
        release_shutdown.set()
        if disconnect_thread is not None and disconnect_thread.ident is not None:
            disconnect_thread.join(timeout=2.0)


def test_pulsar_abort_failed_connect_leaves_replacement_owned_client_untouched() -> (
    None
):
    """A stale connect abort after reconnect must not close the old client again."""
    backend = PulsarBackend(PulsarSettings())
    old_client = MagicMock(name="old-client")
    replacement = MagicMock(name="replacement-client")
    backend._client = replacement
    backend._lifecycle_generation = 7
    backend._in_flight_overflow_warned = True

    assert backend._abort_failed_connect(old_client, 6) == 0

    old_client.close.assert_not_called()
    replacement.close.assert_not_called()
    assert backend._client is replacement
    assert backend._lifecycle_generation == 7
    assert backend._in_flight_overflow_warned is True
