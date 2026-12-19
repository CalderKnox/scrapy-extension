"""Round-6 regression tests for broker retirement, timeout, and snapshot fences."""

from __future__ import annotations

import sys
import threading
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest

import scrapy_extension.backends.pulsar as pulsar_module
import scrapy_extension.backends.rocketmq as rocketmq_module
from scrapy_extension.backends.pulsar import (
    PulsarBackend,
    _PulsarReceivePump,
)
from scrapy_extension.backends.rocketmq import RocketMQBackend
from scrapy_extension.exceptions import ConfigurationError
from scrapy_extension.settings import PulsarSettings, RocketMQSettings


def test_pulsar_fallback_started_retirement_is_not_reclosed_by_pump_shutdown(
    mocker: Any,
) -> None:
    """A low-level started retirement owns its close; pump shutdown must not repeat it."""
    backend = PulsarBackend(PulsarSettings())
    client = MagicMock(name="pulsar-client")
    consumer = MagicMock(name="pulsar-consumer")
    backend._client = client
    backend._lifecycle_generation = 1
    pump = _PulsarReceivePump(
        topic="scrapy-jobs",
        client=client,
        snapshot=backend._capture_connection_snapshot(),
        generation=1,
        capacity=1,
        consumer=consumer,
    )
    backend._receive_pumps[pump.topic] = pump
    backend._consumers[pump.topic] = consumer
    backend._consumer = consumer
    backend._subscribed_topic = pump.topic
    client.subscribe.return_value = None

    real_start = threading.Thread.start
    start_error = RuntimeError("retirement thread start failed")

    def fail_start(worker: threading.Thread) -> None:
        if worker.name == "pulsar-failed-consumer-retirement":
            raise start_error
        real_start(worker)

    fallback_calls: list[tuple[Any, tuple[Any, ...]]] = []

    def capture_fallback(target: Any, args: tuple[Any, ...]) -> None:
        fallback_calls.append((target, args))

    mocker.patch.object(pulsar_module.Thread, "start", fail_start)
    mocker.patch.object(backend, "_thread_definitely_unstarted", return_value=True)
    mocker.patch.object(pulsar_module, "start_new_thread", side_effect=capture_fallback)

    retirement = backend._start_consumer_retirement_locked(pump, consumer)
    assert retirement.worker is None
    assert len(fallback_calls) == 1

    # The pump reaches its finally block before the fallback thread runs. It no
    # longer owns this close, so the consumer must only be closed once, by the
    # fallback target.
    backend._run_receive_pump(pump)
    consumer.close.assert_not_called()

    target, args = fallback_calls[0]
    target(*args)
    consumer.close.assert_called_once_with()
    assert retirement.completed.is_set()


def test_pulsar_large_finite_pop_timeout_is_sliced(mocker: Any) -> None:
    """A valid large timeout must not overflow platform condition waits."""
    backend = PulsarBackend(PulsarSettings())
    client = MagicMock(name="pulsar-client")
    consumer = MagicMock(name="pulsar-consumer")
    backend._client = client
    backend._lifecycle_generation = 1
    backend._consumers["scrapy-jobs"] = consumer
    backend._consumer = consumer
    backend._subscribed_topic = "scrapy-jobs"
    pump = _PulsarReceivePump(
        topic="scrapy-jobs",
        client=client,
        snapshot=backend._capture_connection_snapshot(),
        generation=1,
        capacity=1,
        consumer=consumer,
    )
    backend._receive_pumps[pump.topic] = pump

    now = [1_000.0]
    mocker.patch.object(pulsar_module, "monotonic", side_effect=lambda: now[0])
    waits: list[float | None] = []

    def fake_wait(timeout: float | None = None) -> bool:
        waits.append(timeout)
        now[0] = 1e12
        return False

    mocker.patch.object(pump.condition, "wait", side_effect=fake_wait)

    assert backend.pop("jobs", timeout=1e10) is None
    assert waits
    assert waits[0] is not None
    assert 0 < waits[0] <= pulsar_module._PULSAR_WAIT_SLICE_SECONDS


def test_rocketmq_large_finite_pop_timeout_is_sliced(mocker: Any) -> None:
    """A valid large timeout must not overflow platform condition waits."""
    backend = RocketMQBackend(RocketMQSettings())
    producer = MagicMock(name="producer", is_running=True)
    consumer = MagicMock(name="consumer", is_running=True)
    backend._producer = producer
    backend._consumer = consumer
    backend._consumer_generation = 1
    with backend._connection_lock:
        backend._publish_generation_locked()
    backend._selected_topic = "scrapy-queue_jobs"
    backend._receive_consumer = consumer
    backend._receive_generation = 1
    backend._receive_snapshot = backend._operation_snapshot()
    backend._receive_stop = threading.Event()
    mocker.patch.object(backend, "_start_receive_worker_locked")

    now = [1_000.0]
    mocker.patch.object(
        rocketmq_module,
        "time",
        SimpleNamespace(monotonic=lambda: now[0]),
    )
    waits: list[float | None] = []

    def fake_wait(timeout: float | None = None) -> bool:
        waits.append(timeout)
        now[0] = 1e12
        return False

    mocker.patch.object(backend._receive_condition, "wait", side_effect=fake_wait)

    assert backend.pop("jobs", timeout=1e10) is None
    assert waits
    assert waits[0] is not None
    assert 0 < waits[0] <= rocketmq_module._RECEIVE_WAIT_SLICE_SECONDS


@pytest.mark.parametrize(
    ("field", "value", "setting", "message"),
    [
        (
            "max_message_size",
            0,
            "max_message_size",
            "RocketMQ max_message_size must be a positive integer.",
        ),
        (
            "max_message_size",
            -1,
            "max_message_size",
            "RocketMQ max_message_size must be a positive integer.",
        ),
        (
            "max_message_size",
            "1024",
            "max_message_size",
            "RocketMQ max_message_size must be a positive integer.",
        ),
        (
            "max_message_size",
            True,
            "max_message_size",
            "RocketMQ max_message_size must be a positive integer.",
        ),
        (
            "invisible_duration",
            9,
            "invisible_duration",
            "RocketMQ invisible_duration must be an integer between 10 and 43200 seconds.",
        ),
        (
            "invisible_duration",
            43_201,
            "invisible_duration",
            "RocketMQ invisible_duration must be an integer between 10 and 43200 seconds.",
        ),
        (
            "invisible_duration",
            "300",
            "invisible_duration",
            "RocketMQ invisible_duration must be an integer between 10 and 43200 seconds.",
        ),
        (
            "invisible_duration",
            True,
            "invisible_duration",
            "RocketMQ invisible_duration must be an integer between 10 and 43200 seconds.",
        ),
        (
            "consumer_group",
            "",
            "consumer_group",
            "RocketMQ consumer_group must be a non-empty string.",
        ),
        (
            "consumer_group",
            "   ",
            "consumer_group",
            "RocketMQ consumer_group must be a non-empty string.",
        ),
        (
            "consumer_group",
            123,
            "consumer_group",
            "RocketMQ consumer_group must be a non-empty string.",
        ),
    ],
)
def test_rocketmq_connect_revalidates_mutable_generation_settings(
    monkeypatch: pytest.MonkeyPatch,
    field: str,
    value: object,
    setting: str,
    message: str,
) -> None:
    """Mutated settings are rejected before any SDK client is constructed."""
    settings = RocketMQSettings()
    object.__setattr__(settings, field, value)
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

    assert raised.value.setting_name == setting
    assert str(raised.value) == message
