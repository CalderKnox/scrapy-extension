"""Round-8 regression tests for Kafka lifecycle, settlement, and validation."""

from __future__ import annotations

import traceback
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest
from hypothesis import given
from hypothesis import settings as hypothesis_settings
from hypothesis import strategies as st
from kafka import TopicPartition
from kafka.structs import OffsetAndMetadata

from scrapy_extension.backends.kafka import (
    KafkaBackend,
    _KafkaAckToken,
    _KafkaGenerationHandles,
)
from scrapy_extension.exceptions import BackendConnectionError, QueueError
from scrapy_extension.settings import KafkaSettings


def _backend() -> KafkaBackend:
    return KafkaBackend(KafkaSettings())


def _published(backend: KafkaBackend, mocker: Any):
    producer = mocker.MagicMock(name="kafka-producer")
    admin = mocker.MagicMock(name="kafka-admin")
    backend._producer = producer
    backend._admin_client = admin
    backend._publish_generation_locked()
    generation = backend._generation_gate.current
    assert generation is not None
    return producer, admin, generation


def _record(
    topic: str = "scrapy-jobs",
    offset: int = 0,
    partition: int = 0,
    value: bytes = b"payload",
) -> SimpleNamespace:
    return SimpleNamespace(topic=topic, offset=offset, partition=partition, value=value)


class _InterruptingAssignmentBackend(KafkaBackend):
    """Interrupt the second half of producer/admin mirror publication."""

    def __init__(self, config: KafkaSettings) -> None:
        object.__setattr__(self, "_interrupt_admin_assignment", False)
        super().__init__(config)

    def __setattr__(self, name: str, value: Any) -> None:
        if name == "_admin_client" and getattr(
            self, "_interrupt_admin_assignment", False
        ):
            object.__setattr__(self, "_interrupt_admin_assignment", False)
            raise KeyboardInterrupt("admin assignment interrupted")
        super().__setattr__(name, value)


def test_snapshot_rejects_unrepresentable_request_timeout_before_sdk_io(
    mocker: Any,
) -> None:
    """An overflowing positive request timeout fails configuration, not as indeterminate."""
    from scrapy_extension.exceptions import ConfigurationError

    backend = _backend()
    validated = KafkaSettings().model_copy(update={"request_timeout_ms": 10**400})
    mocker.patch.object(KafkaSettings, "model_validate", return_value=validated)
    producer = mocker.patch("scrapy_extension.backends.kafka.KafkaProducer")
    admin = mocker.patch("scrapy_extension.backends.kafka.KafkaAdminClient")

    with pytest.raises(ConfigurationError) as exc_info:
        backend.connect()

    assert exc_info.value.setting_name == "request_timeout_ms"
    producer.assert_not_called()
    admin.assert_not_called()


@pytest.mark.parametrize("method", ["_connect_standalone", "_connect_cluster"])
def test_connect_fence_interrupt_after_both_constructions_closes_both(
    mocker: Any, method: str
) -> None:
    """An interrupt during fence checks cannot leak either private candidate."""
    config = (
        KafkaSettings(mode="cluster", cluster_brokers=["localhost:9092"])
        if method == "_connect_cluster"
        else KafkaSettings()
    )
    backend = KafkaBackend(config)
    producer = mocker.MagicMock(name="candidate-producer")
    admin = mocker.MagicMock(name="candidate-admin")
    mocker.patch("scrapy_extension.backends.kafka.KafkaProducer", return_value=producer)
    mocker.patch("scrapy_extension.backends.kafka.KafkaAdminClient", return_value=admin)
    interrupt = KeyboardInterrupt("fence interrupted")
    responses = iter([False])

    def fence() -> bool:
        try:
            return next(responses)
        except StopIteration:
            raise interrupt

    mocker.patch.object(backend, "_connect_attempt_is_fenced", side_effect=fence)

    with pytest.raises(KeyboardInterrupt) as exc_info:
        getattr(backend, method)()

    assert exc_info.value is interrupt
    producer.close.assert_called_once_with()
    admin.close.assert_called_once_with()
    assert backend._producer is None
    assert backend._admin_client is None
    assert backend._generation_gate.current is None


def test_connect_interrupt_between_mirror_assignments_closes_both_once(
    mocker: Any,
) -> None:
    """An interrupt between producer and admin assignment rolls back both."""
    backend = _InterruptingAssignmentBackend(KafkaSettings())
    producer = mocker.MagicMock(name="candidate-producer")
    admin = mocker.MagicMock(name="candidate-admin")
    mocker.patch("scrapy_extension.backends.kafka.KafkaProducer", return_value=producer)
    mocker.patch("scrapy_extension.backends.kafka.KafkaAdminClient", return_value=admin)
    backend._interrupt_admin_assignment = True

    with pytest.raises(KeyboardInterrupt, match="admin assignment interrupted"):
        backend.connect()

    producer.close.assert_called_once_with()
    admin.close.assert_called_once_with()
    assert backend._producer is None
    assert backend._admin_client is None
    assert backend._generation_gate.current is None
    assert backend.is_connected() is False


def test_connect_rejects_none_producer_without_constructing_admin(mocker: Any) -> None:
    """A malformed constructor result cannot publish a half-open generation."""
    backend = _backend()
    mocker.patch("scrapy_extension.backends.kafka.KafkaProducer", return_value=None)
    admin_factory = mocker.patch("scrapy_extension.backends.kafka.KafkaAdminClient")

    with pytest.raises(BackendConnectionError, match=r"Failed to connect to Kafka"):
        backend.connect()

    admin_factory.assert_not_called()
    assert backend._generation_gate.current is None
    assert backend.is_connected() is False


def test_connect_rejects_none_admin_client_and_closes_producer(mocker: Any) -> None:
    """A missing admin client aborts publication and closes the candidate."""
    backend = _backend()
    producer = mocker.MagicMock(name="candidate-producer")
    mocker.patch("scrapy_extension.backends.kafka.KafkaProducer", return_value=producer)
    mocker.patch("scrapy_extension.backends.kafka.KafkaAdminClient", return_value=None)

    with pytest.raises(BackendConnectionError, match=r"Failed to connect to Kafka"):
        backend.connect()

    producer.close.assert_called_once_with()
    assert backend._producer is None
    assert backend._admin_client is None
    assert backend._generation_gate.current is None
    assert backend.is_connected() is False


def test_disconnect_closes_injected_consumer_missing_from_generation_handles(
    mocker: Any,
) -> None:
    """Compatibility injection after publication is still closed by disconnect."""
    backend = _backend()
    producer, admin, generation = _published(backend, mocker)
    assert generation.value.consumer is None
    consumer = mocker.MagicMock(name="injected-consumer")
    backend._consumer = consumer

    backend.disconnect()

    consumer.close.assert_called_once_with()
    producer.close.assert_called_once_with()
    admin.close.assert_called_once_with()
    assert backend._consumer is None


def test_disconnect_closes_injected_clients_missing_from_consumer_only_handles(
    mocker: Any,
) -> None:
    """Fallback mirrors close later-injected producer/admin handles exactly once."""
    backend = _backend()
    consumer = mocker.MagicMock(name="consumer-only")
    backend._consumer = consumer
    backend._publish_generation_locked()
    producer = mocker.MagicMock(name="injected-producer")
    admin = mocker.MagicMock(name="injected-admin")
    backend._producer = producer
    backend._admin_client = admin

    backend.disconnect()

    consumer.close.assert_called_once_with()
    producer.close.assert_called_once_with()
    admin.close.assert_called_once_with()
    assert backend._generation_gate.current is None


def test_abort_partial_connect_closes_injected_clients_missing_from_handles(
    mocker: Any,
) -> None:
    """Failed-connect rollout also closes compatibility mirrors absent in handles."""
    backend = _backend()
    consumer = mocker.MagicMock(name="consumer-only")
    backend._consumer = consumer
    backend._publish_generation_locked()
    producer = mocker.MagicMock(name="injected-producer")
    admin = mocker.MagicMock(name="injected-admin")
    backend._producer = producer
    backend._admin_client = admin

    assert backend._abort_partial_connect() is False

    consumer.close.assert_called_once_with()
    producer.close.assert_called_once_with()
    admin.close.assert_called_once_with()
    assert backend._producer is None
    assert backend._consumer is None
    assert backend._admin_client is None


def test_disconnect_deduplicates_aliased_client_handles(mocker: Any) -> None:
    """An aliased handle occupying two slots is closed only once."""
    backend = _backend()
    shared = mocker.MagicMock(name="shared-client")
    backend._producer = shared
    backend._admin_client = shared

    backend.disconnect()

    shared.close.assert_called_once_with()


def test_producer_only_generation_attaches_injected_consumer_for_legacy_ack(
    mocker: Any,
) -> None:
    """An injected consumer can settle a legacy delivery after publication."""
    backend = _backend()
    _, _, generation = _published(backend, mocker)
    consumer = mocker.MagicMock(name="injected-consumer")
    backend._consumer = consumer
    backend._consumer_generation = 7
    record = _record(offset=5)
    backend._last_record = record

    backend.ack("jobs")

    consumer.commit.assert_called_once_with(
        {TopicPartition("scrapy-jobs", 0): OffsetAndMetadata(6, "")}
    )
    assert generation.value.consumer is consumer
    assert generation.value.consumer_generation == 7
    assert backend._last_record is None


def test_producer_only_generation_attaches_injected_consumer_for_nack(
    mocker: Any,
) -> None:
    """An injected consumer also receives legacy nack seeks after publication."""
    backend = _backend()
    _, _, generation = _published(backend, mocker)
    consumer = mocker.MagicMock(name="injected-consumer")
    tp = TopicPartition("scrapy-jobs", 0)
    consumer.assignment.return_value = {tp}
    backend._consumer = consumer
    backend._consumer_generation = 3
    record = _record(offset=5)
    backend._last_record = record

    backend.nack("jobs")

    consumer.seek.assert_called_once_with(tp, 5)
    assert generation.value.consumer is consumer
    assert backend._last_record is None


def test_producer_only_generation_attaches_injected_consumer_for_queue_len(
    mocker: Any,
) -> None:
    """Depth probes reuse the injected live consumer instead of spawning a temp one."""
    backend = _backend()
    _, _, generation = _published(backend, mocker)
    tp = TopicPartition("scrapy-jobs", 0)
    consumer = mocker.MagicMock(name="injected-consumer")
    consumer.assignment.return_value = {tp}
    consumer.end_offsets.return_value = {tp: 10}
    consumer.beginning_offsets.return_value = {tp: 0}
    consumer.committed.return_value = 4
    backend._consumer = consumer
    constructor = mocker.patch("scrapy_extension.backends.kafka.KafkaConsumer")

    assert backend.queue_len("jobs") == 6

    constructor.assert_not_called()
    assert generation.value.consumer is consumer


def test_producer_only_generation_pop_with_ack_and_ack_use_injected_consumer(
    mocker: Any,
) -> None:
    """A later-injected consumer's generation identity is coherent across pop/ack."""
    backend = _backend()
    _, _, generation = _published(backend, mocker)
    tp = TopicPartition("scrapy-jobs", 0)
    consumer = mocker.MagicMock(name="injected-consumer")
    consumer.poll.return_value = {tp: [_record(offset=5, value=b"item")]}
    backend._consumer = consumer
    backend._consumer_generation = 7

    value, token = backend.pop_with_ack("jobs")

    assert value == b"item"
    assert token is not None
    assert token.consumer_generation == 7
    assert generation.value.consumer is consumer
    assert generation.value.consumer_generation == 7

    backend.ack("jobs", token=token)

    consumer.commit.assert_called_once_with({tp: OffsetAndMetadata(6, "")})


def test_direct_token_ack_uses_injected_consumer_and_mirror_generation(
    mocker: Any,
) -> None:
    """Direct token settlement resolves the injected consumer generation."""
    backend = _backend()
    _, _, generation = _published(backend, mocker)
    consumer = mocker.MagicMock(name="injected-consumer")
    backend._consumer = consumer
    backend._consumer_generation = 7
    topic_partition = ("scrapy-jobs", 0)
    backend._in_flight[topic_partition] = {5}
    backend._watermarks[topic_partition] = 5
    backend._high_water[topic_partition] = 6
    backend._active_attempts[("scrapy-jobs", 0, 5)] = 1
    backend._active_attempts_by_partition[topic_partition] = {1}
    token = _KafkaAckToken(
        partition=0,
        offset=5,
        topic="scrapy-jobs",
        consumer_generation=7,
        assignment_epoch=backend._assignment_epoch,
        delivery_attempt=1,
    )

    backend.ack("jobs", token=token)

    consumer.commit.assert_called_once_with(
        {TopicPartition("scrapy-jobs", 0): OffsetAndMetadata(6, "")}
    )
    assert generation.value.consumer is consumer


def test_retired_consumerless_generation_does_not_adopt_live_consumer(
    mocker: Any,
) -> None:
    """Direct helper calls cannot mutate a retired handle with a new mirror consumer."""
    backend = _backend()
    replacement = mocker.MagicMock(name="replacement-consumer")
    backend._consumer = replacement
    generation = backend._generation_gate.publish(
        _KafkaGenerationHandles(producer=None, admin_client=None, consumer=None)
    )
    retired = backend._generation_gate.retire()
    assert retired is generation
    retired.value.retired = True

    with pytest.raises(QueueError, match="connection changed"):
        backend._poll_record_unlocked("jobs", 0.0, retired.value)

    assert retired.value.consumer is None
    assert backend._consumer is replacement


def test_retired_generation_does_not_fall_back_to_replacement_consumer(
    mocker: Any,
) -> None:
    """A retired generation without a consumer never settles on a new mirror."""
    backend = _backend()
    replacement = mocker.MagicMock(name="replacement-consumer")
    backend._consumer = replacement
    record = _record(offset=4)
    topic_partition = ("scrapy-jobs", 0)
    handles = _KafkaGenerationHandles(
        producer=None,
        admin_client=None,
        consumer=None,
        retired=True,
        legacy_record=record,
        active_attempts={},
        active_attempts_by_partition={},
        in_flight={topic_partition: {4}},
        watermarks={topic_partition: 4},
        high_water={topic_partition: 5},
    )

    backend._ack_unleased_unlocked("jobs", handles=handles)

    replacement.commit.assert_not_called()


class _HostileValueRecord:
    topic = "scrapy-jobs"
    partition = 0
    offset = 4

    @property
    def value(self) -> bytes:
        raise RuntimeError("hostile value access")


class _HostileAttributeRecord:
    value = b"payload"

    def __getattr__(self, name: str) -> Any:
        raise RuntimeError(f"hostile attribute access: {name}")


def test_pop_with_ack_value_failure_does_not_leave_tracked_delivery_state(
    mocker: Any,
) -> None:
    """A record whose value cannot be read cannot poison the commit watermark."""
    backend = _backend()
    tp = TopicPartition("scrapy-jobs", 0)
    consumer = mocker.MagicMock(name="consumer")
    consumer.poll.return_value = {tp: [_HostileValueRecord()]}
    backend._consumer = consumer

    with pytest.raises(QueueError) as exc_info:
        backend.pop_with_ack("jobs")

    assert str(exc_info.value) == "Failed to pop Kafka message."
    assert backend._in_flight == {}
    assert backend._watermarks == {}
    assert backend._high_water == {}
    assert backend._active_attempts == {}
    assert backend._active_attempts_by_partition == {}
    generation = backend._generation_gate.current
    assert generation is not None
    assert generation.value.in_flight == {}
    assert generation.value.active_attempts == {}


@pytest.mark.parametrize(
    "record",
    [
        SimpleNamespace(
            topic="scrapy-jobs", partition=0, offset=True, value=b"payload"
        ),
        SimpleNamespace(topic="scrapy-jobs", partition=-1, offset=0, value=b"payload"),
        SimpleNamespace(topic="scrapy-jobs", partition=0, offset=-1, value=b"payload"),
        SimpleNamespace(topic=123, partition=0, offset=0, value=b"payload"),
        SimpleNamespace(topic="", partition=0, offset=0, value=b"payload"),
        SimpleNamespace(partition=0, offset=0, value=b"payload"),
    ],
    ids=[
        "bool-offset",
        "negative-partition",
        "negative-offset",
        "int-topic",
        "empty-topic",
        "missing-topic",
    ],
)
def test_pop_with_ack_rejects_malformed_record_before_state_mutation(
    mocker: Any, record: object
) -> None:
    """Malformed delivery metadata fails closed without watermark pollution."""
    backend = _backend()
    tp = TopicPartition("scrapy-jobs", 0)
    consumer = mocker.MagicMock(name="consumer")
    consumer.poll.return_value = {tp: [record]}
    backend._consumer = consumer

    with pytest.raises(QueueError) as exc_info:
        backend.pop_with_ack("jobs")

    assert str(exc_info.value) == "Kafka returned an invalid delivery record."
    assert backend._in_flight == {}
    assert backend._watermarks == {}
    assert backend._high_water == {}
    assert backend._active_attempts == {}
    assert backend._active_attempts_by_partition == {}


def test_legacy_pop_value_failure_does_not_arm_delivery_state(mocker: Any) -> None:
    """A failed value read leaves no legacy slot or watermark cohort behind."""
    backend = _backend()
    tp = TopicPartition("scrapy-jobs", 0)
    consumer = mocker.MagicMock(name="consumer")
    consumer.poll.return_value = {tp: [_HostileValueRecord()]}
    backend._consumer = consumer

    with pytest.raises(QueueError):
        backend.pop("jobs")

    assert backend._last_record is None
    assert backend._in_flight == {}
    assert backend._watermarks == {}
    assert backend._high_water == {}
    generation = backend._generation_gate.current
    assert generation is not None
    assert generation.value.legacy_record is None


def test_legacy_pop_hostile_attribute_access_does_not_publish_slot(mocker: Any) -> None:
    """A hostile record field access cannot publish a half-registered record."""
    backend = _backend()
    tp = TopicPartition("scrapy-jobs", 0)
    consumer = mocker.MagicMock(name="consumer")
    consumer.poll.return_value = {tp: [_HostileAttributeRecord()]}
    backend._consumer = consumer

    with pytest.raises(QueueError):
        backend.pop("jobs")

    assert backend._last_record is None
    gen = backend._generation_gate.current
    assert gen is not None
    assert gen.value.legacy_record is None
    assert backend._in_flight == {}


@pytest.mark.parametrize(
    "priority",
    [
        True,
        False,
        "1",
        None,
        object(),
        float("nan"),
        float("inf"),
        float("-inf"),
        10**400,
    ],
)
def test_push_rejects_invalid_priority_before_any_topic_or_producer_io(
    mocker: Any, priority: object
) -> None:
    """Invalid priorities keep their ValueError contract and cause no SDK side effects."""
    backend = _backend()
    producer, admin, generation = _published(backend, mocker)
    admin.create_topics.side_effect = AssertionError("topic IO must not run")

    with pytest.raises(ValueError) as exc_info:
        backend.push("jobs", b"payload", priority=priority)  # type: ignore[arg-type]

    assert str(exc_info.value) == "priority must be a finite non-boolean number"
    admin.create_topics.assert_not_called()
    producer.send.assert_not_called()
    assert generation.value.known_topics == set()


def test_push_still_accepts_finite_priorities_without_sdk_if_disconnected() -> None:
    """Finite numeric priorities reach the normal disconnected backend error."""
    backend = _backend()
    for priority in (0.0, -3, 3.5, 255.0):
        with pytest.raises(QueueError, match="Failed to push Kafka message"):
            backend.push("jobs", b"payload", priority=priority)


class _ControlCloseClient:
    """Expose nested private client state from a shutdown control-exception frame."""

    def __init__(self, marker: str, control_error: BaseException) -> None:
        self.state = {"nested": [marker]}
        self.control_error = control_error
        self.close_calls = 0

    def close(self) -> None:
        self.close_calls += 1
        raise self.control_error


def test_disconnect_control_exception_drops_private_frames_and_context() -> None:
    """The exact shutdown signal escapes without Kafka backend/config frames."""
    marker = "round8-kafka-disconnect-private-marker"
    backend = KafkaBackend(
        KafkaSettings(
            bootstrap_servers=f"{marker}.example:9092",
            allow_remote_plaintext=True,
        )
    )
    control_error = KeyboardInterrupt()
    control_error.__cause__ = RuntimeError("obsolete cause")
    control_error.__context__ = RuntimeError("obsolete context")
    producer = _ControlCloseClient(marker, control_error)
    consumer = MagicMock(name="consumer")
    admin = MagicMock(name="admin")
    backend._producer = producer
    backend._consumer = consumer
    backend._admin_client = admin

    with pytest.raises(KeyboardInterrupt) as exc_info:
        backend.disconnect()

    error = exc_info.value
    assert error is control_error
    assert error.__cause__ is None
    assert error.__context__ is None
    assert error.__suppress_context__ is True
    assert producer.close_calls == 1
    consumer.close.assert_called_once_with()
    admin.close.assert_called_once_with()
    assert marker not in "".join(traceback.format_exception(error))
    trace = error.__traceback__
    while trace is not None:
        assert not trace.tb_frame.f_code.co_filename.endswith("/backends/kafka.py")
        trace = trace.tb_next


class _RecordingConsumer:
    """Minimal consumer that records commits for watermark-order properties."""

    def __init__(self, batches: list[dict[TopicPartition, list[Any]]]) -> None:
        self._batches = list(batches)
        self.commits: list[dict[TopicPartition, OffsetAndMetadata]] = []

    def subscribe(self, topics: list[str], listener: object = None) -> None:
        del topics, listener

    def poll(self, *, timeout_ms: int, max_records: int) -> dict[Any, Any]:
        del timeout_ms, max_records
        return self._batches.pop(0) if self._batches else {}

    def commit(self, offsets: dict[TopicPartition, OffsetAndMetadata]) -> None:
        self.commits.append(offsets)


@hypothesis_settings(max_examples=30, deadline=None)
@given(
    order=st.integers(min_value=1, max_value=8).flatmap(
        lambda size: st.permutations(list(range(size)))
    )
)
def test_pop_with_ack_watermark_never_skips_unacked_offsets(
    order: list[int],
) -> None:
    """Any acknowledgement permutation commits only contiguous completed offsets."""
    order = list(order)
    topic = "scrapy-jobs"
    topic_partition = TopicPartition(topic, 0)
    records = [_record(topic=topic, offset=offset) for offset in range(len(order))]
    consumer = _RecordingConsumer([{topic_partition: [record]} for record in records])
    backend = _backend()
    backend._consumer = consumer

    tokens: dict[int, _KafkaAckToken] = {}
    for record in records:
        value, token = backend.pop_with_ack("jobs")
        assert value == b"payload"
        assert isinstance(token, _KafkaAckToken)
        tokens[record.offset] = token

    completed: set[int] = set()
    expected_commits: list[int] = []
    previous = 0
    for offset in order:
        completed.add(offset)
        watermark = 0
        while watermark < len(order) and watermark in completed:
            watermark += 1
        if watermark > previous:
            expected_commits.append(watermark)
            previous = watermark
        backend.ack("jobs", token=tokens[offset])

    committed_offsets: list[int] = []
    for commit in consumer.commits:
        assert set(commit) == {topic_partition}
        committed_offsets.append(commit[topic_partition].offset)
    assert committed_offsets == expected_commits
    assert committed_offsets[-1] == len(order)
    assert backend._in_flight == {}
    assert backend._active_attempts == {}
