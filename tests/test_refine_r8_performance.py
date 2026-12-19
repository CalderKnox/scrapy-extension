"""Round-8 deterministic instrumentation guards for hot-path complexity.

The assertions below use call/scan/heap/lock instrumentation instead of
wall-clock thresholds so they stay stable on slow or contended CI workers.
They guard linear or constant per-operation work and never require an
inefficient implementation to remain inefficient.

Covered hot paths:
- Time-wheel overflow drain scans, slot-minimum maintenance, and snapshot
  encoding.
- Delay heap drain work and snapshot encoding.
- Ring-buffer snapshot iteration and base64 encoding.
- Work-stealing physical-name memoization and bounded peer scans.
- Batched storage partial-failure tail requeue and retry.
- Snapshot chunked copy volume and GC candidate parsing.
- JSON codec per-leaf base64 encode/decode and single-pass dumps/loads.
- Redaction repeated-leaf classification bounds.
- Identity template placeholder resolution and request-fingerprint memoization.
- Duplicate-filter monitor delivery/bookkeeping scaling.
- Scrapy stats monitor per-pop hook work.

Measured optimization opportunities (reported, not pinned as required):
- ``TimeWheelQueueStrategy._drain_ready`` iterates the entire overflow heap on
  every pop even when no overflow entry is due, and ``_next_release_at`` scans
  every wheel slot on every pop.
- Queue snapshots encode while holding their state lock (ring-buffer plain
  lock; delay/time-wheel reentrant state lock) and time-wheel also serializes
  JSON under that lock.
- ``JSONSerializer.serialize`` eagerly clones every plain dict/list tree before
  ``json.dumps`` traverses it a second time.
- Chunked snapshot reads copy each immutable chunk buffer, then copy it again
  into the assembly bytearray and once more into the final ``bytes``.
- Redaction classifies repeated identical sensitive leaves per occurrence and
  replaces distinct values with one full-message scan each.
- Duplicate-filter telemetry allocates fence tokens/weakrefs and dispatches
  no-op hooks even for the exact ``NullMonitor``.
- ``ScrapyStatsMonitor`` acquires a reentrant hook lock and re-validates the
  immutable backpressure threshold on every depth gauge update; the deprecated
  ``queue/pop_count`` alias doubles the per-pop counter update.
- Work stealing holds its steal-cursor lock across peer backend I/O.
"""

from __future__ import annotations

import base64
import json
from collections import deque
from typing import Any
from unittest.mock import MagicMock

import pytest
from scrapy import Spider
from scrapy.http import Request

import scrapy_extension.backends._json_codec as json_codec
import scrapy_extension.dupefilter.dupefilter as dupefilter_module
import scrapy_extension.exceptions.base as exceptions_base
import scrapy_extension.monitor.stats as stats_module
import scrapy_extension.queue.strategies.delay as delay_module
import scrapy_extension.queue.strategies.ring_buffer as ring_buffer_module
import scrapy_extension.queue.strategies.time_wheel as time_wheel_module
import scrapy_extension.queue.strategies.work_stealing as work_stealing_module
import scrapy_extension.utils.identity as identity_module
import scrapy_extension.utils.request as request_utils
from scrapy_extension.backends.base import JSONSerializer
from scrapy_extension.dupefilter.dupefilter import BackendDupeFilter
from scrapy_extension.dupefilter.filters.memory_filter import MemoryMembershipFilter
from scrapy_extension.exceptions.base import _redact_message
from scrapy_extension.monitor.base import Monitor
from scrapy_extension.monitor.stats import ScrapyStatsMonitor
from scrapy_extension.queue.snapshot import SnapshotRepository
from scrapy_extension.queue.strategies.delay import DelayQueueStrategy
from scrapy_extension.queue.strategies.ring_buffer import RingBufferQueueStrategy
from scrapy_extension.queue.strategies.time_wheel import TimeWheelQueueStrategy
from scrapy_extension.queue.strategies.work_stealing import WorkStealingQueueStrategy
from scrapy_extension.storage.strategies.batched import BatchedStorageStrategy
from scrapy_extension.utils.identity import resolve_identity_template
from scrapy_extension.utils.request import request_fingerprint

_SNAPSHOT_KEY = "queue:snapshot:v3:0::1:q"


class _CountingList(list[Any]):
    """List subclass that counts how many entries callers actually iterate."""

    def __init__(self, iterable: Any = ()) -> None:
        super().__init__(iterable)
        self.iteration_items = 0

    def __iter__(self) -> Any:
        for item in super().__iter__():
            self.iteration_items += 1
            yield item


class _CountingDeque(deque[Any]):
    """Deque subclass that counts iterated entries."""

    def __init__(self, iterable: Any = ()) -> None:
        super().__init__(iterable)
        self.iteration_items = 0

    def __iter__(self) -> Any:
        for item in super().__iter__():
            self.iteration_items += 1
            yield item


class _IterationForbiddenDeque(deque[Any]):
    """Deque that fails if an append-time operation scans held entries."""

    def __iter__(self) -> Any:
        raise AssertionError("slot append scanned held entries")

    def __reversed__(self) -> Any:
        raise AssertionError("slot append scanned held entries")

    def __getitem__(self, index: Any) -> Any:
        raise AssertionError("slot append indexed held entries")


def _time_wheel(
    *, wheel_size: int = 8, clock_value: float = 0.0
) -> tuple[TimeWheelQueueStrategy, MagicMock, list[float]]:
    manager = MagicMock(name="ConnectionManager")
    backend = MagicMock(name="QueueBackend")
    backend.pop.return_value = None
    backend.queue_len.return_value = 0
    manager.get_queue_backend.return_value = backend
    clock = [clock_value]
    strategy = TimeWheelQueueStrategy(
        manager,
        wheel_size=wheel_size,
        ticks_per_second=1.0,
        clock=lambda: clock[0],
        wall_clock=lambda: 0.0,
    )
    return strategy, backend, clock


# --------------------------------------------------------------------------- time wheel


def test_time_wheel_overflow_drain_scan_is_linear_in_heap_size() -> None:
    """One pop visits the overflow heap at most once per entry (never O(n²))."""
    visits: dict[int, int] = {}
    for held in (100, 400):
        strategy, _backend, clock = _time_wheel(wheel_size=4)
        for index in range(held):
            # delay > wheel_duration (4s) routes the item to the overflow heap.
            strategy.push("q", index.to_bytes(4, "big"), delay=100.0)
        counting = _CountingList(strategy._overflow)
        strategy._overflow = counting
        clock[0] = 0.5

        assert strategy.pop("q") is None
        assert len(strategy._overflow) == held
        visits[held] = counting.iteration_items

    # Current code scans all n entries per pop; a future root-only heap check
    # reduces the scan to 0. The bound rejects quadratic rescanning while
    # remaining valid for either implementation.
    assert 0 <= visits[100] <= 100
    assert 0 <= visits[400] <= 400
    assert visits[400] <= 4 * visits[100] + 8


def test_time_wheel_slot_append_maintains_minimum_without_scanning() -> None:
    """Appending held entries is O(1) in the number already in the slot."""
    strategy, _backend, _clock = _time_wheel(wheel_size=8)
    slot = 1
    strategy._wheel[slot] = _IterationForbiddenDeque(strategy._wheel[slot])
    strategy._wheel_sequences[slot] = _IterationForbiddenDeque(
        strategy._wheel_sequences[slot]
    )

    attached = 250
    for index in range(attached):
        strategy.push("q", index.to_bytes(4, "big"), delay=1.0)

    assert len(strategy._wheel[slot]) == attached
    assert len(strategy._wheel_sequences[slot]) == attached
    assert strategy._slot_min_deadlines[slot] == 1.0


def test_time_wheel_release_lookup_scan_is_bounded_by_wheel_size() -> None:
    """Release lookup work is bounded by wheel slots, not held entries."""
    inspected_by_size: dict[int, int] = {}
    for wheel_size in (32, 128):
        strategy, _backend, _clock = _time_wheel(wheel_size=wheel_size)
        for index in range(200):
            strategy.push("q", index.to_bytes(4, "big"), delay=1.0)

        class CountingMinima(list[float | None]):
            inspected = 0

            def __iter__(self) -> Any:
                for deadline in super().__iter__():
                    self.inspected += 1
                    yield deadline

        minima = CountingMinima(strategy._slot_min_deadlines)
        strategy._slot_min_deadlines = minima
        assert strategy._next_release_at() == 1.0
        inspected_by_size[wheel_size] = minima.inspected

    # Current code scans every slot (wheel_size); a future min-heap reduces
    # this to O(log W). The bound rejects per-entry or quadratic scan growth.
    assert 0 <= inspected_by_size[32] <= 32
    assert 0 <= inspected_by_size[128] <= 128
    assert inspected_by_size[128] <= 4 * inspected_by_size[32] + 8


def test_time_wheel_snapshot_encodes_each_held_entry_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Snapshot base64-encodes every held item once and dumps one document."""
    strategy, _backend, _clock = _time_wheel(wheel_size=8)
    wheel_items = [b"wheel-" + index.to_bytes(2, "big") for index in range(12)]
    overflow_items = [b"overflow-" + index.to_bytes(2, "big") for index in range(7)]
    for index, item in enumerate(wheel_items):
        strategy.push("q", item, delay=2.0, priority=float(index))
    for item in overflow_items:
        strategy.push("q", item, delay=50.0, priority=0.0)
    expected_items = wheel_items + overflow_items

    encoded_lengths: list[int] = []
    original_b64encode = base64.b64encode

    def counting_b64encode(data: Any) -> bytes:
        encoded_lengths.append(len(data))
        return original_b64encode(data)

    dump_calls: list[int] = []
    original_dumps = json.dumps

    def counting_dumps(*args: Any, **kwargs: Any) -> Any:
        dump_calls.append(1)
        return original_dumps(*args, **kwargs)

    monkeypatch.setattr(time_wheel_module.base64, "b64encode", counting_b64encode)
    monkeypatch.setattr(time_wheel_module.json, "dumps", counting_dumps)

    snapshot = strategy.snapshot()
    assert snapshot is not None
    assert len(encoded_lengths) == len(expected_items)
    assert sum(encoded_lengths) == sum(len(item) for item in expected_items)
    assert len(dump_calls) == 1

    restored, restored_backend, restored_clock = _time_wheel(wheel_size=8)
    restored.restore(snapshot)
    assert restored.queue_len("q") == len(expected_items)
    restored_clock[0] = 2.0
    assert restored.pop("q") is None
    assert restored_backend.push.call_count == len(wheel_items)
    assert restored.queue_len("q") == len(overflow_items)


# --------------------------------------------------------------------------- delay


def test_delay_drain_pops_only_due_heap_entries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Draining k due items performs k heap pops, not a full-heap rescan."""
    manager = MagicMock(name="ConnectionManager")
    backend = MagicMock(name="QueueBackend")
    backend.pop.return_value = None
    backend.queue_len.return_value = 0
    manager.get_queue_backend.return_value = backend
    clock = [0.0]
    strategy = DelayQueueStrategy(
        manager,
        clock=lambda: clock[0],
        wall_clock=lambda: 0.0,
    )
    due_count = 30
    future_count = 40
    for index in range(future_count):
        strategy.push("q", b"future-" + index.to_bytes(2, "big"), delay=10.0)
    for index in range(due_count):
        strategy.push("q", b"due-" + index.to_bytes(2, "big"), delay=1.0)

    heap_sizes: list[int] = []
    original_heappop = delay_module.heapq.heappop

    def counting_heappop(heap: list[Any]) -> Any:
        heap_sizes.append(len(heap))
        return original_heappop(heap)

    monkeypatch.setattr(delay_module.heapq, "heappop", counting_heappop)
    clock[0] = 2.0

    assert strategy.pop("q") is None

    assert len(heap_sizes) == due_count
    assert backend.push.call_count == due_count
    assert len(strategy._holding) == future_count


def test_delay_snapshot_encodes_each_held_entry_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Snapshot base64-encodes each held entry once and dumps one document."""
    manager = MagicMock(name="ConnectionManager")
    backend = MagicMock(name="QueueBackend")
    backend.pop.return_value = None
    backend.queue_len.return_value = 0
    manager.get_queue_backend.return_value = backend
    clock = [0.0]
    strategy = DelayQueueStrategy(
        manager,
        clock=lambda: clock[0],
        wall_clock=lambda: 0.0,
    )
    held = [b"held-" + index.to_bytes(2, "big") * 8 for index in range(25)]
    for index, item in enumerate(held):
        strategy.push("q", item, delay=5.0, priority=float(index))

    encoded_lengths: list[int] = []
    original_b64encode = base64.b64encode

    def counting_b64encode(data: Any) -> bytes:
        encoded_lengths.append(len(data))
        return original_b64encode(data)

    dump_calls: list[int] = []
    original_dumps = json.dumps

    def counting_dumps(*args: Any, **kwargs: Any) -> Any:
        dump_calls.append(1)
        return original_dumps(*args, **kwargs)

    monkeypatch.setattr(delay_module.base64, "b64encode", counting_b64encode)
    monkeypatch.setattr(delay_module.json, "dumps", counting_dumps)

    snapshot = strategy.snapshot()
    assert snapshot is not None
    assert len(encoded_lengths) == len(held)
    assert sum(encoded_lengths) == sum(len(item) for item in held)
    assert len(dump_calls) == 1

    restored = DelayQueueStrategy(
        manager,
        clock=lambda: clock[0],
        wall_clock=lambda: 0.0,
    )
    restored.restore(snapshot)
    assert restored.queue_len("q") == len(held)


# --------------------------------------------------------------------------- ring buffer


def test_ring_buffer_snapshot_iterates_and_encodes_each_item_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Snapshot walks the buffer once and base64-encodes each item once."""
    strategy = RingBufferQueueStrategy(
        MagicMock(name="ConnectionManager"), capacity=500
    )
    items = [b"ring-" + index.to_bytes(2, "big") * 4 for index in range(150)]
    for item in items:
        strategy.push("q", item)

    counting_buffer = _CountingDeque(strategy._buffer)
    strategy._buffer = counting_buffer
    encoded_lengths: list[int] = []
    original_b64encode = base64.b64encode

    def counting_b64encode(data: Any) -> bytes:
        encoded_lengths.append(len(data))
        return original_b64encode(data)

    dump_calls: list[int] = []
    original_dumps = json.dumps

    def counting_dumps(*args: Any, **kwargs: Any) -> Any:
        dump_calls.append(1)
        return original_dumps(*args, **kwargs)

    monkeypatch.setattr(ring_buffer_module.base64, "b64encode", counting_b64encode)
    monkeypatch.setattr(ring_buffer_module.json, "dumps", counting_dumps)

    snapshot = strategy.snapshot()
    assert snapshot is not None
    assert counting_buffer.iteration_items == len(items)
    assert len(encoded_lengths) == len(items)
    assert sum(encoded_lengths) == sum(len(item) for item in items)
    assert len(dump_calls) == 1

    restored = RingBufferQueueStrategy(
        MagicMock(name="ConnectionManager"), capacity=500
    )
    restored.restore(snapshot)
    assert restored.queue_len("q") == len(items)
    assert [restored.pop("q") for _ in items] == items


# --------------------------------------------------------------------------- work stealing


def test_work_stealing_memoizes_names_and_bounds_peer_scan(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Empty pops probe own+peers once each and reuse memoized names."""
    manager = MagicMock(name="ConnectionManager")
    manager.backend_type = "redis"
    backend = MagicMock(name="QueueBackend")
    backend.pop.return_value = None
    backend.pop_with_ack.return_value = (None, None)
    backend.queue_len.return_value = 0
    manager.get_queue_backend.return_value = backend

    resolutions: list[object] = []
    original_resolve = work_stealing_module.physical_strategy_queue_name

    def counting_resolve(*args: Any, **kwargs: Any) -> str:
        resolutions.append(kwargs.get("discriminator"))
        return original_resolve(*args, **kwargs)

    monkeypatch.setattr(
        work_stealing_module,
        "physical_strategy_queue_name",
        counting_resolve,
    )
    peers = tuple(f"peer-{index}" for index in range(24))
    strategy = WorkStealingQueueStrategy(
        manager,
        worker_id="worker-0",
        peer_ids=peers,
        steal_timeout=0.0,
    )
    scans_per_empty_pop = len(peers) + 1

    assert strategy.pop("q") is None
    assert len(resolutions) == scans_per_empty_pop
    assert backend.pop.call_count == scans_per_empty_pop

    resolutions.clear()
    backend.pop.reset_mock()
    for _ in range(10):
        assert strategy.pop("q") is None
    assert resolutions == []
    assert backend.pop.call_count == 10 * scans_per_empty_pop

    resolutions.clear()
    backend.queue_len.reset_mock()
    assert strategy.queue_len("q") == 0
    assert backend.queue_len.call_count == scans_per_empty_pop
    assert resolutions == []
    assert len(strategy._physical_names) == scans_per_empty_pop


# --------------------------------------------------------------------------- storage batching


class _RecordingStoreBackend:
    """Storage double recording attempted and durable keys in call order."""

    def __init__(self, *, fail_on_call: int | None = None) -> None:
        self.fail_on_call = fail_on_call
        self.attempts: list[str] = []
        self.stored: list[str] = []
        self.calls = 0

    def store(self, key: str, value: bytes, ttl: int | None = None) -> None:
        del value, ttl
        self.calls += 1
        self.attempts.append(key)
        if self.fail_on_call is not None and self.calls == self.fail_on_call:
            raise RuntimeError("backend down")
        self.stored.append(key)


class _RecordingStoreMonitor(Monitor):
    """Monitor recording on_store notifications."""

    def __init__(self) -> None:
        self.stores: list[str] = []

    def on_store(self, key: str) -> None:
        self.stores.append(key)


def test_batched_flush_partial_failure_retries_only_tail() -> None:
    """A mid-batch failure requeues only the unwritten tail, never the prefix."""
    monitor = _RecordingStoreMonitor()
    backend = _RecordingStoreBackend(fail_on_call=12)
    strategy = BatchedStorageStrategy(threshold=100, monitor=monitor)
    for index in range(40):
        strategy.store(backend, f"k{index}", f"v{index}".encode())

    with pytest.raises(RuntimeError, match="backend down"):
        strategy.flush()

    assert backend.attempts == [f"k{index}" for index in range(12)]
    assert backend.stored == [f"k{index}" for index in range(11)]
    assert monitor.stores == [f"k{index}" for index in range(11)]
    assert strategy.pending == 29

    backend.fail_on_call = None
    strategy.flush()

    assert strategy.pending == 0
    assert backend.stored == [f"k{index}" for index in range(40)]
    assert monitor.stores == [f"k{index}" for index in range(40)]
    # Prefix was written once; only the failed item and tail were retried.
    assert len(backend.attempts) == 12 + 29


# --------------------------------------------------------------------------- snapshot


class _ChunkStorage:
    """In-memory storage double supporting chunk listing and call counters."""

    def __init__(self) -> None:
        self.values: dict[str, bytes] = {}
        self.store_calls = 0
        self.retrieve_calls = 0
        self.delete_calls = 0

    def store(self, key: str, value: bytes) -> None:
        self.store_calls += 1
        self.values[key] = value

    def retrieve(self, key: str) -> bytes | None:
        self.retrieve_calls += 1
        return self.values.get(key)

    def delete(self, key: str) -> bool:
        self.delete_calls += 1
        return self.values.pop(key, None) is not None

    def list_storage_keys(self, prefix: str, *, limit: int) -> list[str]:
        return sorted(key for key in self.values if key.startswith(prefix))[:limit]


def test_snapshot_chunk_copy_volume_is_linear_in_payload(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Chunked commit/read copy at most a small constant multiple of payload."""
    storage = _ChunkStorage()
    chunk_bytes = 256
    chunk_count = 64
    payload = bytes(range(256)) * chunk_count
    repository = SnapshotRepository(
        storage,
        max_bytes=len(payload) * 2,
        chunk_bytes=chunk_bytes,
    )

    original_copy = SnapshotRepository._copy_buffer
    copied_lengths: list[int] = []

    def counting_copy(value: object, maximum: int) -> tuple[bytes | None, str | None]:
        result, error = original_copy(value, maximum)
        copied_lengths.append(len(result) if result is not None else 0)
        return result, error

    monkeypatch.setattr(
        SnapshotRepository,
        "_copy_buffer",
        staticmethod(counting_copy),
    )

    repository.commit(_SNAPSHOT_KEY, payload)
    commit_calls = list(copied_lengths)
    assert len(commit_calls) <= chunk_count + 2
    assert sum(commit_calls) <= len(payload)
    assert storage.store_calls == chunk_count + 1

    copied_lengths.clear()
    read = repository.read(_SNAPSHOT_KEY)

    assert read.found is True
    assert read.state == payload
    assert len(copied_lengths) <= chunk_count + 2
    # Per chunk copy + manifest copy: bounded linearly (never per-chunk payload).
    assert sum(copied_lengths) <= len(payload) + 8192
    assert storage.retrieve_calls == chunk_count + 1


def test_snapshot_gc_parses_each_listed_chunk_once_and_respects_caps(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """GC parses each candidate at most once even across many generations."""
    storage = _ChunkStorage()
    repository = SnapshotRepository(storage, max_bytes=1024, chunk_bytes=256)
    repository.commit(_SNAPSHOT_KEY, b"state")

    generations = [f"{index:032x}" for index in range(6)]
    chunks_per_generation = 4
    for generation in generations:
        for index in range(chunks_per_generation):
            storage.values[
                SnapshotRepository._chunk_key(_SNAPSHOT_KEY, generation, index)
            ] = b"stale"

    parsed: list[str] = []
    original_parse = SnapshotRepository._parse_current_chunk_key

    def counting_parse(key: str, prefix: str) -> tuple[str, int] | None:
        parsed.append(key)
        return original_parse(key, prefix)

    monkeypatch.setattr(
        SnapshotRepository,
        "_parse_current_chunk_key",
        staticmethod(counting_parse),
    )
    listed_candidates = 1 + len(generations) * chunks_per_generation

    deleted = repository.gc(
        _SNAPSHOT_KEY,
        quiescent=True,
        max_generations=2,
        max_deletions=5,
    )

    assert deleted == 5
    assert chunks_per_generation <= len(parsed) <= listed_candidates
    assert storage.delete_calls == 5

    parsed.clear()
    remaining = repository.gc(_SNAPSHOT_KEY, quiescent=True)
    assert remaining == len(generations) * chunks_per_generation - 5
    assert chunks_per_generation <= len(parsed) <= listed_candidates
    assert storage.delete_calls == len(generations) * chunks_per_generation


# --------------------------------------------------------------------------- JSON codec


def test_json_codec_encodes_and_decodes_each_bytes_leaf_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each bytes leaf is base64-encoded/decoded once with one dumps/loads."""
    serializer = JSONSerializer()
    item_count = 120
    payload = {
        "items": [
            {
                "id": index,
                "raw": f"payload-{index}".encode(),
                "nested": [b"x"],
            }
            for index in range(item_count)
        ]
    }
    expected_leaves = item_count * 2

    encode_calls: list[int] = []
    original_b64encode = base64.b64encode

    def counting_b64encode(data: Any) -> bytes:
        encode_calls.append(len(data))
        return original_b64encode(data)

    dump_calls: list[int] = []
    original_dumps = json.dumps

    def counting_dumps(*args: Any, **kwargs: Any) -> Any:
        dump_calls.append(1)
        return original_dumps(*args, **kwargs)

    monkeypatch.setattr(json_codec.base64, "b64encode", counting_b64encode)
    monkeypatch.setattr(json_codec.json, "dumps", counting_dumps)

    wire = serializer.serialize(payload)

    assert len(encode_calls) == expected_leaves
    assert len(dump_calls) == 1

    decode_calls: list[int] = []
    original_b64decode = base64.b64decode

    def counting_b64decode(data: Any, *args: Any, **kwargs: Any) -> bytes:
        decode_calls.append(len(data))
        return original_b64decode(data, *args, **kwargs)

    load_calls: list[int] = []
    original_loads = json.loads

    def counting_loads(*args: Any, **kwargs: Any) -> Any:
        load_calls.append(1)
        return original_loads(*args, **kwargs)

    monkeypatch.setattr(json_codec.base64, "b64decode", counting_b64decode)
    monkeypatch.setattr(json_codec.json, "loads", counting_loads)

    decoded = serializer.deserialize(wire)

    assert decoded == payload
    assert len(decode_calls) == expected_leaves
    assert len(load_calls) == 1


# --------------------------------------------------------------------------- redaction


def test_redaction_repeated_leaf_classification_is_linear(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Repeated identical sensitive leaves are classified linearly, not O(n²)."""
    leaf = "password=paSS-123456"
    occurrences = 60
    config = {"items": [leaf] * occurrences}
    message = "failed: " + " ".join([leaf] * occurrences)

    classify_calls: list[int] = []
    original_looks_sensitive = exceptions_base._looks_sensitive_text

    def counting_looks_sensitive(value: object) -> bool:
        classify_calls.append(1)
        return original_looks_sensitive(value)

    monkeypatch.setattr(
        exceptions_base,
        "_looks_sensitive_text",
        counting_looks_sensitive,
    )

    rendered = _redact_message(message, config)

    assert "paSS-123456" not in rendered
    assert rendered.count("***REDACTED***") >= 1
    assert 1 <= len(classify_calls) <= occurrences


# --------------------------------------------------------------------------- identity / fingerprint


def test_identity_template_resolves_each_placeholder_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Placeholder substitution visits each match once and rescans nothing."""
    callback_calls: list[int] = []
    original_callback = identity_module._identity_placeholder_value

    def counting_callback(*args: Any, **kwargs: Any) -> str:
        callback_calls.append(1)
        return original_callback(*args, **kwargs)

    monkeypatch.setattr(
        identity_module,
        "_identity_placeholder_value",
        counting_callback,
    )

    pairs = 300
    template = "".join("{project}:{spider}:" for _ in range(pairs))
    resolved = resolve_identity_template(
        template,
        project_name="project",
        spider_name="spider",
    )

    assert resolved == "".join("project:spider:" for _ in range(pairs))
    assert len(callback_calls) == 2 * pairs

    callback_calls.clear()
    literal = resolve_identity_template(
        "{project}",
        project_name="{spider}",
        spider_name="unused",
    )
    assert literal == "{spider}"
    assert len(callback_calls) == 1


def test_request_fingerprint_resolves_scrapy_fingerprinter_once() -> None:
    """Scrapy's fingerprinter is imported/resolved once per process, not per call."""
    request_utils._scrapy_fingerprint.cache_clear()  # noqa: SLF001
    try:
        request = Request("https://example.com/fingerprint")
        fingerprints = {request_fingerprint(request) for _ in range(25)}
        cache = request_utils._scrapy_fingerprint.cache_info()  # noqa: SLF001
    finally:
        request_utils._scrapy_fingerprint.cache_clear()  # noqa: SLF001

    assert len(fingerprints) == 1
    assert len(next(iter(fingerprints))) == 40
    assert cache.misses == 1
    assert cache.hits == 24


class _CountingFingerprinter:
    """Custom fingerprinter counting admissions."""

    def __init__(self) -> None:
        self.calls = 0

    def fingerprint(self, request: Request) -> bytes:
        self.calls += 1
        return b"fp-" + request.url.encode("utf-8")


def test_dupefilter_fingerprinter_runs_once_per_admission() -> None:
    """Each admission computes exactly one fingerprint."""
    fingerprinter = _CountingFingerprinter()
    membership = MemoryMembershipFilter(maxsize=500)
    duplicate_filter = BackendDupeFilter(
        None,
        key="dedup-perf",
        fingerprinter=fingerprinter,
        membership_filter=membership,
    )
    spider = Spider(name="fingerprint-spider")
    duplicate_filter.open(spider)
    admissions = 40
    try:
        for index in range(admissions):
            request = Request(f"https://example.com/item/{index}")
            assert duplicate_filter.request_seen(request) is False
        assert fingerprinter.calls == admissions
        for index in range(admissions):
            request = Request(f"https://example.com/item/{index}")
            assert duplicate_filter.request_seen(request) is True
        assert fingerprinter.calls == 2 * admissions
        assert len(membership) == admissions
    finally:
        duplicate_filter.close("done")


# --------------------------------------------------------------------------- dupefilter monitor


class _RecordingDedupMonitor(Monitor):
    """Monitor recording dedup outcomes."""

    def __init__(self) -> None:
        self.hits: list[str] = []
        self.misses: list[str] = []

    def on_dedup_hit(self, key: str) -> None:
        self.hits.append(key)

    def on_dedup_miss(self, key: str) -> None:
        self.misses.append(key)


def test_dupefilter_monitor_delivery_is_once_per_admission_and_drains() -> None:
    """Each admission dispatches one hook and leaves no queued event backlog."""
    monitor = _RecordingDedupMonitor()
    membership = MemoryMembershipFilter(maxsize=1000)
    duplicate_filter = BackendDupeFilter(
        None,
        key="dedup-monitor",
        membership_filter=membership,
        monitor=monitor,
    )
    spider = Spider(name="monitor-spider")
    duplicate_filter.open(spider)
    admissions = 80
    try:
        for index in range(admissions):
            request = Request(f"https://example.com/monitor/{index}")
            assert duplicate_filter.request_seen(request) is False
        assert len(monitor.misses) == admissions
        assert monitor.hits == []
        assert len(duplicate_filter._monitor_events) == 0  # noqa: SLF001

        for index in range(admissions):
            request = Request(f"https://example.com/monitor/{index}")
            assert duplicate_filter.request_seen(request) is True
        assert len(monitor.misses) == admissions
        assert len(monitor.hits) == admissions
        assert len(duplicate_filter._monitor_events) == 0  # noqa: SLF001
    finally:
        duplicate_filter.close("done")


def test_dupefilter_null_monitor_bookkeeping_stays_linear(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No-op monitor telemetry bookkeeping scales linearly per admission."""
    spider = Spider(name="null-monitor-spider")
    membership = MemoryMembershipFilter(maxsize=2000)
    duplicate_filter = BackendDupeFilter(
        None,
        key="dedup-null-monitor",
        membership_filter=membership,
    )
    duplicate_filter.open(spider)

    token_count = [0]
    reference_count = [0]
    original_token = dupefilter_module._MonitorFenceToken
    original_ref = dupefilter_module.ref

    def counting_token(thread_id: int, local_name: str) -> object:
        token_count[0] += 1
        return original_token(thread_id, local_name)

    def counting_ref(*args: Any, **kwargs: Any) -> Any:
        reference_count[0] += 1
        return original_ref(*args, **kwargs)

    monkeypatch.setattr(dupefilter_module, "_MonitorFenceToken", counting_token)
    monkeypatch.setattr(dupefilter_module, "ref", counting_ref)

    emitted = [0]
    original_emit = duplicate_filter._emit_monitor

    def counting_emit(event: Any) -> None:
        emitted[0] += 1
        return original_emit(event)

    monkeypatch.setattr(duplicate_filter, "_emit_monitor", counting_emit)

    admissions = 120
    try:
        for index in range(admissions):
            request = Request(f"https://example.com/null-monitor/{index}")
            assert duplicate_filter.request_seen(request) is False
    finally:
        duplicate_filter.close("done")

    assert 0 <= token_count[0] <= 2 * admissions + 4
    assert 0 <= reference_count[0] <= 4 * admissions + 4
    assert 0 <= emitted[0] <= admissions


# --------------------------------------------------------------------------- monitor stats


class _RecordingStats:
    """StatsCollector double recording inc/set calls."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str]] = []

    def inc_value(self, key: str, **kwargs: Any) -> None:
        del kwargs
        self.calls.append(("inc", key))

    def set_value(self, key: str, value: object, **kwargs: Any) -> None:
        del kwargs, value
        self.calls.append(("set", key))


class _CountingLock:
    """Lock proxy that counts ``with`` entries."""

    def __init__(self) -> None:
        self.entries = 0

    def __enter__(self) -> _CountingLock:
        self.entries += 1
        return self

    def __exit__(self, *args: Any) -> bool:
        del args
        return False


def test_stats_monitor_per_pop_hook_work_is_constant(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Per-pop telemetry performs a bounded, linear number of lock/stats ops."""
    stats = _RecordingStats()
    monitor = ScrapyStatsMonitor(stats)
    counting_lock = _CountingLock()
    monitor._lock = counting_lock  # type: ignore[assignment]

    validate_calls = [0]
    original_validate = stats_module._exact_non_negative_int

    def counting_validate(value: object) -> int | None:
        validate_calls[0] += 1
        return original_validate(value)

    monkeypatch.setattr(
        stats_module,
        "_exact_non_negative_int",
        counting_validate,
    )

    iterations = 40
    for index in range(iterations):
        monitor.on_pop("q")
        monitor.on_last_pop_epoch(1_700_000_000.0 + index)
        monitor.on_queue_depth("q", 5)

    assert counting_lock.entries <= 3 * iterations
    assert validate_calls[0] <= 2 * iterations
    assert len(stats.calls) <= 5 * iterations
    keys = [key for _kind, key in stats.calls]
    assert keys.count("queue/pop_attempt_count") == iterations
    assert keys.count("queue/pop_count") <= iterations
    assert keys.count("queue/depth") == iterations
    assert keys.count("queue/backpressure") == iterations
    assert keys.count("queue/last_pop_epoch") == iterations
