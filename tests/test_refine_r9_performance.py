"""Round-9 deterministic instrumentation guards for hot-path properties.

These tests use call/scan/line-event/allocation/lock instrumentation instead
of wall-clock thresholds so they remain stable on slow or contended CI
workers. Bounds reject super-linear or per-entry repeated work while still
allowing a future implementation to become more efficient.

Covered hot paths:
- Snapshot repository read copy/peak-allocation volume and GC candidate
  bucketing/deduplication.
- JSON serializer per-node traversal linearity and peak serialization memory.
- Redaction repeated-leaf classification and single-pass-per-distinct-value
  replacement (longest-value precedence).
- Every queue strategy snapshot (serialized items once, one JSON document) and
  release-lookup work (heap root vs wheel minima).
- Batched storage threshold/manual/empty flush batching, lock/telemetry counts,
  and entry identity preservation.
- Duplicate-filter exact ``NullMonitor`` telemetry bookkeeping and cleanup.
- ``ScrapyStatsMonitor`` per-hook lock/validation budgets, cached threshold
  validation, shared collector lock reuse, and failure-path lock release.
- Work-stealing steal-lock acquisition budget, deadline handling, lock release
  on normal/exception paths, and own-queue I/O lock scope.
- Settings scalar/env validation helper counts, shadowed-source skipping, and
  endpoint parser linearity.
- Circuit-breaker call lock scope/entry budget, manager getter lock scope, and
  backend helper hashing/TTL validation.

Measured optimization opportunities (reported, not pinned as required):
- Snapshot single-chunk reads still copy the validated chunk into a
  ``bytearray`` and then into the returned ``bytes`` (peak ~2.05x payload);
  multi-chunk reads reuse exact bytes chunks and perform one ``b"".join``
  copy (peak ~1.4x payload).
- ``JSONSerializer.serialize`` still materializes an intermediate full JSON
  string before encoding to bytes (peak ~9.5x wire on representative
  payloads); plain payloads now skip ``_encode_json_value`` and mixed payloads
  share untouched subtrees.
- Work stealing still holds ``_steal_lock`` across peer backend I/O
  (deadline-bounded acquisition now caps the wait).
- ``ScrapyStatsMonitor.on_queue_depth`` allocates a per-call reentrancy list
  and touches thread-local state even when no reentry occurs; ``on_pop`` still
  increments the deprecated ``queue/pop_count`` alias.
- ``ConnectionManager.get_queue_backend`` builds a fresh breaker queue proxy
  on every call (set/storage proxies are cached), and
  ``_push_queue_with_durability`` wraps per call.
- ``CircuitBreaker.call`` takes ``_lock`` three times per successful call
  (admission, outcome, notify-pending clear) even with no pending transition
  (five entries on a transition).
- Settings validation calls ``_trusted_settings_fields`` five times per
  construction and re-introspects scalar annotations at both normalize and
  enforce boundaries.

Verified improvements pinned by this suite:
- Snapshot GC groups candidates by generation in one linear pass (deduplicating
  repeated listing entries) instead of rescanning every candidate per
  generation; multi-chunk reads reuse exact bytes chunks and join once.
- Redaction caches repeated-leaf classification per exact text and performs a
  single trie replacement pass (longest value precedence) for multiple values.
- All stateful queue strategy snapshots capture state under their lock and
  base64/JSON-encode outside the lock.
- Plain JSON payloads bypass ``_encode_json_value`` and mixed payloads share
  untouched subtrees.
"""

from __future__ import annotations

import base64
import gc
import inspect
import json
import os
import sys
import threading
import tracemalloc
from typing import Any
from unittest.mock import MagicMock

import pytest
from scrapy import Spider
from scrapy.http import Request

import scrapy_extension.backends._json_codec as json_codec
import scrapy_extension.backends.base as backends_base
import scrapy_extension.backends.circuit_breaker as breaker_module
import scrapy_extension.dupefilter.dupefilter as dupefilter_module
import scrapy_extension.exceptions.base as exceptions_base
import scrapy_extension.monitor.stats as stats_module
import scrapy_extension.queue.snapshot as snapshot_module
import scrapy_extension.queue.strategies.delay as delay_module
import scrapy_extension.queue.strategies.ring_buffer as ring_buffer_module
import scrapy_extension.queue.strategies.round_robin as round_robin_module
import scrapy_extension.queue.strategies.time_wheel as time_wheel_module
import scrapy_extension.settings._endpoint_validation as endpoint_validation
import scrapy_extension.settings._redacted as settings_redacted
from scrapy_extension.backends.base import (
    JSONSerializer,
    QueueBackend,
    SetBackend,
    StorageBackend,
    _hash_item,
    _validate_ttl,
)
from scrapy_extension.backends.circuit_breaker import BreakerState, CircuitBreaker
from scrapy_extension.backends.connectors._manager import ConnectionManager
from scrapy_extension.core.types import BackendType
from scrapy_extension.dupefilter.dupefilter import BackendDupeFilter
from scrapy_extension.dupefilter.filters.memory_filter import MemoryMembershipFilter
from scrapy_extension.exceptions.base import _redact_message
from scrapy_extension.monitor.base import Monitor
from scrapy_extension.monitor.stats import ScrapyStatsMonitor
from scrapy_extension.queue.snapshot import SnapshotRepository
from scrapy_extension.queue.strategies.delay import DelayQueueStrategy
from scrapy_extension.queue.strategies.ring_buffer import RingBufferQueueStrategy
from scrapy_extension.queue.strategies.round_robin import RoundRobinQueueStrategy
from scrapy_extension.queue.strategies.time_wheel import TimeWheelQueueStrategy
from scrapy_extension.queue.strategies.work_stealing import WorkStealingQueueStrategy
from scrapy_extension.settings._endpoint_validation import (
    parse_endpoint_host,
    parse_endpoint_port,
)
from scrapy_extension.settings.base import Settings
from scrapy_extension.storage.strategies.batched import BatchedStorageStrategy

_SNAPSHOT_KEY = "queue:snapshot:v3:0::1:q"


class _CountingLock:
    """Lock proxy counting ``with``/``acquire`` entries and current depth."""

    def __init__(self, *, reentrant: bool = False) -> None:
        self._lock = threading.RLock() if reentrant else threading.Lock()
        self.entries = 0
        self.acquire_calls = 0
        self.depth = 0

    def __enter__(self) -> _CountingLock:
        self.entries += 1
        self._lock.acquire()
        self.depth += 1
        return self

    def __exit__(self, *exc: object) -> bool:
        del exc
        self.depth -= 1
        self._lock.release()
        return False

    def acquire(self, blocking: bool = True, timeout: float = -1) -> bool:
        self.entries += 1
        self.acquire_calls += 1
        if timeout == -1:
            acquired = self._lock.acquire(blocking)
        else:
            acquired = self._lock.acquire(blocking, timeout)
        if acquired:
            self.depth += 1
        return acquired

    def release(self) -> None:
        self.depth -= 1
        self._lock.release()

    def locked(self) -> bool:
        return self.depth > 0


class _ChunkStorage:
    """In-memory storage double supporting chunk listing and counters."""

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


# --------------------------------------------------------------------------- snapshot


def test_snapshot_read_copy_and_peak_allocation_are_linear(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Chunked read copies/assembles at most a small constant multiple of payload."""
    storage = _ChunkStorage()
    chunk_bytes = 256
    chunk_count = 128
    payload = bytes(range(256)) * chunk_count
    repository = SnapshotRepository(
        storage,
        max_bytes=len(payload) * 2,
        chunk_bytes=chunk_bytes,
    )
    repository.commit(_SNAPSHOT_KEY, payload)

    original_copy = SnapshotRepository._copy_buffer
    validated_lengths: list[int] = []
    reused_exact_bytes: list[bool] = []

    def counting_copy(value: object, maximum: int) -> tuple[bytes | None, str | None]:
        result, error = original_copy(value, maximum)
        validated_lengths.append(len(result) if result is not None else 0)
        reused_exact_bytes.append(result is value)
        return result, error

    monkeypatch.setattr(
        SnapshotRepository,
        "_copy_buffer",
        staticmethod(counting_copy),
    )

    tracemalloc.start()
    try:
        read = repository.read(_SNAPSHOT_KEY)
        _current, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    assert read.found is True
    assert read.manifest is True
    assert read.state == payload
    assert type(read.state) is bytes
    assert storage.retrieve_calls == chunk_count + 1
    # Manifest + each chunk are validated once; exact builtin bytes chunks are
    # reused rather than copied, and the final assembly performs one join.
    assert len(validated_lengths) == chunk_count + 1
    assert sum(validated_lengths) <= len(payload) + 4096
    assert all(reused_exact_bytes)
    # Multi-chunk read copies the payload once in the exact-sized join: peak
    # stays under 2x payload (current ~1.4x), rejecting an extra per-chunk or
    # full-size assembly copy.
    assert peak <= 2 * len(payload) + 2 * chunk_bytes
    assert peak >= len(payload)


def _gc_bucketing_lines() -> set[int]:
    """Locate GC's per-generation candidate loop lines (old or bucket form)."""
    source_lines, start = inspect.getsourcelines(SnapshotRepository.gc)
    targets: set[int] = set()
    markers = (
        "in chunk_groups[generation]",
        "in parsed.items()",
        "candidate_generation != generation",
    )
    for offset, line in enumerate(source_lines):
        if any(marker in line for marker in markers):
            targets.add(start + offset)
    return targets


def test_snapshot_gc_bucketing_visits_candidates_linearly(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """GC parses each listed candidate once and buckets in bounded nested work."""
    storage = _ChunkStorage()
    repository = SnapshotRepository(storage, max_bytes=1024, chunk_bytes=256)
    repository.commit(_SNAPSHOT_KEY, b"state")

    generations = 6
    chunks_per_generation = 4
    for generation_index in range(generations):
        generation = f"{generation_index:032x}"
        for index in range(chunks_per_generation):
            storage.values[
                SnapshotRepository._chunk_key(_SNAPSHOT_KEY, generation, index)
            ] = b"stale"

    parse_calls: list[str] = []
    original_parse = SnapshotRepository._parse_current_chunk_key

    def counting_parse(key: str, prefix: str) -> tuple[str, int] | None:
        parse_calls.append(key)
        return original_parse(key, prefix)

    monkeypatch.setattr(
        SnapshotRepository,
        "_parse_current_chunk_key",
        staticmethod(counting_parse),
    )

    bucket_lines = _gc_bucketing_lines()
    assert bucket_lines, "expected GC bucketing loop lines"
    hits = 0

    def tracer(frame: Any, event: str, arg: Any) -> Any:
        nonlocal hits
        if (
            event == "line"
            and frame.f_code.co_name == "gc"
            and frame.f_code.co_filename == snapshot_module.__file__
            and frame.f_lineno in bucket_lines
        ):
            hits += 1
        return tracer

    previous_trace = sys.gettrace()
    sys.settrace(tracer)
    try:
        deleted = repository.gc(
            _SNAPSHOT_KEY,
            quiescent=True,
            max_generations=generations,
            max_deletions=1000,
        )
    finally:
        sys.settrace(previous_trace)

    listed = 1 + generations * chunks_per_generation  # current + stale chunks
    stale = generations * chunks_per_generation
    assert deleted == stale
    assert len(parse_calls) == listed
    assert storage.delete_calls == stale
    # Bucketed code visits each candidate once inside its generation loop;
    # the old O(generations * candidates) nested rescan would exceed this bound
    # for generations=6 (294 hits vs ~30).
    assert hits <= 2 * stale + 2 * generations + 16
    assert hits > 0


def test_snapshot_gc_deduplicates_duplicate_listing_and_respects_caps() -> None:
    """Repeated listing keys delete once; malformed/current/other keys survive."""

    class _DuplicatingStorage(_ChunkStorage):
        def list_storage_keys(self, prefix: str, *, limit: int) -> list[str]:
            keys = sorted(key for key in self.values if key.startswith(prefix))
            return (keys + keys)[:limit]

    storage = _DuplicatingStorage()
    repository = SnapshotRepository(storage, max_bytes=1024, chunk_bytes=256)
    repository.commit(_SNAPSHOT_KEY, b"state")
    prefix = (
        f"{snapshot_module._CURRENT_CHUNK_KEY_PREFIX}"
        f"{SnapshotRepository._logical_key_digest(_SNAPSHOT_KEY)}:"
    )
    current_keys_before = {key for key in storage.values if key.startswith(prefix)}

    stale_generation = "a" * 32
    stale_keys = [
        SnapshotRepository._chunk_key(_SNAPSHOT_KEY, stale_generation, index)
        for index in range(3)
    ]
    for key in stale_keys:
        storage.values[key] = b"stale"
    digest = SnapshotRepository._logical_key_digest(_SNAPSHOT_KEY)
    malformed = [
        f"{snapshot_module._CURRENT_CHUNK_KEY_PREFIX}{digest}:not-a-gen:0",
        f"{snapshot_module._CURRENT_CHUNK_KEY_PREFIX}{digest}:{stale_generation}:00",
    ]
    for key in malformed:
        storage.values[key] = b"stale"

    parsed: list[str] = []
    original_parse = SnapshotRepository._parse_current_chunk_key

    def counting_parse(key: str, prefix: str) -> tuple[str, int] | None:
        parsed.append(key)
        return original_parse(key, prefix)

    SnapshotRepository._parse_current_chunk_key = staticmethod(counting_parse)  # type: ignore[assignment]
    try:
        deleted = repository.gc(
            _SNAPSHOT_KEY,
            quiescent=True,
            max_generations=1,
            max_deletions=2,
        )
        first_parsed = len(parsed)
        parsed.clear()
        # Second pass accepts the remaining stale chunk.
        repository.gc(_SNAPSHOT_KEY, quiescent=True, max_generations=1)
        second_parsed = len(parsed)
    finally:
        SnapshotRepository._parse_current_chunk_key = staticmethod(original_parse)  # type: ignore[assignment]

    assert deleted == 2
    # Each listed entry is parsed once per pass; the listing duplicates every
    # canonical key, so each pass parses twice the unique key count. Deletion is
    # deduplicated by canonical identity: each physical key is deleted once.
    first_unique = 1 + len(stale_keys) + len(malformed)
    assert first_parsed == 2 * first_unique
    assert second_parsed == 2 * (first_unique - 2)
    assert storage.delete_calls == 3
    assert all(key not in storage.values for key in stale_keys)
    assert all(key in storage.values for key in malformed)
    assert all(key in storage.values for key in current_keys_before)


# --------------------------------------------------------------------------- JSON codec


def _json_payload(item_count: int) -> dict[str, Any]:
    return {
        "items": [
            {
                "id": index,
                "raw": b"x" * 64,
                "nested": [b"y", b"z"],
            }
            for index in range(item_count)
        ]
    }


def test_json_serializer_visits_nodes_once_and_bounds_peak_memory(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Serialization visits each input node at most once and peaks linearly."""
    serializer = JSONSerializer()
    item_count = 80
    payload = _json_payload(item_count)
    # top dict + items list + per item: dict, id, raw, nested list, two bytes.
    nodes = 2 + 6 * item_count

    calls = [0]
    original_encode = json_codec._encode_json_value

    def counting_encode(value: object, _active: object = None) -> object:
        calls[0] += 1
        return original_encode(value, _active)  # type: ignore[arg-type]

    monkeypatch.setattr(json_codec, "_encode_json_value", counting_encode)

    tracemalloc.start()
    try:
        wire = serializer.serialize(payload)
        _current, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    assert calls[0] <= nodes
    assert calls[0] > 0
    assert len(wire) > 0
    assert payload["items"][-1]["raw"] == b"x" * 64
    # Rich payload encoding + json.dumps + bytes-leaf markers peaks ~9.4x
    # wire; the bound rejects per-item/quadratic accumulation while allowing a
    # future lower-allocation implementation.
    assert peak <= 12 * len(wire) + 65_536
    assert peak >= len(wire) - 1024

    decoded = serializer.deserialize(wire)
    assert decoded == payload

    # Node visits scale linearly with payload size.
    counts: list[int] = []
    for count in (20, 80):
        calls[0] = 0
        serializer.serialize(_json_payload(count))
        counts.append(calls[0])
    assert counts[1] <= 4 * counts[0] + 8


def test_json_serializer_plain_payload_skips_encoding_clone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """JSON-native payloads go straight to json.dumps without a codec pass."""
    serializer = JSONSerializer()
    payload = {
        "items": [
            {
                "id": index,
                "url": f"https://example.com/{index}",
                "tags": ["a", "b"],
                "score": 1.5,
                "ok": True,
                "missing": None,
            }
            for index in range(60)
        ]
    }
    calls = [0]
    original_encode = json_codec._encode_json_value

    def counting_encode(value: object, _active: object = None) -> object:
        calls[0] += 1
        return original_encode(value, _active)  # type: ignore[arg-type]

    monkeypatch.setattr(json_codec, "_encode_json_value", counting_encode)

    tracemalloc.start()
    try:
        wire = serializer.serialize(payload)
        _current, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    assert calls[0] == 0
    assert wire == json.dumps(payload, allow_nan=False).encode("utf-8")
    assert peak <= 12 * len(wire) + 32_768
    assert serializer.deserialize(wire) == payload


def test_json_serializer_plain_clone_structure_does_not_mutate_input() -> None:
    """Mixed payloads transform rich leaves, share untouched subtrees, keep input."""
    serializer = JSONSerializer()
    payload = {
        "bytes": b"payload",
        "marker_like": {"__scrapy_extension_json_type__": "bytes", "data": "abc"},
        "nested": [1, 2, {"k": "v"}],
    }
    before = {
        "bytes": payload["bytes"],
        "marker_like": dict(payload["marker_like"]),
        "nested": [1, 2, {"k": "v"}],
    }

    wire = serializer.serialize(payload)

    assert payload == before
    assert type(payload["bytes"]) is bytes
    assert type(payload["nested"][2]) is dict
    decoded = serializer.deserialize(wire)
    assert decoded == before
    assert type(decoded["bytes"]) is bytes

    # Direct codec output transforms only rich/marker-shaped leaves and shares
    # untouched plain containers with the caller instead of cloning the tree.
    encoded = json_codec._encode_json_value(payload)
    assert payload == before
    assert encoded["bytes"] != payload["bytes"]
    assert isinstance(encoded["bytes"], dict)
    assert encoded["nested"] is payload["nested"]
    plain = {"a": [1, 2], "b": {"c": "d"}}
    assert json_codec._encode_json_value(plain) is plain


# --------------------------------------------------------------------------- redaction


def _count_helper(monkeypatch: pytest.MonkeyPatch, name: str) -> list[int]:
    original = getattr(exceptions_base, name)
    calls = [0]

    def counting(*args: Any, **kwargs: Any) -> Any:
        calls[0] += 1
        return original(*args, **kwargs)

    monkeypatch.setattr(exceptions_base, name, counting)
    return calls


def test_redaction_repeated_leaf_classification_and_replacement_dedup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Repeated leaves classify once; values replace in one trie pass."""
    leaf = "password=paSS-123456"
    occurrences = 40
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
    replace_sensitive = _count_helper(monkeypatch, "_replace_sensitive_values")
    replace_many = _count_helper(monkeypatch, "_replace_many_values")
    replace_single = _count_helper(monkeypatch, "_replace_single_value")

    rendered = _redact_message(message, config)

    assert "paSS-123456" not in rendered
    assert rendered.count("***REDACTED***") == occurrences
    # Repeated identical leaves are classified once, not per occurrence.
    assert len(classify_calls) <= 1
    # One distinct sensitive value means one single-value replacement pass.
    assert replace_sensitive[0] == 1
    assert replace_single[0] <= 1
    assert replace_many[0] == 0

    # A repeated benign leaf is also classified at most once per exact text.
    classify_calls.clear()
    config_with_benign = {
        "items": [leaf] * occurrences + ["ordinary-config-value"] * occurrences
    }
    rendered = _redact_message(message, config_with_benign)
    assert "paSS-123456" not in rendered
    assert rendered.count("***REDACTED***") == occurrences
    assert len(classify_calls) <= 2

    # Distinct values use one trie pass (not one full scan per value) and
    # classification/replacement work scale linearly with distinct leaves.
    calls_by_unique: dict[int, int] = {}
    many_by_unique: dict[int, int] = {}
    for unique in (8, 32):
        leaves = [f"password=secret-{index}-end" for index in range(unique)]
        classify_calls.clear()
        replace_sensitive[0] = 0
        replace_many[0] = 0
        replace_single[0] = 0
        rendered = _redact_message(" | ".join(leaves), leaves)
        for index in range(unique):
            assert f"secret-{index}-end" not in rendered
        calls_by_unique[unique] = len(classify_calls)
        many_by_unique[unique] = replace_many[0]
        assert replace_sensitive[0] == 1
        assert replace_many[0] <= 1
        assert replace_single[0] <= 1

    assert calls_by_unique[32] <= 4 * calls_by_unique[8] + 4
    assert calls_by_unique[8] <= 8
    assert many_by_unique[32] <= 4 * many_by_unique[8] + 4
    assert many_by_unique[8] <= 1


def test_redaction_replaces_longest_value_first_in_one_pass() -> None:
    """Longest-first replacement prevents partial-secret leftovers."""
    rendered = _redact_message(
        "failed alpha-beta alpha",
        ["alpha", "alpha-beta"],
        force_setting_value=True,
    )
    assert "alpha" not in rendered
    assert "beta" not in rendered
    assert rendered == "failed ***REDACTED*** ***REDACTED***"


# --------------------------------------------------------------------------- queue strategies


def _queue_manager() -> tuple[MagicMock, MagicMock]:
    manager = MagicMock(name="ConnectionManager")
    manager.backend_type = "redis"
    backend = MagicMock(name="QueueBackend")
    backend.pop.return_value = None
    backend.queue_len.return_value = 0
    manager.get_queue_backend.return_value = backend
    return manager, backend


def _counting_b64_mode(monkeypatch: pytest.MonkeyPatch, module: Any) -> list[int]:
    encoded: list[int] = []
    original = base64.b64encode

    def counting_b64encode(data: Any) -> bytes:
        encoded.append(len(data))
        return original(data)

    monkeypatch.setattr(module.base64, "b64encode", counting_b64encode)
    return encoded


def _counting_dumps_mode(monkeypatch: pytest.MonkeyPatch, module: Any) -> list[int]:
    dumps: list[int] = []
    original = json.dumps

    def counting_dumps(*args: Any, **kwargs: Any) -> Any:
        dumps.append(1)
        return original(*args, **kwargs)

    monkeypatch.setattr(module.json, "dumps", counting_dumps)
    return dumps


def test_all_queue_strategy_snapshots_encode_each_item_and_dump_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Delay/wheel/ring/round-robin snapshots encode once; stateless are None."""
    manager, _backend = _queue_manager()
    items = [b"item-" + index.to_bytes(2, "big") * 4 for index in range(12)]

    strategies: list[tuple[Any, Any, list[bytes]]] = []
    delay = DelayQueueStrategy(
        manager,
        clock=lambda: 0.0,
        wall_clock=lambda: 0.0,
    )
    for index, item in enumerate(items):
        delay.push("q", item, delay=5.0, priority=float(index))
    strategies.append((delay, delay_module, items))

    wheel = TimeWheelQueueStrategy(
        manager,
        wheel_size=8,
        ticks_per_second=1.0,
        clock=lambda: 0.0,
        wall_clock=lambda: 0.0,
    )
    for index, item in enumerate(items[:8]):
        wheel.push("q", item, delay=2.0, priority=float(index))
    for item in items[8:]:
        wheel.push("q", item, delay=50.0)
    strategies.append((wheel, time_wheel_module, items))

    ring = RingBufferQueueStrategy(manager, capacity=50)
    for item in items:
        ring.push("q", item)
    strategies.append((ring, ring_buffer_module, items))

    round_robin = RoundRobinQueueStrategy(manager)
    for index, item in enumerate(items):
        round_robin.push("q", item, source=f"source-{index % 2}")
    strategies.append((round_robin, round_robin_module, items))

    for strategy, module, expected_items in strategies:
        with monkeypatch.context() as scoped:
            encoded = _counting_b64_mode(scoped, module)
            dumps = _counting_dumps_mode(scoped, module)
            snapshot = strategy.snapshot()
        assert snapshot is not None or not expected_items
        assert len(encoded) == len(expected_items)
        assert sum(encoded) == sum(len(item) for item in expected_items)
        assert len(dumps) == 1

    # Restore round-trips for the stateful strategies.
    delay_snapshot = delay.snapshot()
    assert delay_snapshot is not None
    restored_delay = DelayQueueStrategy(
        manager,
        clock=lambda: 0.0,
        wall_clock=lambda: 0.0,
    )
    restored_delay.restore(delay_snapshot)
    assert restored_delay.queue_len("q") == len(items)

    wheel_snapshot = wheel.snapshot()
    assert wheel_snapshot is not None
    restored_wheel = TimeWheelQueueStrategy(
        manager,
        wheel_size=8,
        ticks_per_second=1.0,
        clock=lambda: 0.0,
        wall_clock=lambda: 0.0,
    )
    restored_wheel.restore(wheel_snapshot)
    assert restored_wheel.queue_len("q") == len(items)

    ring_snapshot = ring.snapshot()
    assert ring_snapshot is not None
    restored_ring = RingBufferQueueStrategy(manager, capacity=50)
    restored_ring.restore(ring_snapshot)
    assert [restored_ring.pop("q") for _ in items] == items

    round_robin_snapshot = round_robin.snapshot()
    assert round_robin_snapshot is not None
    # Pop the original rotation order before restore for a direct comparison.
    original = RoundRobinQueueStrategy(manager)
    for index, item in enumerate(items):
        original.push("q", item, source=f"source-{index % 2}")
    expected_order = [original.pop("q") for _ in items]
    restored = RoundRobinQueueStrategy(manager)
    restored.restore(round_robin_snapshot)
    assert [restored.pop("q") for _ in items] == expected_order

    # Stateless strategies serialize nothing and touch no backend.
    from scrapy_extension.queue.strategies.passthrough import (
        PassthroughQueueStrategy,
    )
    from scrapy_extension.queue.strategies.priority import PriorityQueueStrategy
    from scrapy_extension.queue.strategies.throttle import (
        ThrottleQueueStrategy,
    )

    stateless = [
        PassthroughQueueStrategy(manager),
        PriorityQueueStrategy(manager),
        ThrottleQueueStrategy(manager),
        WorkStealingQueueStrategy(manager, worker_id="worker", peer_ids=()),
    ]
    manager.get_queue_backend.reset_mock()
    for strategy in stateless:
        assert strategy.snapshot() is None
        strategy.restore(None)
    manager.get_queue_backend.assert_not_called()


def _lock_held_now(lock: Any) -> bool:
    """Report whether ``lock`` (Lock or RLock) is held by the current thread."""
    is_owned = getattr(lock, "_is_owned", None)
    if callable(is_owned):
        return bool(is_owned())
    return bool(lock.locked())


def test_queue_snapshot_encoding_runs_outside_state_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Stateful strategy snapshots capture under lock, encode outside it."""
    manager, _backend = _queue_manager()
    items = [b"lock-item-" + index.to_bytes(2, "big") for index in range(8)]

    delay = DelayQueueStrategy(
        manager,
        clock=lambda: 0.0,
        wall_clock=lambda: 0.0,
    )
    for index, item in enumerate(items):
        delay.push("q", item, delay=5.0, priority=float(index))

    wheel = TimeWheelQueueStrategy(
        manager,
        wheel_size=8,
        ticks_per_second=1.0,
        clock=lambda: 0.0,
        wall_clock=lambda: 0.0,
    )
    for index, item in enumerate(items):
        wheel.push("q", item, delay=2.0, priority=float(index))

    ring = RingBufferQueueStrategy(manager, capacity=50)
    for item in items:
        ring.push("q", item)

    round_robin = RoundRobinQueueStrategy(manager)
    for index, item in enumerate(items):
        round_robin.push("q", item, source=f"source-{index % 2}")

    cases = [
        (delay, delay_module, delay._state_lock),
        (wheel, time_wheel_module, wheel._state_lock),
        (ring, ring_buffer_module, ring._lock),
        (round_robin, round_robin_module, round_robin._lock),
    ]
    for strategy, module, state_lock in cases:
        observed: dict[str, set[bool]] = {"b64": set(), "json": set()}
        original_b64encode = base64.b64encode
        original_dumps = json.dumps

        def probing_b64encode(
            data: Any,
            *,
            observed: dict[str, set[bool]] = observed,
            state_lock: Any = state_lock,
            original_b64encode: Any = original_b64encode,
        ) -> bytes:
            observed["b64"].add(_lock_held_now(state_lock))
            return original_b64encode(data)

        def probing_dumps(
            *args: Any,
            observed: dict[str, set[bool]] = observed,
            state_lock: Any = state_lock,
            original_dumps: Any = original_dumps,
            **kwargs: Any,
        ) -> Any:
            observed["json"].add(_lock_held_now(state_lock))
            return original_dumps(*args, **kwargs)

        with monkeypatch.context() as scoped:
            scoped.setattr(module.base64, "b64encode", probing_b64encode)
            scoped.setattr(module.json, "dumps", probing_dumps)
            snapshot = strategy.snapshot()

        assert snapshot is not None
        assert observed["b64"] == {False}
        assert observed["json"] == {False}


def test_queue_release_lookups_do_not_scan_held_items() -> None:
    """Delay/time-wheel release lookups use heap roots, never held-item scans."""

    class _IterationForbiddenList(list[Any]):
        def __iter__(self) -> Any:
            raise AssertionError("release lookup scanned held items")

    manager, _backend = _queue_manager()
    delay = DelayQueueStrategy(
        manager,
        clock=lambda: 0.0,
        wall_clock=lambda: 0.0,
    )
    for _ in range(100):
        delay.push("q", b"held", delay=5.0)
    indexed: list[int] = []

    class _IndexCountingList(_IterationForbiddenList):
        def __getitem__(self, index: Any) -> Any:
            indexed.append(1)
            return super().__getitem__(index)

    delay._holding = _IndexCountingList(delay._holding)
    assert delay._next_release_at() == 5.0
    assert len(indexed) <= 1

    inspected_by_size: dict[int, int] = {}
    for wheel_size in (32, 128):
        wheel = TimeWheelQueueStrategy(
            manager,
            wheel_size=wheel_size,
            ticks_per_second=1.0,
            clock=lambda: 0.0,
            wall_clock=lambda: 0.0,
        )
        for _ in range(200):
            wheel.push("q", b"held", delay=2.0)
        wheel._overflow = _IterationForbiddenList(wheel._overflow)

        class _CountingMinima(list[float | None]):
            def __init__(self, iterable: Any = ()) -> None:
                super().__init__(iterable)
                self.iterations = 0
                self.inspected = 0
                self.index_reads = 0

            def __iter__(self) -> Any:
                self.iterations += 1
                for value in super().__iter__():
                    self.inspected += 1
                    yield value

            def __getitem__(self, index: Any) -> Any:
                self.index_reads += 1
                return super().__getitem__(index)

        minima = _CountingMinima(wheel._slot_min_deadlines)
        wheel._slot_min_deadlines = minima
        assert wheel._next_release_at() == 2.0
        assert minima.iterations <= 1
        inspected_by_size[wheel_size] = minima.index_reads
        assert minima.inspected == 0

    # Release lookup reads a constant number of slot minima (heap top only),
    # never scanning wheel_size slots or 200 held entries.
    assert inspected_by_size[32] <= 4
    assert inspected_by_size[128] <= 4
    assert inspected_by_size[128] == inspected_by_size[32]


# --------------------------------------------------------------------------- work stealing


class _ProbeQueueBackend(QueueBackend):
    """Queue backend recording steal-lock state during each pop."""

    def __init__(self, strategy_holder: list[WorkStealingQueueStrategy]) -> None:
        self.strategy_holder = strategy_holder
        self.observed: list[tuple[str, bool]] = []
        self.fail = False

    def push(self, queue_name: str, item: bytes, priority: float = 0.0) -> None:
        del queue_name, item, priority

    def pop(self, queue_name: str, timeout: float = 0.0) -> bytes | None:
        del timeout
        strategy = self.strategy_holder[0]
        lock = strategy._steal_lock
        held = lock.locked() if hasattr(lock, "locked") else False
        self.observed.append((queue_name, held))
        if self.fail:
            raise RuntimeError("peer down")
        return None

    def queue_len(self, queue_name: str) -> int:
        del queue_name
        return 0

    def clear_queue(self, queue_name: str) -> None:
        del queue_name


def test_work_stealing_lock_budget_scope_and_exception_release() -> None:
    """Steal lock: one acquire per scan, released after I/O and on exceptions."""
    manager = MagicMock(name="ConnectionManager")
    manager.backend_type = "redis"
    holder: list[WorkStealingQueueStrategy] = []
    backend = _ProbeQueueBackend(holder)
    manager.get_queue_backend.return_value = backend
    peers = tuple(f"peer-{index}" for index in range(3))
    strategy = WorkStealingQueueStrategy(
        manager,
        worker_id="worker-0",
        peer_ids=peers,
        steal_timeout=0.0,
    )
    holder.append(strategy)
    lock = _CountingLock()
    strategy._steal_lock = lock  # type: ignore[assignment]

    # Empty pop: own probe runs without the lock; peer probes are one scan
    # under at most one lock acquisition; lock is released on return.
    assert strategy.pop("q") is None
    own_observed = backend.observed[0]
    peer_observed = backend.observed[1:]
    assert own_observed[1] is False
    assert len(peer_observed) == len(peers)
    assert len({held for _name, held in peer_observed}) == 1
    assert lock.acquire_calls == 1
    assert lock.depth == 0
    assert not strategy._steal_lock.locked()

    # Own hit performs no steal-lock acquisition at all.
    backend.observed.clear()
    lock.acquire_calls = 0
    backend.pop = lambda name, timeout=0.0: b"own-item"  # type: ignore[method-assign]
    assert strategy.pop("q") == b"own-item"
    assert lock.acquire_calls == 0
    assert lock.depth == 0

    # pop_with_ack follows the same budget and release discipline.
    restored = _ProbeQueueBackend(holder)
    backend.pop = restored.pop  # type: ignore[method-assign]
    backend.observed = restored.observed
    backend.observed.clear()
    lock.acquire_calls = 0
    assert strategy.pop_with_ack("q") == (None, None)
    assert lock.acquire_calls == 1
    assert lock.depth == 0

    # Peer exception still releases the steal lock.
    lock.acquire_calls = 0
    restored.fail = True
    with pytest.raises(RuntimeError, match="peer down"):
        strategy.pop("q")
    assert lock.depth == 0
    assert not strategy._steal_lock.locked()
    restored.fail = False
    assert strategy.pop("q") is None
    assert lock.depth == 0


@pytest.mark.parametrize(
    ("timeout", "expected_wait"),
    [(2.0, 0.0), (5.0, 3.0), (threading.TIMEOUT_MAX + 10.0, threading.TIMEOUT_MAX)],
    ids=["expired", "partial", "platform-limit"],
)
def test_work_stealing_acquire_respects_deadline_without_overshooting(
    mocker, timeout, expected_wait
) -> None:
    """Only time left after the own probe may be spent on a contended cursor."""
    from scrapy_extension.queue.strategies import work_stealing

    clock = mocker.patch.object(work_stealing, "time")
    clock.monotonic.return_value = 100.0
    manager = MagicMock(name="ConnectionManager")
    manager.backend_type = "redis"
    strategy = WorkStealingQueueStrategy(
        manager, worker_id="worker-0", peer_ids=("peer-0",), steal_timeout=0.0
    )
    gate = mocker.patch.object(strategy, "_steal_lock")
    gate.acquire.side_effect = [False, True]

    def poll(name, wait):
        assert wait == 0.0
        if name == strategy._own_queue("q"):
            clock.monotonic.return_value += 2.0
            return None
        return b"peer"

    manager.get_queue_backend.return_value.pop.side_effect = poll
    result = strategy.pop("q", timeout=timeout)
    calls = [mocker.call(blocking=False)]
    if expected_wait:
        calls.append(mocker.call(timeout=expected_wait))
        gate.release.assert_called_once_with()
        assert result == b"peer"
    else:
        gate.release.assert_not_called()
        assert result is None
    assert gate.acquire.call_args_list == calls


# --------------------------------------------------------------------------- storage batching


class _RecordingBackend:
    """Storage double recording exact calls, values, and TTLs."""

    def __init__(self, *, fail_on_call: int | None = None) -> None:
        self.fail_on_call = fail_on_call
        self.calls = 0
        self.records: list[tuple[str, bytes, int | None]] = []
        self.identities: list[tuple[int, int]] = []

    def store(self, key: str, value: bytes, ttl: int | None = None) -> None:
        self.calls += 1
        if self.fail_on_call is not None and self.calls == self.fail_on_call:
            raise RuntimeError("backend down")
        self.records.append((key, value, ttl))
        self.identities.append((id(key), id(value)))


class _RecordingStoreMonitor(Monitor):
    def __init__(self) -> None:
        self.depths: list[int] = []
        self.stores: list[str] = []

    def on_buffer_depth(self, depth: int) -> None:
        self.depths.append(depth)

    def on_store(self, key: str) -> None:
        self.stores.append(key)


def test_batched_threshold_flush_batches_once_and_bounds_locks() -> None:
    """Threshold flush writes the batch once with bounded lock/telemetry work."""
    monitor = _RecordingStoreMonitor()
    backend = _RecordingBackend()
    strategy = BatchedStorageStrategy(threshold=4, monitor=monitor)
    lock = _CountingLock()
    depth_lock = _CountingLock(reentrant=True)
    flush_lock = _CountingLock()
    strategy._lock = lock  # type: ignore[assignment]
    strategy._depth_lock = depth_lock  # type: ignore[assignment]
    strategy._flush_lock = flush_lock  # type: ignore[assignment]

    items = [f"k{index}".encode() for index in range(4)]
    for index, key in enumerate(items):
        strategy.store(backend, key.decode(), key, ttl=index)

    lock_entries = lock.entries
    depth_entries = depth_lock.entries
    flush_entries = flush_lock.acquire_calls

    assert [key for key, _value, _ttl in backend.records] == [
        key.decode() for key in items
    ]
    assert [ttl for _key, _value, ttl in backend.records] == [0, 1, 2, 3]
    assert monitor.stores == [key.decode() for key in items]
    assert monitor.depths == [1, 2, 3, 4, 0]
    assert flush_entries == 1
    assert depth_entries == 5
    # Per-item release and depth publication are sequential lock acquisitions,
    # never a nested per-item flush/lock cycle.
    assert lock_entries <= 4 * len(items) + 4
    assert strategy.pending == 0
    assert lock.depth == 0
    assert depth_lock.depth == 0
    assert flush_lock.depth == 0

    # Empty flush performs no backend/monitor work and only its minimal locks.
    empty_monitor = _RecordingStoreMonitor()
    empty_backend = _RecordingBackend()
    empty = BatchedStorageStrategy(threshold=10, monitor=empty_monitor)
    empty_lock = _CountingLock()
    empty_depth_lock = _CountingLock(reentrant=True)
    empty_flush_lock = _CountingLock()
    empty._lock = empty_lock  # type: ignore[assignment]
    empty._depth_lock = empty_depth_lock  # type: ignore[assignment]
    empty._flush_lock = empty_flush_lock  # type: ignore[assignment]

    empty.flush()

    assert empty_backend.records == []
    assert empty_monitor.depths == []
    assert empty_monitor.stores == []
    assert empty_flush_lock.acquire_calls == 1
    assert empty_depth_lock.entries == 0
    assert empty_lock.entries <= 1


def test_batched_flush_preserves_value_identity_without_bulk_byte_copy() -> None:
    """Flushing references to buffered values instead of copying payload bytes."""
    monitor = _RecordingStoreMonitor()
    first = _RecordingBackend()
    second = _RecordingBackend()
    strategy = BatchedStorageStrategy(threshold=10_000, monitor=monitor)
    values: list[bytes] = []
    expected: list[tuple[_RecordingBackend, str, bytes, int | None]] = []

    for index in range(120):
        value = bytes([index % 256]) * 4096
        target = first if index % 2 == 0 else second
        key = f"key-{index}"
        ttl = index if index % 3 == 0 else None
        values.append(value)
        expected.append((target, key, value, ttl))
        strategy.store(target, key, value, ttl=ttl)

    tracemalloc.start()
    try:
        strategy.flush()
        _current, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    assert strategy.pending == 0
    assert len(first.records) + len(second.records) == len(expected)
    assert monitor.stores == [f"key-{index}" for index in range(120)]
    assert monitor.depths == [*range(1, 121), 0]
    payload_bytes = sum(len(value) for value in values)
    # Buffering/flush bookkeeping stays tiny relative to the 480 KiB payload;
    # a per-item payload copy would push peak above the payload size.
    assert peak <= 64 * 1024
    assert peak * 4 < payload_bytes
    for index in range(120):
        backend, key, value, ttl = expected[index]
        stored = first.records if backend is first else second.records
        # Even indices target ``first`` and odd indices target ``second``, so
        # each backend's record ordinal is the index of that parity.
        ordinal = index // 2
        stored_key, stored_value, stored_ttl = stored[ordinal]
        assert stored_key == key
        assert stored_value is value
        assert stored_ttl == ttl


# --------------------------------------------------------------------------- dupefilter NullMonitor


def test_dupefilter_null_monitor_telemetry_overhead_is_linear_and_clean(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exact NullMonitor admissions pay bounded linear fences and leave no backlog."""
    spider = Spider(name="null-monitor-perf")
    membership = MemoryMembershipFilter(maxsize=2000)
    duplicate_filter = BackendDupeFilter(
        None,
        key="dedup-null-perf",
        membership_filter=membership,
    )
    duplicate_filter.open(spider)

    counts = {"token": 0, "ref": 0, "emit": 0}
    original_token = dupefilter_module._MonitorFenceToken
    original_ref = dupefilter_module.ref

    def counting_token(thread_id: int, local_name: str) -> object:
        counts["token"] += 1
        return original_token(thread_id, local_name)

    def counting_ref(*args: Any, **kwargs: Any) -> Any:
        counts["ref"] += 1
        return original_ref(*args, **kwargs)

    monkeypatch.setattr(dupefilter_module, "_MonitorFenceToken", counting_token)
    monkeypatch.setattr(dupefilter_module, "ref", counting_ref)
    original_emit = duplicate_filter._emit_monitor

    def counting_emit(event: Any) -> None:
        counts["emit"] += 1
        original_emit(event)

    monkeypatch.setattr(duplicate_filter, "_emit_monitor", counting_emit)

    admissions = 60
    try:
        for index in range(admissions):
            request = Request(f"https://example.com/null/{index}")
            assert duplicate_filter.request_seen(request) is False
        assert counts["token"] <= 2 * admissions + 2
        assert counts["ref"] <= 3 * admissions + 4
        assert counts["emit"] <= admissions
        assert len(duplicate_filter._monitor_events) == 0
        assert duplicate_filter._monitor_drain_token is None
        assert duplicate_filter._active_monitor_requests == {}
        assert duplicate_filter._active_reservations == {}

        counts["token"] = counts["ref"] = counts["emit"] = 0
        for index in range(admissions):
            request = Request(f"https://example.com/null/{index}")
            assert duplicate_filter.request_seen(request) is True
        assert counts["token"] <= 2 * admissions + 2
        assert counts["ref"] <= 3 * admissions + 4
        assert counts["emit"] <= admissions
        assert len(duplicate_filter._monitor_events) == 0
        assert duplicate_filter._monitor_drain_token is None
        assert duplicate_filter._active_monitor_requests == {}
    finally:
        duplicate_filter.close("done")


# --------------------------------------------------------------------------- monitor hooks


class _RecordingStats:
    """Stats collector double recording key/call and lock state."""

    def __init__(self, lock: _CountingLock | None = None) -> None:
        self.calls: list[tuple[str, str]] = []
        self.lock = lock
        self.unlocked_calls = 0

    def _check_lock(self) -> None:
        if self.lock is not None and not self.lock.locked():
            self.unlocked_calls += 1

    def inc_value(self, key: str, **kwargs: Any) -> None:
        del kwargs
        self._check_lock()
        self.calls.append(("inc", key))

    def set_value(self, key: str, value: object, **kwargs: Any) -> None:
        del value, kwargs
        self._check_lock()
        self.calls.append(("set", key))


def test_stats_monitor_per_hook_lock_and_validation_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each hook takes one lock, validates once, and writes under that lock."""
    lock = _CountingLock(reentrant=True)
    stats = _RecordingStats(lock)
    monitor = ScrapyStatsMonitor(stats)
    monkeypatch.setattr(monitor, "_lock", lock)

    counts = {"int": 0, "num": 0, "tag": 0, "sensitive": 0}
    original_int = stats_module._exact_non_negative_int
    original_num = stats_module._exact_finite_number
    original_tag = stats_module._pop_rate_window_tag
    original_sensitive = stats_module._looks_sensitive_text

    def counting_int(value: object) -> int | None:
        counts["int"] += 1
        return original_int(value)

    def counting_num(value: object) -> int | float | None:
        counts["num"] += 1
        return original_num(value)

    def counting_tag(window: int | float) -> str:
        counts["tag"] += 1
        return original_tag(window)

    def counting_sensitive(value: object) -> bool:
        counts["sensitive"] += 1
        return original_sensitive(value)

    monkeypatch.setattr(stats_module, "_exact_non_negative_int", counting_int)
    monkeypatch.setattr(stats_module, "_exact_finite_number", counting_num)
    monkeypatch.setattr(stats_module, "_pop_rate_window_tag", counting_tag)
    monkeypatch.setattr(stats_module, "_looks_sensitive_text", counting_sensitive)

    iterations = 20
    for index in range(iterations):
        monitor.on_pop("q")
        monitor.on_last_pop_epoch(1_700_000_000.0 + index)
        monitor.on_queue_depth("q", 5)
        monitor.on_queue_depth("q", 5_000)
        monitor.on_pop_rate(60.0, 1.5)
        monitor.on_error("dedup", ValueError("x"))
        monitor.on_buffer_depth(3)
        monitor.on_filter_saturation(5, 10)

    hook_calls = 8 * iterations
    assert lock.entries == hook_calls
    assert lock.depth == 0
    assert stats.unlocked_calls == 0
    # Per-hook validation is constant; threshold is not revalidated per depth.
    assert counts["int"] <= 5 * iterations
    assert counts["num"] <= 3 * iterations
    assert counts["tag"] <= iterations
    assert counts["sensitive"] <= iterations
    keys = [key for _kind, key in stats.calls]
    assert keys.count("queue/pop_attempt_count") == iterations
    assert keys.count("queue/pop_count") == iterations
    assert keys.count("queue/depth") == 2 * iterations
    assert keys.count("queue/backpressure") == 2 * iterations
    assert keys.count("queue/pop_rate_1m") == iterations
    assert keys.count("queue/last_pop_epoch") == iterations
    assert keys.count("errors/dedup") == iterations
    assert keys.count("pipeline/buffer_depth") == iterations
    assert keys.count("dupefilter/filter_saturation") == iterations

    # Updating the threshold validates once; subsequent depth samples validate
    # only their depth argument.
    before_setter = counts["int"]
    monitor.backpressure_threshold = 7
    assert counts["int"] - before_setter == 1
    before_depth = counts["int"]
    for _ in range(iterations):
        monitor.on_queue_depth("q", 1)
    assert counts["int"] - before_depth == iterations


def test_stats_monitor_shared_lock_reused_and_released_on_failure() -> None:
    """Monitors wrapping one collector share a lock; failures release it."""
    stats = _RecordingStats()
    first = ScrapyStatsMonitor(stats)
    second = ScrapyStatsMonitor(stats)
    assert first._lock is second._lock
    assert stats_module._SHARED_STATS_LOCKS[id(stats)][1] is first._lock

    lock = _CountingLock(reentrant=True)
    failing = ScrapyStatsMonitor(_RecordingStats())

    class _BoomStats:
        def __init__(self) -> None:
            self.calls = 0

        def inc_value(self, key: str, **kwargs: Any) -> None:
            del key, kwargs
            self.calls += 1
            raise RuntimeError("collector down")

    boom = _BoomStats()
    failing._stats = boom  # type: ignore[assignment]
    failing._lock = lock
    failing.on_store("key")
    assert boom.calls == 1
    assert lock.entries == 1
    assert lock.depth == 0
    failing.on_store("key")
    assert lock.entries == 2
    assert lock.depth == 0

    # The shared lock registry is identity-keyed and reclaimed by weakref GC.
    key = id(stats)
    del first, second, stats
    gc.collect()
    assert key not in stats_module._SHARED_STATS_LOCKS


# --------------------------------------------------------------------------- settings


def test_settings_validation_hot_path_scales_with_provided_fields(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Programmatic validation visits each provided scalar field once."""
    counts = {"trusted": 0, "normalize": 0, "enforce": 0, "scalar": 0}
    originals = {
        "_trusted_settings_fields": settings_redacted._trusted_settings_fields,
        "_normalize_bundled_environment_scalar": (
            settings_redacted._normalize_bundled_environment_scalar
        ),
        "_enforce_bundled_programmatic_scalar": (
            settings_redacted._enforce_bundled_programmatic_scalar
        ),
        "_scalar_annotation_kind": settings_redacted._scalar_annotation_kind,
    }

    def wrap(name: str, key: str) -> Any:
        original = originals[name]

        def counting(*args: Any, **kwargs: Any) -> Any:
            counts[key] += 1
            return original(*args, **kwargs)

        return counting

    monkeypatch.setattr(
        settings_redacted,
        "_trusted_settings_fields",
        wrap("_trusted_settings_fields", "trusted"),
    )
    monkeypatch.setattr(
        settings_redacted,
        "_normalize_bundled_environment_scalar",
        wrap("_normalize_bundled_environment_scalar", "normalize"),
    )
    monkeypatch.setattr(
        settings_redacted,
        "_enforce_bundled_programmatic_scalar",
        wrap("_enforce_bundled_programmatic_scalar", "enforce"),
    )
    monkeypatch.setattr(
        settings_redacted,
        "_scalar_annotation_kind",
        wrap("_scalar_annotation_kind", "scalar"),
    )

    first = Settings(retry_attempts=4, retry_delay=2.5)
    assert first.retry_attempts == 4
    assert first.retry_delay == 2.5
    trusted_small = counts["trusted"]
    assert counts["normalize"] == 0
    assert counts["enforce"] <= 2
    assert counts["scalar"] <= 4
    assert trusted_small <= 6

    counts.update(trusted=0, normalize=0, enforce=0, scalar=0)
    many_values = {
        "retry_attempts": 4,
        "retry_delay": 2.5,
        "queue_max_item_bytes": 2048,
        "pipeline_max_item_bytes": 4096,
        "monitor_backpressure_threshold": 50,
        "monitor_pop_rate_window_s": 30.0,
        "queue_depth_sample_every": 10,
        "queue_delay_max_held": 5,
    }
    second = Settings(**many_values)
    assert second.queue_max_item_bytes == 2048
    assert counts["normalize"] == 0
    assert counts["enforce"] == len(many_values)
    assert counts["scalar"] <= 2 * len(many_values)
    # Trusted field metadata lookup is a constant per construction regardless of
    # how many values were supplied.
    assert counts["trusted"] <= max(trusted_small, 6)

    # Bundled backend member/string fast paths avoid registry lookup.
    import scrapy_extension.backends.registry as registry_module

    descriptor_calls = [0]
    original_descriptor = registry_module.get_descriptor

    def counting_descriptor(value: str) -> Any:
        descriptor_calls[0] += 1
        return original_descriptor(value)

    monkeypatch.setattr(registry_module, "get_descriptor", counting_descriptor)
    assert Settings(backend_type=BackendType.REDIS).backend_type is BackendType.REDIS
    assert Settings(backend_type="redis").backend_type is BackendType.REDIS
    assert descriptor_calls[0] == 0


def test_settings_environment_source_normalizes_only_supplied_values(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Environment source normalizes each supplied scalar once and skips shadowed."""
    for name in [key for key in os.environ if key.startswith("SCRAPY_")]:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("SCRAPY_RETRY_ATTEMPTS", "7")
    monkeypatch.setenv("SCRAPY_RETRY_DELAY", "3.5")
    monkeypatch.setenv("SCRAPY_QUEUE_DEPTH_SAMPLE_EVERY", "25")
    monkeypatch.setenv("SCRAPY_MONITOR_BACKPRESSURE_THRESHOLD", "42")

    normalized_fields: list[str] = []
    counts = {"normalize": 0, "enforce": 0, "scalar": 0, "trusted": 0}
    original_normalize = settings_redacted._normalize_bundled_environment_scalar
    original_enforce = settings_redacted._enforce_bundled_programmatic_scalar
    original_scalar = settings_redacted._scalar_annotation_kind
    original_trusted = settings_redacted._trusted_settings_fields

    def counting_normalize(
        settings_type: Any, field_name: Any, annotation: Any, value: Any
    ) -> object:
        counts["normalize"] += 1
        normalized_fields.append(field_name)
        return original_normalize(settings_type, field_name, annotation, value)

    def counting_enforce(
        settings_type: Any, field_name: Any, annotation: Any, value: Any
    ) -> object:
        counts["enforce"] += 1
        return original_enforce(settings_type, field_name, annotation, value)

    def counting_scalar(annotation: object) -> Any:
        counts["scalar"] += 1
        return original_scalar(annotation)

    def counting_trusted(settings_type: Any) -> Any:
        counts["trusted"] += 1
        return original_trusted(settings_type)

    monkeypatch.setattr(
        settings_redacted,
        "_normalize_bundled_environment_scalar",
        counting_normalize,
    )
    monkeypatch.setattr(
        settings_redacted,
        "_enforce_bundled_programmatic_scalar",
        counting_enforce,
    )
    monkeypatch.setattr(settings_redacted, "_scalar_annotation_kind", counting_scalar)
    monkeypatch.setattr(settings_redacted, "_trusted_settings_fields", counting_trusted)

    settings = Settings()
    assert settings.retry_attempts == 7
    assert settings.retry_delay == 3.5
    assert settings.queue_depth_sample_every == 25
    assert settings.monitor_backpressure_threshold == 42
    assert set(normalized_fields) == {
        "retry_attempts",
        "retry_delay",
        "queue_depth_sample_every",
        "monitor_backpressure_threshold",
    }
    assert counts["normalize"] == 4
    assert counts["enforce"] <= 4
    assert counts["scalar"] <= 8
    assert counts["trusted"] <= 6

    # A malformed lower-priority env value is not parsed when shadowed by an
    # explicit constructor value.
    monkeypatch.setenv("SCRAPY_RETRY_ATTEMPTS", "not-an-int")
    normalized_fields.clear()
    shadowed = Settings(retry_attempts=5)
    assert shadowed.retry_attempts == 5
    assert "retry_attempts" not in normalized_fields


def test_endpoint_validation_work_is_bounded_for_long_inputs() -> None:
    """Long port/host inputs are rejected/parsed without unbounded scans."""
    # An oversized decimal port must not reach int() (which would raise on
    # Python's digit limit after allocating a huge integer).
    assert parse_endpoint_port("9" * 100_000) is None
    assert parse_endpoint_port("0" * 100_000) is None
    assert parse_endpoint_port("0" * 99_999 + "80") == 80

    events_by_labels: dict[int, int] = {}
    for labels in (8, 32):
        host = ".".join(["a"] * labels)
        hits = 0

        def tracer(frame: Any, event: str, arg: Any) -> Any:
            nonlocal hits
            if (
                event == "line"
                and frame.f_code.co_filename == endpoint_validation.__file__
            ):
                hits += 1
            return tracer

        previous_trace = sys.gettrace()
        sys.settrace(tracer)
        try:
            assert parse_endpoint_host(host) == host
        finally:
            sys.settrace(previous_trace)
        events_by_labels[labels] = hits

    assert events_by_labels[32] <= 4 * events_by_labels[8] + 32


# --------------------------------------------------------------------------- backends


def test_circuit_breaker_hot_path_lock_scope_and_entry_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Backend calls run unlocked; successful/failed paths acquire at most thrice."""
    breaker = CircuitBreaker("hot")
    lock = _CountingLock()
    monkeypatch.setattr(breaker, "_lock", lock)
    observed: list[bool] = []

    def ok() -> int:
        observed.append(lock.locked())
        return 42

    for _ in range(20):
        assert breaker.call(ok) == 42

    assert observed == [False] * 20
    assert lock.entries <= 3 * 20 + 2
    assert lock.depth == 0
    assert breaker._pending_state_changes == []
    assert breaker.state is BreakerState.CLOSED

    lock.entries = 0

    def fail() -> None:
        observed.append(lock.locked())
        raise RuntimeError("backend failed")

    with pytest.raises(RuntimeError, match="backend failed"):
        breaker.call(fail)
    assert observed[-1] is False
    assert lock.entries <= 3
    assert lock.depth == 0
    assert breaker.failure_count == 1

    # Transition callbacks also run outside the breaker lock.
    callback_locks: list[bool] = []
    transition_breaker = CircuitBreaker(
        "hot-transition",
        failure_threshold=1,
        on_state_change=lambda _name, _state: callback_locks.append(
            bool(lock.locked())
        ),
    )
    transition_lock = _CountingLock()
    monkeypatch.setattr(transition_breaker, "_lock", transition_lock)

    def trip() -> None:
        raise RuntimeError("trip")

    # Reset the observer to inspect the transition lock instead of the first.
    transition_breaker._on_state_change = lambda _name, _state: callback_locks.append(
        transition_lock.locked()
    )
    with pytest.raises(RuntimeError, match="trip"):
        transition_breaker.call(trip)
    assert callback_locks == [False]
    assert transition_lock.entries <= 5
    assert transition_lock.depth == 0
    assert transition_breaker.state is BreakerState.OPEN


def test_backend_helpers_hash_once_and_ttl_validation_is_constant(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``_hash_item`` hashes once per call; TTL validation never hashes."""
    real_hashlib = backends_base.hashlib

    class _HashCounter:
        def __init__(self) -> None:
            self.calls = 0

        def sha256(self, data: bytes) -> Any:
            self.calls += 1
            return real_hashlib.sha256(data)

    counter = _HashCounter()
    monkeypatch.setattr(backends_base, "hashlib", counter)

    for _ in range(5):
        digest = _hash_item(b"item")
        assert len(digest) == 64
    assert counter.calls == 5

    with pytest.raises(TypeError):
        _hash_item("not-bytes")  # type: ignore[arg-type]
    assert counter.calls == 5

    _validate_ttl(None)
    _validate_ttl(1)
    _validate_ttl(3_600)
    assert counter.calls == 5
    for invalid in (0, -1, 1.5, True):
        with pytest.raises(ValueError):
            _validate_ttl(invalid)  # type: ignore[arg-type]
    assert counter.calls == 5


class _BackendDouble(QueueBackend, SetBackend, StorageBackend):
    """Minimal backend implementing every interface the manager tests touch."""

    def __init__(self) -> None:
        self.lock_observations: list[tuple[bool, bool]] = []
        self.manager: ConnectionManager | None = None
        self.breaker: CircuitBreaker | None = None
        self.push_calls = 0

    def _observe(self) -> None:
        manager_held = self.manager is not None and self.manager._lock.locked()
        breaker_held = (
            self.breaker is not None
            and getattr(self.breaker._lock, "locked", lambda: False)()
        )
        self.lock_observations.append((manager_held, breaker_held))

    def push(self, queue_name: str, item: bytes, priority: float = 0.0) -> None:
        del queue_name, item, priority
        self.push_calls += 1
        self._observe()

    def pop(self, queue_name: str, timeout: float = 0.0) -> bytes | None:
        del queue_name, timeout
        self._observe()
        return None

    def queue_len(self, queue_name: str) -> int:
        del queue_name
        return 0

    def clear_queue(self, queue_name: str) -> None:
        del queue_name

    def add(self, set_name: str, item: bytes) -> bool:
        del set_name, item
        return True

    def remove(self, set_name: str, item: bytes) -> bool:
        del set_name, item
        return True

    def contains(self, set_name: str, item: bytes) -> bool:
        del set_name, item
        return False

    def set_len(self, set_name: str) -> int:
        del set_name
        return 0

    def clear_set(self, set_name: str) -> None:
        del set_name

    def store(self, key: str, data: bytes, ttl: int | None = None) -> None:
        del key, data, ttl

    def retrieve(self, key: str) -> bytes | None:
        del key
        return None

    def delete(self, key: str) -> bool:
        del key
        return False

    def exists(self, key: str) -> bool:
        del key
        return False

    def ttl(self, key: str) -> int | None:
        del key
        return None

    def clear_storage(self, prefix: str | None = None) -> None:
        del prefix


def test_manager_hot_path_lock_scope_and_breaker_proxy_wrapping(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Manager getters take one lock; backend I/O runs unlocked; proxies repeat work."""
    manager = ConnectionManager(BackendType.REDIS)
    backend = _BackendDouble()
    backend.manager = manager
    manager._backend = backend
    manager._breaker_configured = True
    manager._breaker = None
    manager_lock = _CountingLock()
    monkeypatch.setattr(manager, "_lock", manager_lock)

    for _ in range(10):
        assert manager.get_queue_backend() is backend
    assert manager_lock.entries <= 10
    assert manager_lock.depth == 0
    assert backend.lock_observations == []

    breaker = CircuitBreaker("manager-hot")
    breaker_lock = _CountingLock(reentrant=True)
    monkeypatch.setattr(breaker, "_lock", breaker_lock)
    manager._breaker = breaker
    backend.breaker = breaker

    wrap_counts = {"queue": 0, "set": 0, "storage": 0}
    original_queue = breaker_module.wrap_queue_backend
    original_set = breaker_module.wrap_set_backend
    original_storage = breaker_module.wrap_storage_backend

    def counting_queue(*args: Any, **kwargs: Any) -> Any:
        wrap_counts["queue"] += 1
        return original_queue(*args, **kwargs)

    def counting_set(*args: Any, **kwargs: Any) -> Any:
        wrap_counts["set"] += 1
        return original_set(*args, **kwargs)

    def counting_storage(*args: Any, **kwargs: Any) -> Any:
        wrap_counts["storage"] += 1
        return original_storage(*args, **kwargs)

    monkeypatch.setattr(breaker_module, "wrap_queue_backend", counting_queue)
    monkeypatch.setattr(breaker_module, "wrap_set_backend", counting_set)
    monkeypatch.setattr(breaker_module, "wrap_storage_backend", counting_storage)

    manager_lock.entries = 0
    queue_proxies = [manager.get_queue_backend() for _ in range(5)]
    set_proxies = [manager.get_set_backend() for _ in range(5)]
    storage_proxies = [manager.get_storage_backend() for _ in range(5)]

    assert manager_lock.entries <= 2 * 15
    assert manager_lock.depth == 0
    # Set/storage proxies are cached across getters; queue proxy wrapping is
    # linear per getter (currently one fresh proxy per call).
    assert wrap_counts["set"] <= 1
    assert wrap_counts["storage"] <= 1
    assert wrap_counts["queue"] <= 5
    assert len({id(proxy) for proxy in set_proxies}) == 1
    assert len({id(proxy) for proxy in storage_proxies}) == 1
    assert all(queue_proxy._backend is backend for queue_proxy in queue_proxies)

    # I/O through a breaker-wrapped proxy runs with neither manager nor breaker
    # lock held.
    backend.lock_observations.clear()
    manager_lock.entries = 0
    queue_proxies[0].push("q", b"item")
    assert backend.push_calls == 1
    assert backend.lock_observations == [(False, False)]
    assert manager_lock.entries <= 1
    assert manager_lock.depth == 0
    assert breaker_lock.depth == 0

    # The durable push route snapshots the generation and calls unlocked.
    backend.lock_observations.clear()
    manager_lock.entries = 0
    receipt = manager._push_queue_with_durability("q", b"item", 1.0)
    assert receipt.worker_crash_durable is False
    assert backend.push_calls == 2
    assert backend.lock_observations == [(False, False)]
    assert manager_lock.entries <= 1
    assert manager_lock.depth == 0
    assert breaker_lock.depth == 0
