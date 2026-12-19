"""Deterministic regression guards for hot-path complexity invariants.

The assertions here use call/hash/operation instrumentation instead of brittle
wall-clock limits so they stay stable on slow or contended CI workers. Two
small smoke checks use deliberately generous bounds only to catch catastrophic
throughput regressions.

Covered hot paths:
- Escaped JSON codec serialization/deserialization traversal counts.
- Snapshot repository chunk hashing and manifest encoding counts.
- Bloom/cuckoo/memory dedup filter per-operation work.
- Priority bucket-name memoization and round-robin O(1) cursor work.
- Time-wheel slot discovery (no per-entry rescanning).
- Connection-manager registry key normalization scaling.
- Exception-redaction graph traversal and leaf inspection counts.
"""

from __future__ import annotations

import hashlib
import time
from collections import OrderedDict, deque
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

import scrapy_extension.backends._json_codec as json_codec
import scrapy_extension.backends.connectors._manager as manager_module
import scrapy_extension.dupefilter.filters.bloom_filter as bloom_module
import scrapy_extension.dupefilter.filters.cuckoo_filter as cuckoo_module
import scrapy_extension.exceptions.base as exceptions_base
import scrapy_extension.queue.strategies.priority as priority_module
from scrapy_extension.backends.base import JSONSerializer
from scrapy_extension.backends.connectors._manager import ConnectionManager
from scrapy_extension.dupefilter.filters.bloom_filter import BloomMembershipFilter
from scrapy_extension.dupefilter.filters.cuckoo_filter import CuckooMembershipFilter
from scrapy_extension.dupefilter.filters.memory_filter import MemoryMembershipFilter
from scrapy_extension.exceptions.base import _redact_message
from scrapy_extension.queue.snapshot import SnapshotRepository
from scrapy_extension.queue.strategies.priority import PriorityQueueStrategy
from scrapy_extension.queue.strategies.round_robin import RoundRobinQueueStrategy
from scrapy_extension.queue.strategies.time_wheel import TimeWheelQueueStrategy

_SNAPSHOT_KEY = "queue:snapshot:v3:0::1:q"


@contextmanager
def _count_calls(target: Any, name: str) -> Iterator[list[int]]:
    """Count pass-through invocations of ``target.name`` for the block."""
    real = getattr(target, name)
    calls = [0]

    def counting(*args: Any, **kwargs: Any) -> Any:
        calls[0] += 1
        return real(*args, **kwargs)

    with patch.object(target, name, side_effect=counting):
        yield calls


def _json_payload(item_count: int) -> dict[str, Any]:
    """Build a representative request-like payload with rich leaf types."""
    return {
        "items": [
            {
                "id": index,
                "url": f"https://example.com/{index}",
                "tags": ["a", "b"],
                "raw": b"x",
            }
            for index in range(item_count)
        ]
    }


# --------------------------------------------------------------------------- JSON codec


def test_json_serialize_visits_each_node_linearly() -> None:
    """Encoding traversal must grow linearly with payload nodes, not quadratically."""
    serializer = JSONSerializer()
    counts: dict[int, int] = {}
    for item_count in (50, 200):
        encoded = serializer.serialize(_json_payload(item_count))
        with _count_calls(json_codec, "_encode_json_value") as calls:
            reencoded = serializer.serialize(_json_payload(item_count))
        assert reencoded == encoded
        assert calls[0] > 0
        counts[item_count] = calls[0]

    decoded = serializer.deserialize(encoded)
    assert decoded["items"][-1]["raw"] == b"x"
    # 4x the nodes may add at most a constant offset; a repeated full-tree scan
    # would be a multiple of the whole node count and fail this bound.
    assert counts[200] <= 4 * counts[50] + 8


def test_json_deserialize_decodes_each_object_once() -> None:
    """Single-pass marker decode must call the hook once per JSON object."""
    serializer = JSONSerializer()
    counts: dict[int, int] = {}
    for item_count in (50, 200):
        encoded = serializer.serialize(_json_payload(item_count))
        with _count_calls(json_codec, "_decode_marker_dict") as calls:
            decoded = serializer.deserialize(encoded)
        assert decoded["items"][-1]["raw"] == b"x"
        counts[item_count] = calls[0]
        # Top-level object + one item object + one bytes marker object per item.
        assert counts[item_count] == 2 * item_count + 1

    assert counts[200] == 4 * counts[50] - 3


# --------------------------------------------------------------------------- snapshot


class _DictStorage:
    """Minimal in-memory storage double with call counters."""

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


def test_snapshot_chunk_hashing_and_manifest_encoding_are_bounded() -> None:
    """Chunked commits must not rehash the payload or re-encode the manifest."""
    storage = _DictStorage()
    chunk_bytes = 256
    chunk_count = 16
    payload = bytes(range(256)) * chunk_count
    repository = SnapshotRepository(
        storage,
        max_bytes=chunk_bytes * chunk_count * 2,
        chunk_bytes=chunk_bytes,
    )

    with (
        _count_calls(hashlib, "sha256") as sha_calls,
        _count_calls(SnapshotRepository, "_encode_manifest") as manifest_calls,
    ):
        repository.commit(_SNAPSHOT_KEY, payload)
        commit_hashes = sha_calls[0]
        commit_manifest_encodes = manifest_calls[0]

    # One key digest per chunk plus the single payload checksum (bounded by a
    # small margin so caching the key digest is allowed).
    assert commit_hashes <= chunk_count + 2
    assert commit_hashes >= 1
    assert commit_manifest_encodes == 1
    assert storage.store_calls == chunk_count + 1

    with _count_calls(hashlib, "sha256") as sha_calls:
        read = repository.read(_SNAPSHOT_KEY)
        read_hashes = sha_calls[0]

    assert read.found is True
    assert read.state == payload
    assert read_hashes <= chunk_count + 2
    assert read_hashes >= 1
    assert storage.retrieve_calls == chunk_count + 1


# --------------------------------------------------------------------------- dedup filters


def test_bloom_filter_hashes_per_operation_scale_with_hash_count() -> None:
    """Bloom add/contains hash exactly k times per item; total work is linear."""
    filter_ = BloomMembershipFilter(capacity=1000, error_rate=0.01)
    hash_count = filter_.num_hashes
    assert hash_count >= 1
    item = b"https://example.com/bloom"

    with _count_calls(bloom_module.hashlib, "sha256") as calls:
        assert filter_.add(item) is True
        add_calls = calls[0]
        calls[0] = 0
        assert item in filter_
        contains_calls = calls[0]

    assert add_calls == hash_count
    assert contains_calls == hash_count

    second = BloomMembershipFilter(capacity=2000, error_rate=0.01)
    items = [f"https://example.com/{index}".encode() for index in range(50)]
    with _count_calls(bloom_module.hashlib, "sha256") as calls:
        for value in items:
            second.add(value)
    assert calls[0] == len(items) * second.num_hashes


def test_cuckoo_filter_hash_work_is_independent_of_table_size() -> None:
    """Cuckoo add/contains use a constant number of SHA-256 calls."""
    item = b"https://example.com/cuckoo"
    for capacity in (1000, 100_000):
        filter_ = CuckooMembershipFilter(capacity=capacity, error_rate=0.01)
        with _count_calls(cuckoo_module.hashlib, "sha256") as calls:
            assert filter_.add(item) is True
            add_calls = calls[0]
            calls[0] = 0
            assert item in filter_
            contains_calls = calls[0]

        assert add_calls == 2
        assert contains_calls == 2


class _CountingOrderedDict(OrderedDict):
    """OrderedDict that counts method invocations used by the memory filter."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.ops = 0
        super().__init__(*args, **kwargs)

    def __contains__(self, key: object) -> bool:
        self.ops += 1
        return super().__contains__(key)

    def __setitem__(self, key: Any, value: Any) -> None:
        self.ops += 1
        super().__setitem__(key, value)

    def __delitem__(self, key: Any) -> None:
        self.ops += 1
        super().__delitem__(key)

    def __len__(self) -> int:
        self.ops += 1
        return super().__len__()

    def move_to_end(self, key: Any, last: bool = True) -> None:
        self.ops += 1
        super().move_to_end(key, last=last)

    def popitem(self, last: bool = True) -> tuple[Any, Any]:
        self.ops += 1
        return super().popitem(last=last)

    def clear(self) -> None:
        self.ops += 1
        super().clear()


def test_memory_filter_lru_operations_stay_constant_work() -> None:
    """Each bounded LRU add/membership check performs a constant number of ops."""
    filter_ = MemoryMembershipFilter(maxsize=64)
    counting = _CountingOrderedDict()
    filter_._data = counting
    items = [f"fingerprint-{index}".encode() for index in range(300)]

    for item in items:
        filter_.add(item)
    assert len(filter_) == 64
    assert counting.ops <= 6 * len(items)

    counting.ops = 0
    for item in items:
        _ = item in filter_
    assert counting.ops <= 3 * len(items)


# --------------------------------------------------------------------------- queue strategies


def test_priority_bucket_names_are_memoized_after_first_scan() -> None:
    """Repeated priority scans must not recompute physical bucket names."""
    manager = MagicMock(name="ConnectionManager")
    manager.backend_type = "redis"
    backend = MagicMock(name="QueueBackend")
    backend.pop.return_value = None
    manager.get_queue_backend.return_value = backend
    strategy = PriorityQueueStrategy(manager, levels=8)

    with _count_calls(priority_module, "physical_strategy_queue_name") as calls:
        assert strategy.pop("jobs", 0.0) is None
        first_scan_resolutions = calls[0]
        calls[0] = 0
        for _ in range(25):
            assert strategy.pop("jobs", 0.0) is None
        repeat_scan_resolutions = calls[0]

    assert first_scan_resolutions == 8
    assert repeat_scan_resolutions == 0
    assert backend.pop.call_count == 8 * 26
    names = {strategy._bucket_queue("jobs", level) for level in range(8)}
    assert len(names) == 8


class _CountingView:
    """Iterable view that counts how many entries a caller actually pulls."""

    def __init__(self, owner: _CountingSources, view: Any) -> None:
        self._owner = owner
        self._view = view

    def __iter__(self) -> Iterator[Any]:
        for entry in self._view:
            self._owner.yielded += 1
            yield entry


class _CountingSources(OrderedDict):
    """OrderedDict that counts method calls and yielded entries."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.ops = 0
        self.yielded = 0
        super().__init__(*args, **kwargs)

    def items(self) -> _CountingView:
        self.ops += 1
        return _CountingView(self, super().items())

    def keys(self) -> _CountingView:
        self.ops += 1
        return _CountingView(self, super().keys())

    def values(self) -> _CountingView:
        self.ops += 1
        return _CountingView(self, super().values())

    def __iter__(self) -> Iterator[Any]:
        self.ops += 1
        for key in super().__iter__():
            self.yielded += 1
            yield key

    def __contains__(self, key: object) -> bool:
        self.ops += 1
        return super().__contains__(key)

    def __setitem__(self, key: Any, value: Any) -> None:
        self.ops += 1
        super().__setitem__(key, value)

    def __delitem__(self, key: Any) -> None:
        self.ops += 1
        super().__delitem__(key)

    def __len__(self) -> int:
        self.ops += 1
        return super().__len__()

    def get(self, key: Any, default: Any = None) -> Any:
        self.ops += 1
        return super().get(key, default)

    def move_to_end(self, key: Any, last: bool = True) -> None:
        self.ops += 1
        super().move_to_end(key, last=last)

    def clear(self) -> None:
        self.ops += 1
        super().clear()


def test_round_robin_draining_sources_reads_cursor_in_constant_work() -> None:
    """Each round-robin pop must touch only the cursor source, not all sources."""
    strategy = RoundRobinQueueStrategy(MagicMock(name="ConnectionManager"))
    source_count = 400
    for index in range(source_count):
        strategy.push("jobs", b"item", source=f"source-{index}")

    counting = _CountingSources(strategy._sources)
    strategy._sources = counting
    counting.ops = 0
    counting.yielded = 0

    popped = [strategy.pop("jobs") for _ in range(source_count)]
    assert all(item == b"item" for item in popped)
    assert strategy.pop("jobs") is None
    assert counting.yielded <= 2 * source_count
    assert counting.ops <= 8 * source_count


class _CountingDeque(deque):
    """Deque that counts __getitem__ subscriptions."""

    def __init__(self, iterable: Any = ()) -> None:
        super().__init__(iterable)
        self.reads = 0

    def __getitem__(self, index: Any) -> Any:
        self.reads += 1
        return super().__getitem__(index)


def test_time_wheel_drain_discovery_reads_slot_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Slot discovery must not rescan entries or recompute a slot minimum per item."""
    manager = MagicMock(name="ConnectionManager")
    backend = MagicMock(name="QueueBackend")
    backend.pop.return_value = None
    manager.get_queue_backend.return_value = backend
    clock = [0.0]
    strategy = TimeWheelQueueStrategy(
        manager,
        wheel_size=4,
        ticks_per_second=1.0,
        clock=lambda: clock[0],
    )
    item_count = 200
    for index in range(item_count):
        strategy.push("jobs", index.to_bytes(4, "big"), delay=1.0)

    counting_slot = _CountingDeque(strategy._wheel[1])
    strategy._wheel[1] = counting_slot
    recomputed_slots: list[int] = []
    original = strategy._recompute_slot_min_deadline

    def record(slot: int) -> None:
        recomputed_slots.append(slot)
        original(slot)

    monkeypatch.setattr(strategy, "_recompute_slot_min_deadline", record)
    clock[0] = 1.0

    assert strategy.pop("jobs") is None

    assert backend.push.call_count == item_count
    assert counting_slot.reads == 1
    assert recomputed_slots == [1]
    assert strategy._slot_min_deadlines[1] is None


# --------------------------------------------------------------------------- registry key


def test_registry_key_normalization_scales_linearly_with_entries() -> None:
    """Registry key hashing work grows linearly with nested settings entries."""

    def settings(entry_count: int) -> dict[str, Any]:
        return {
            f"opt{index}": {
                "value": index,
                "nested": [index, index + 1, f"v{index}"],
            }
            for index in range(entry_count)
        }

    counts: dict[int, tuple[int, int]] = {}
    for entry_count in (20, 80):
        with (
            _count_calls(manager_module, "_normalize_registry_value") as normalize,
            _count_calls(manager_module, "_canonical_registry_json") as canonical,
        ):
            key = ConnectionManager._registry_key("custom", settings(entry_count))
        assert key.startswith("custom:")
        counts[entry_count] = (normalize[0], canonical[0])

    assert counts[20][0] > 0
    assert counts[20][1] > 0
    assert counts[80][0] <= 5 * counts[20][0]
    assert counts[80][1] <= 5 * counts[20][1]

    forward = settings(10)
    reordered = dict(reversed(list(forward.items())))
    assert ConnectionManager._registry_key("custom", forward) == (
        ConnectionManager._registry_key("custom", reordered)
    )
    assert ConnectionManager._registry_key("custom", {"password": "one"}) == (
        ConnectionManager._registry_key("custom", {"password": "one"})
    )
    assert ConnectionManager._registry_key("custom", {"password": "one"}) != (
        ConnectionManager._registry_key("custom", {"password": "two"})
    )


# --------------------------------------------------------------------------- redaction


def _shared_config_graph(depth: int) -> dict[str, Any]:
    """Build a diamond DAG whose shared sub-config is referenced twice per level."""
    node: dict[str, Any] = {"secret": "hunter2", "leaf": ["x", "y"]}
    for _ in range(depth):
        node = {"a": node, "b": node}
    return node


def test_redaction_traverses_shared_config_graph_once() -> None:
    """Redaction must not walk shared sub-configs exponentially."""
    calls_by_depth: dict[int, int] = {}
    for depth in (4, 12):
        with _count_calls(exceptions_base, "_is_sensitive_name") as calls:
            rendered = _redact_message(
                "failed with hunter2", _shared_config_graph(depth)
            )
        assert rendered == "failed with ***REDACTED***"
        calls_by_depth[depth] = calls[0]

    # Only the unique nodes on the shared path are inspected: linear in depth.
    assert calls_by_depth[12] <= calls_by_depth[4] + 4 * (12 - 4)
    assert calls_by_depth[12] <= 64


def test_redaction_inspects_each_config_leaf_once() -> None:
    """Redaction inspects every sensitive leaf exactly once."""
    leaves = [f"secret-{index}" for index in range(100)]
    message = "failed: " + " ".join(leaves)

    with _count_calls(exceptions_base, "_looks_sensitive_text") as calls:
        rendered = _redact_message(message, leaves)

    assert calls[0] == len(leaves)
    assert "secret-0" not in rendered
    assert rendered.count("***REDACTED***") == len(leaves)


# --------------------------------------------------------------------------- smoke checks


def test_json_roundtrip_throughput_smoke() -> None:
    """Very generous ceiling for the representative JSON encode/decode pair."""
    serializer = JSONSerializer()
    payload = _json_payload(200)
    started = time.perf_counter()
    for _ in range(20):
        encoded = serializer.serialize(payload)
        decoded = serializer.deserialize(encoded)
    elapsed = time.perf_counter() - started

    assert decoded["items"][-1]["raw"] == b"x"
    assert elapsed < 2.0


def test_large_message_redaction_smoke() -> None:
    """Very generous ceiling for redacting a large benign diagnostic message."""
    message = ("log line " * 100 + "\n") * 40
    started = time.perf_counter()
    rendered = _redact_message(message, None)
    elapsed = time.perf_counter() - started

    assert rendered == message
    assert elapsed < 2.0
