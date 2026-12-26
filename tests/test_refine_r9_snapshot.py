"""Round-9 refinement tests for the queue snapshot repository.

Covers:
- Fail-closed manifest-marker classification for every truncated prefix of
  current and sorted legacy manifests, including mid-key truncation, without
  slicing or copying oversized payloads.
- Zero-copy validation of exact immutable bytes, hostile buffer/view rejection,
  and reduced copy volume for multi-chunk reads with unchanged v4-v7 and hash
  semantics.
- Linear GC candidate grouping and bounded current-chunk key parsing while
  preserving generation ordering, deletion caps, and documented GC returns for
  missing/raw current manifests and the reader chunk-size ceiling.
- Hostile storage metadata and listing objects that must not dispatch untrusted
  hooks.
"""

from __future__ import annotations

import gc
import hashlib
import json
import tracemalloc
from collections.abc import Callable
from typing import Any

import pytest

import scrapy_extension.queue.snapshot as snapshot_module
from tests._package_frames import is_package_frame

_KEY = "queue:snapshot:v3:0::1:q"
_SCHEMA = "scrapy-extension.queue-strategy-snapshot"


def _measure_peak(function: Callable[[], Any]) -> tuple[Any, int]:
    gc.collect()
    tracemalloc.start()
    try:
        result = function()
        _current, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    return result, peak


class _MemoryStorage:
    def __init__(self) -> None:
        self.values: dict[str, bytes] = {}
        self.deleted: list[str] = []
        self.list_calls = 0
        self.list_override: object = None

    def store(self, key: str, value: bytes) -> None:
        self.values[key] = value

    def retrieve(self, key: str) -> bytes | None:
        return self.values.get(key)

    def delete(self, key: str) -> bool:
        existed = self.values.pop(key, None) is not None
        if existed:
            self.deleted.append(key)
        return existed

    def list_storage_keys(self, prefix: str, *, limit: int) -> object:
        self.list_calls += 1
        override = self.list_override
        if override is not None:
            if callable(override):
                return override(prefix, limit)
            return override
        return [key for key in self.values if key.startswith(prefix)][:limit]


# ---------------------------------------------------------------------------
# Manifest marker classification and bounded scanning
# ---------------------------------------------------------------------------

_CURRENT_MANIFEST = (
    b'{"schema":"scrapy-extension.queue-strategy-snapshot",'
    b'"version":7,"generation":"' + b"a" * 32 + b'","length":4,'
    b'"chunk_bytes":4,"chunks":1,"sha256":"' + b"0" * 64 + b'",'
    b'"state":"bytes"}'
)
_SORTED_LEGACY_MANIFEST = (
    b'{"chunk_bytes":4,"chunks":1,"generation":"'
    + b"a" * 32
    + b'","length":4,"schema":"scrapy-extension.queue-strategy-snapshot",'
    b'"sha256":"' + b"0" * 64 + b'","state":"bytes","version":7}'
)


@pytest.mark.parametrize(
    "manifest",
    [_CURRENT_MANIFEST, _SORTED_LEGACY_MANIFEST],
    ids=["current-schema-first", "sorted-chunk-bytes-first"],
)
def test_every_truncated_manifest_prefix_is_fenced(manifest: bytes) -> None:
    for cut in range(1, len(manifest) + 1):
        assert (
            snapshot_module.SnapshotRepository._has_current_manifest_marker(
                manifest[:cut]
            )
            is True
        ), cut


@pytest.mark.parametrize(
    "raw",
    [b'{"s', b'{"sc', b'{"schem', b'{"version":7,"s', b'{"schema"'],
    ids=["s", "sc", "schem", "after-field", "complete-key"],
)
def test_mid_schema_key_truncation_is_fenced_by_read(raw: bytes) -> None:
    storage = _MemoryStorage()
    storage.values[_KEY] = raw
    repository = snapshot_module.SnapshotRepository(
        storage, max_bytes=1_024, chunk_bytes=4
    )

    with pytest.raises(
        snapshot_module.SnapshotRepositoryError, match="manifest schema"
    ):
        repository.read(_KEY)


def test_marker_ignores_schema_text_in_values_and_arrays() -> None:
    for raw in (
        b'{"payload":"scrapy-extension.queue-strategy-snapshot","items":[]',
        b'{"payload":{"schema":"scrapy-extension.queue-strategy-snapshot"}}',
        b'{"items":["schema"],"padding":1}',
        b'{"schema":"wrong","x":1}',
    ):
        assert (
            snapshot_module.SnapshotRepository._has_current_manifest_marker(raw)
            is False
        )


def test_oversized_marker_scan_does_not_copy_or_slice_payload() -> None:
    invalid_schema = (
        b'{"schema":"scrapy-extension.queue-strategy-snapshot","padding":"'
        + b"x" * (2 * 1024 * 1024)
        + b'"}'
    )
    result, peak = _measure_peak(
        lambda: snapshot_module.SnapshotRepository._decode_manifest(invalid_schema)
    )
    assert result == (None, "Snapshot manifest schema is invalid.")
    assert peak < 64 * 1024

    legacy_shaped = b'{"schema":"wrong' + b"x" * (2 * 1024 * 1024) + b'"}'
    result, peak = _measure_peak(
        lambda: snapshot_module.SnapshotRepository._decode_manifest(legacy_shaped)
    )
    assert result == (None, None)
    assert peak < 64 * 1024

    leading_space = b" " * (2 * 1024 * 1024) + b'{"legacy":"value"}'
    result, peak = _measure_peak(
        lambda: snapshot_module.SnapshotRepository._decode_manifest(leading_space)
    )
    assert result == (None, None)
    assert peak < 64 * 1024

    spaced_object = b"{" + b" " * (2 * 1024 * 1024) + b'"legacy":1}'
    result, peak = _measure_peak(
        lambda: snapshot_module.SnapshotRepository._decode_manifest(spaced_object)
    )
    assert result == (None, None)
    assert peak < 64 * 1024


def test_marker_helper_control_interruption_clears_payload_locals(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    marker = b"snapshot-marker-private-marker"

    class _ControlFlow(BaseException):
        pass

    class _ExplodingPattern:
        def search(self, value: bytes, index: int) -> Any:
            del value, index
            raise _ControlFlow("marker scan interrupted")

    monkeypatch.setattr(snapshot_module, "_JSON_STRUCTURAL_BYTES", _ExplodingPattern())
    raw = b'{"payload":{"nested":"' + marker + b'"}}'

    with pytest.raises(_ControlFlow, match="marker scan interrupted") as exc_info:
        snapshot_module.SnapshotRepository._has_current_manifest_marker(raw)

    traceback = exc_info.value.__traceback__
    inspected = 0
    while traceback is not None:
        frame = traceback.tb_frame
        if is_package_frame(frame.f_code.co_filename):
            inspected += 1
            assert marker.decode() not in repr(frame.f_locals)
        traceback = traceback.tb_next
    assert inspected >= 1


# ---------------------------------------------------------------------------
# Hostile buffers and copy volume
# ---------------------------------------------------------------------------


class _LengthLiarBytes(bytes):
    def __len__(self) -> int:
        return 10**9


def test_copy_buffer_reuses_exact_bytes_and_copies_subclasses() -> None:
    exact = b"payload"
    copied, error = snapshot_module.SnapshotRepository._copy_buffer(exact, 32)
    assert error is None
    assert copied is exact

    subclass = _LengthLiarBytes(b"payload")
    copied, error = snapshot_module.SnapshotRepository._copy_buffer(subclass, 32)
    assert error is None
    assert type(copied) is bytes
    assert copied == b"payload"
    assert copied is not subclass


def test_copy_buffer_rejects_hostile_view_attributes_without_hooks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[str] = []

    class _HostileInt(int):
        def __lt__(self, other: object) -> bool:
            calls.append("lt")
            raise AssertionError("hostile comparison hook")

        def __gt__(self, other: object) -> bool:
            calls.append("gt")
            raise AssertionError("hostile comparison hook")

    class _FakeMemoryView:
        nbytes = _HostileInt(4)
        c_contiguous = True
        readonly = True
        obj = b"abcd"

        def __init__(self, value: object) -> None:
            del value

        def tobytes(self) -> bytes:
            raise AssertionError("must not copy hostile size")

        def release(self) -> None:
            return None

    monkeypatch.setattr(snapshot_module, "memoryview", _FakeMemoryView, raising=False)
    copied, error = snapshot_module.SnapshotRepository._copy_buffer(
        memoryview(b"abcd"), 8
    )

    assert copied is None
    assert error == snapshot_module._BUFFER_CONVERSION_FAILED
    assert calls == []


def test_copy_buffer_rejects_lying_bytes_subclass_conversion_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _LyingBytes(bytes):
        def __len__(self) -> int:
            return 4

    class _FakeMemoryView:
        nbytes = 4
        c_contiguous = True
        readonly = True
        obj = b"abcd"

        def __init__(self, value: object) -> None:
            del value

        def tobytes(self) -> bytes:
            return _LyingBytes(b"abcd")

        def release(self) -> None:
            return None

    monkeypatch.setattr(snapshot_module, "memoryview", _FakeMemoryView, raising=False)
    copied, error = snapshot_module.SnapshotRepository._copy_buffer(
        memoryview(b"abcd"), 8
    )

    assert copied is None
    assert error == snapshot_module._BUFFER_CONVERSION_FAILED


def test_copy_buffer_rejects_non_bytes_conversion_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _FakeMemoryView:
        nbytes = 4
        c_contiguous = True
        readonly = True
        obj = b"abcd"

        def __init__(self, value: object) -> None:
            del value

        def tobytes(self) -> bytearray:
            return bytearray(b"abcd")

        def release(self) -> None:
            return None

    monkeypatch.setattr(snapshot_module, "memoryview", _FakeMemoryView, raising=False)
    copied, error = snapshot_module.SnapshotRepository._copy_buffer(
        memoryview(b"abcd"), 8
    )

    assert copied is None
    assert error == snapshot_module._BUFFER_CONVERSION_FAILED


def test_copy_buffer_rejects_class_spoof_without_property_access() -> None:
    calls: list[str] = []

    class _Spoof:
        @property
        def __class__(self) -> type:
            calls.append("class")
            raise AssertionError("hostile class hook")

    copied, error = snapshot_module.SnapshotRepository._copy_buffer(_Spoof(), 8)

    assert copied is None
    assert error == snapshot_module._BUFFER_INVALID
    assert calls == []


def test_copy_buffer_clears_view_when_release_interrupts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    marker = b"snapshot-release-private-marker"

    class _ReleaseInterrupt(BaseException):
        pass

    class _FakeMemoryView:
        nbytes = 4
        c_contiguous = True
        readonly = True

        def __init__(self, value: object) -> None:
            del value
            self.obj = marker

        def tobytes(self) -> bytes:
            return b"abcd"

        def release(self) -> None:
            raise _ReleaseInterrupt("release interrupted")

    monkeypatch.setattr(snapshot_module, "memoryview", _FakeMemoryView, raising=False)
    with pytest.raises(_ReleaseInterrupt, match="release interrupted") as exc_info:
        snapshot_module.SnapshotRepository._copy_buffer(memoryview(marker), 8)

    traceback = exc_info.value.__traceback__
    inspected = 0
    while traceback is not None:
        frame = traceback.tb_frame
        if frame.f_code is snapshot_module.SnapshotRepository._copy_buffer.__code__:
            inspected += 1
            assert frame.f_locals["view"] is None
            assert frame.f_locals["value"] is None
            assert frame.f_locals["copied"] is None
            assert marker.decode() not in repr(frame.f_locals)
        traceback = traceback.tb_next
    assert inspected == 1


def test_multi_chunk_read_reuses_exact_bytes_and_assembles_with_one_copy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    storage = _MemoryStorage()
    chunk_bytes = 1_024
    chunk_count = 256
    payload = bytes(range(256)) * (chunk_bytes * chunk_count // 256)
    repository = snapshot_module.SnapshotRepository(
        storage,
        max_bytes=len(payload) * 2,
        chunk_bytes=chunk_bytes,
    )
    repository.commit(_KEY, payload)

    original_copy = snapshot_module.SnapshotRepository._copy_buffer
    reused: list[bool] = []

    def tracking_copy(value: object, maximum: int) -> tuple[bytes | None, str | None]:
        result, error = original_copy(value, maximum)
        if result is not None and type(value) is bytes:
            reused.append(result is value)
        return result, error

    monkeypatch.setattr(
        snapshot_module.SnapshotRepository,
        "_copy_buffer",
        staticmethod(tracking_copy),
    )
    read, peak = _measure_peak(lambda: repository.read(_KEY))

    assert read.found is True
    assert read.manifest is True
    assert type(read.state) is bytes
    assert read.state == payload
    assert len(reused) == chunk_count + 1
    assert all(reused)
    # One join allocation of the payload plus small manifest/key overhead; a
    # bytearray assembly plus final bytes conversion would peak near 2x.
    assert peak < int(len(payload) * 1.5)


def test_single_chunk_read_avoids_second_full_size_conversion() -> None:
    storage = _MemoryStorage()
    payload = bytes(range(256)) * 800
    repository = snapshot_module.SnapshotRepository(
        storage, max_bytes=len(payload) * 2, chunk_bytes=256 * 1024
    )
    repository.commit(_KEY, payload)
    manifest = json.loads(storage.values[_KEY])
    chunk_key = repository._chunk_key(_KEY, manifest["generation"], 0)

    read, peak = _measure_peak(lambda: repository.read(_KEY))

    assert read.found is True
    assert read.manifest is True
    assert type(read.state) is bytes
    assert read.state == payload
    assert read.state is storage.values[chunk_key]
    assert peak < int(len(payload) * 1.5)


@pytest.mark.parametrize("version", [4, 5, 6, 7])
def test_multi_chunk_read_formats_and_hash_semantics_are_unchanged(
    version: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    storage = _MemoryStorage()
    payload = b"0123456789abcdef12345"
    chunk_bytes = 8
    chunk_count = 3
    repository = snapshot_module.SnapshotRepository(
        storage, max_bytes=64, chunk_bytes=chunk_bytes
    )
    repository.commit(_KEY, payload)
    manifest = json.loads(storage.values[_KEY])
    generation = manifest["generation"]
    assert manifest["chunks"] == chunk_count

    if version != 7:
        for index in range(chunk_count):
            current_key = repository._chunk_key(_KEY, generation, index)
            legacy_key = (
                repository._v4_chunk_key(_KEY, generation, index)
                if version == 4
                else repository._legacy_chunk_key(_KEY, generation, index)
            )
            storage.values[legacy_key] = storage.values.pop(current_key)
        manifest["version"] = version
        if version in {4, 5}:
            del manifest["state"]
        storage.values[_KEY] = json.dumps(manifest).encode("utf-8")

    hash_calls: list[bytes] = []
    original_sha256 = hashlib.sha256

    def counting_sha256(value: bytes = b"") -> Any:
        hash_calls.append(value)
        return original_sha256(value)

    with monkeypatch.context() as scoped:
        scoped.setattr(snapshot_module.hashlib, "sha256", counting_sha256)
        read = repository.read(_KEY)

    assert read.found is True
    assert read.manifest is True
    assert read.generation == generation
    assert read.state == payload
    expected_hashes = {4: 1, 5: chunk_count + 1, 6: chunk_count + 1, 7: 2}
    assert len(hash_calls) == expected_hashes[version]


# ---------------------------------------------------------------------------
# GC grouping, parser bounds, and compatibility decisions
# ---------------------------------------------------------------------------

_KEY_PREFIX = "queue:snapshot-chunk:v2:" + "b" * 64 + ":"


def test_current_chunk_key_parser_rejects_oversized_suffix_without_copy() -> None:
    candidate = _KEY_PREFIX + "a" * 32 + ":" + "9" * 100_000
    result, peak = _measure_peak(
        lambda: snapshot_module.SnapshotRepository._parse_current_chunk_key(
            candidate, _KEY_PREFIX
        )
    )

    assert result is None
    assert peak < 16 * 1024
    assert snapshot_module.SnapshotRepository._parse_current_chunk_key(
        _KEY_PREFIX + "a" * 32 + ":0", _KEY_PREFIX
    ) == ("a" * 32, 0)
    assert snapshot_module.SnapshotRepository._parse_current_chunk_key(
        _KEY_PREFIX + "f" * 32 + ":4095", _KEY_PREFIX
    ) == ("f" * 32, 4095)


class _CountingGeneration(str):
    comparisons = 0

    def __eq__(self, other: object) -> bool:
        type(self).comparisons += 1
        return str.__eq__(self, other)

    def __ne__(self, other: object) -> bool:
        type(self).comparisons += 1
        return str.__ne__(self, other)

    __hash__ = str.__hash__


def test_gc_candidate_processing_is_linear_not_generations_times_candidates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    storage = _MemoryStorage()
    repository = snapshot_module.SnapshotRepository(
        storage, max_bytes=64, chunk_bytes=8
    )
    repository.commit(_KEY, b"state")
    generation_count = 8
    chunks_per_generation = 100
    for generation in range(generation_count):
        generation_hex = f"{generation:032x}"
        for index in range(chunks_per_generation):
            storage.values[
                snapshot_module.SnapshotRepository._chunk_key(
                    _KEY, generation_hex, index
                )
            ] = b"stale"

    original_parse = snapshot_module.SnapshotRepository._parse_current_chunk_key

    def counting_parse(key: str, prefix: str) -> tuple[str, int] | None:
        parsed = original_parse(key, prefix)
        if parsed is None:
            return None
        return _CountingGeneration(parsed[0]), parsed[1]

    monkeypatch.setattr(
        snapshot_module.SnapshotRepository,
        "_parse_current_chunk_key",
        staticmethod(counting_parse),
    )
    _CountingGeneration.comparisons = 0
    candidates = generation_count * chunks_per_generation

    deleted = repository.gc(_KEY, quiescent=True, max_generations=4, max_deletions=40)

    assert deleted == 40
    assert len(storage.deleted) == 40
    # A per-generation scan over all parsed candidates would perform
    # max_generations * candidates comparisons (~3200 here); grouping keeps
    # comparison work linear in the candidate count.
    assert _CountingGeneration.comparisons <= 3 * candidates + 200


def test_gc_grouping_preserves_generation_and_listing_order() -> None:
    storage = _MemoryStorage()
    repository = snapshot_module.SnapshotRepository(
        storage, max_bytes=64, chunk_bytes=8
    )
    repository.commit(_KEY, b"state")
    generation_a = "a" * 32
    generation_b = "b" * 32
    generation_c = "c" * 32
    keys = {
        "a0": snapshot_module.SnapshotRepository._chunk_key(_KEY, generation_a, 0),
        "a1": snapshot_module.SnapshotRepository._chunk_key(_KEY, generation_a, 1),
        "b0": snapshot_module.SnapshotRepository._chunk_key(_KEY, generation_b, 0),
        "b1": snapshot_module.SnapshotRepository._chunk_key(_KEY, generation_b, 1),
        "c0": snapshot_module.SnapshotRepository._chunk_key(_KEY, generation_c, 0),
    }
    for value in keys.values():
        storage.values[value] = b"stale"
    listing = [keys["b1"], keys["a0"], keys["b0"], keys["a1"], keys["c0"], keys["b1"]]
    storage.list_override = lambda _prefix, _limit: list(listing)

    deleted = repository.gc(_KEY, quiescent=True, max_generations=2, max_deletions=3)

    assert deleted == 3
    assert storage.deleted == [keys["a0"], keys["a1"], keys["b1"]]
    assert keys["b0"] in storage.values
    assert keys["c0"] in storage.values


def test_gc_returns_zero_without_listing_for_absent_or_raw_manifest() -> None:
    storage = _MemoryStorage()
    repository = snapshot_module.SnapshotRepository(
        storage, max_bytes=64, chunk_bytes=8
    )
    stale_key = snapshot_module.SnapshotRepository._chunk_key(_KEY, "d" * 32, 0)
    storage.values[_KEY] = b"legacy-raw-state"
    storage.values[stale_key] = b"stale"

    assert repository.gc(_KEY, quiescent=True) == 0
    assert storage.list_calls == 0
    assert stale_key in storage.values

    del storage.values[_KEY]
    assert repository.gc(_KEY, quiescent=True) == 0
    assert storage.list_calls == 0
    assert stale_key in storage.values


def test_reader_rejects_chunk_bytes_above_configured_ceiling() -> None:
    storage = _MemoryStorage()
    writer = snapshot_module.SnapshotRepository(
        storage, max_bytes=4_096, chunk_bytes=32
    )
    writer.commit(_KEY, b"payload")
    reader = snapshot_module.SnapshotRepository(
        storage, max_bytes=4_096, chunk_bytes=16
    )

    with pytest.raises(snapshot_module.SnapshotRepositoryError, match="size limit"):
        reader.read(_KEY)


# ---------------------------------------------------------------------------
# Hostile storage metadata and listings
# ---------------------------------------------------------------------------


def test_hostile_backend_type_str_subclass_does_not_dispatch_hooks() -> None:
    calls: list[str] = []

    class _HostileStr(str):
        def __hash__(self) -> int:
            calls.append("hash")
            raise AssertionError("hostile hash hook")

        def __eq__(self, other: object) -> bool:
            calls.append("eq")
            raise AssertionError("hostile equality hook")

        def __ne__(self, other: object) -> bool:
            calls.append("ne")
            raise AssertionError("hostile equality hook")

        def __str__(self) -> str:
            calls.append("str")
            raise AssertionError("hostile str hook")

        def __repr__(self) -> str:
            calls.append("repr")
            raise AssertionError("hostile repr hook")

    storage = _MemoryStorage()
    storage.backend_type = _HostileStr("memcached")  # type: ignore[attr-defined]
    repository = snapshot_module.SnapshotRepository(
        storage, max_bytes=64, chunk_bytes=4
    )

    with pytest.raises(
        snapshot_module.SnapshotRepositoryError, match="storage backend limit"
    ):
        repository.read("k" * 251)
    assert calls == []


def test_commit_rejects_class_spoof_state_without_property_access() -> None:
    calls: list[str] = []

    class _SpoofState:
        @property
        def __class__(self) -> type:
            calls.append("class")
            raise AssertionError("hostile class hook")

    storage = _MemoryStorage()
    repository = snapshot_module.SnapshotRepository(
        storage, max_bytes=64, chunk_bytes=4
    )

    with pytest.raises(snapshot_module.SnapshotRepositoryError, match="invalid type"):
        repository.commit(_KEY, _SpoofState())  # type: ignore[arg-type]
    assert calls == []


def test_gc_accepts_iterable_listing_without_probing_class_property() -> None:
    storage = _MemoryStorage()
    repository = snapshot_module.SnapshotRepository(
        storage, max_bytes=64, chunk_bytes=8
    )
    repository.commit(_KEY, b"state")
    old_key = snapshot_module.SnapshotRepository._chunk_key(_KEY, "e" * 32, 0)
    storage.values[old_key] = b"old"

    class _SpoofListing:
        class_calls = 0

        @property
        def __class__(self) -> type:
            type(self).class_calls += 1
            raise AssertionError("hostile class hook")

        def __iter__(self) -> Any:
            return iter([old_key])

    storage.list_override = lambda _prefix, _limit: _SpoofListing()

    assert repository.gc(_KEY, quiescent=True) == 1
    assert _SpoofListing.class_calls == 0
    assert old_key not in storage.values
