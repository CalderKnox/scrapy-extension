"""Round-2 deterministic guards for codec, redaction, and snapshot hot paths.

These assertions instrument call counts and pattern dispatch rather than using
timing thresholds so they remain stable under contended CI workers. Two small
smoke checks catch catastrophic throughput regressions.

Covered invariants:
- Exact built-in JSON values take the fast encoder path; cyclic containers
  raise the standard ``json.dumps`` circular-reference ``ValueError``.
- Benign diagnostic text skips every message-level redaction scanner, while
  sensitive, container-valued, and Unicode case-folded inputs still redact.
- Snapshot commits/reads derive the logical-key digest once per operation,
  cache the legacy encoded prefix across chunks, and GC never rehashes the
  logical key per candidate.
"""

from __future__ import annotations

import hashlib
import json
import time
from datetime import date, datetime, timezone
from typing import Any

import pytest
from pydantic import SecretStr

import scrapy_extension.backends._json_codec as json_codec
import scrapy_extension.exceptions.base as exceptions_base
import scrapy_extension.queue.snapshot as snapshot_module
from scrapy_extension.backends.base import JSONSerializer
from scrapy_extension.exceptions.base import _looks_sensitive_text, _redact_message
from scrapy_extension.queue.snapshot import SnapshotRepository

_SNAPSHOT_KEY = "queue:snapshot:v3:0::1:q"


class _DictStorage:
    """In-memory snapshot storage double with chunk deletion over a listing."""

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
        return [key for key in self.values if key.startswith(prefix)][:limit]


class _CountingPattern:
    """Proxy for a compiled regex that counts dispatch calls."""

    def __init__(self, pattern: Any) -> None:
        self._pattern = pattern
        self.calls = 0

    def sub(self, *args: Any, **kwargs: Any) -> Any:
        self.calls += 1
        return self._pattern.sub(*args, **kwargs)

    def search(self, *args: Any, **kwargs: Any) -> Any:
        self.calls += 1
        return self._pattern.search(*args, **kwargs)

    def match(self, *args: Any, **kwargs: Any) -> Any:
        self.calls += 1
        return self._pattern.match(*args, **kwargs)


def _counting_hashlib(
    monkeypatch: pytest.MonkeyPatch,
) -> list[int]:
    """Patch ``hashlib.sha256`` inside the snapshot module and record sizes."""
    real = hashlib.sha256
    calls: list[int] = []

    def counting(value: bytes = b"", *args: Any, **kwargs: Any) -> Any:
        calls.append(len(value))
        return real(value, *args, **kwargs)

    monkeypatch.setattr(snapshot_module.hashlib, "sha256", counting)
    return calls


# --------------------------------------------------------------------------- JSON codec


def _mixed_payload(item_count: int) -> dict[str, Any]:
    return {
        "items": [
            {
                "id": index,
                "url": f"https://example.com/{index}",
                "tags": ["a", "b"],
                "raw": b"x",
                "day": date(2026, 1, 2),
                "when": datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc),
            }
            for index in range(item_count)
        ]
    }


def test_json_exact_builtin_payload_bypasses_slow_dispatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Plain request-like values encode without the subclass/rich slow path."""
    slow_calls = 0
    original_slow = json_codec._encode_json_value_slow

    def counting_slow(obj: object, active: set[int]) -> object:
        nonlocal slow_calls
        slow_calls += 1
        return original_slow(obj, active)

    default_calls = 0
    original_default = json_codec._json_default

    def counting_default(obj: object) -> object:
        nonlocal default_calls
        default_calls += 1
        return original_default(obj)

    monkeypatch.setattr(json_codec, "_encode_json_value_slow", counting_slow)
    monkeypatch.setattr(json_codec, "_json_default", counting_default)
    payload = _mixed_payload(100)
    wire = JSONSerializer().serialize(payload)

    assert slow_calls == 0
    assert default_calls == 0
    assert JSONSerializer().deserialize(wire) == payload


def test_json_subclass_values_still_use_slow_dispatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Subclasses keep the historical validation/decoding dispatch path."""

    class Label(str):
        pass

    class Mapping(dict[str, object]):
        pass

    slow_calls = 0
    original_slow = json_codec._encode_json_value_slow

    def counting_slow(obj: object, active: set[int]) -> object:
        nonlocal slow_calls
        slow_calls += 1
        return original_slow(obj, active)

    monkeypatch.setattr(json_codec, "_encode_json_value_slow", counting_slow)
    serializer = JSONSerializer()
    payload = {Label("key"): Mapping(value=Label("text"))}
    wire = serializer.serialize(payload)
    assert slow_calls >= 2
    assert serializer.deserialize(wire) == {"key": {"value": "text"}}


def test_json_native_wire_matches_stdlib_output() -> None:
    """The fast path preserves stdlib ordering, spacing, and number encoding."""
    payload = {
        "b": [1, True, None, 2.5, -0.0],
        "a": {"nested": ["x", 42]},
        "c": "unicode-\u00e9",
    }
    assert JSONSerializer().serialize(payload) == json.dumps(
        payload, allow_nan=False
    ).encode("utf-8")


def test_json_cyclic_containers_raise_stdlib_value_error() -> None:
    """Cycles raise ``ValueError`` like ``json.dumps``; shared DAGs stay valid."""
    serializer = JSONSerializer()
    cyclic_list: list[object] = []
    cyclic_list.append(cyclic_list)
    cyclic_dict: dict[str, object] = {}
    cyclic_dict["self"] = cyclic_dict
    inner: list[object] = []
    cyclic_tuple = (inner,)
    inner.append(cyclic_tuple)

    for payload in (cyclic_list, cyclic_dict, cyclic_tuple):
        with pytest.raises(ValueError, match="Circular reference detected"):
            serializer.serialize(payload)

    shared = {"values": [1, 2]}
    dag = {"left": shared, "right": [shared, shared]}
    wire = serializer.serialize(dag)
    assert serializer.deserialize(wire) == dag


def test_json_fast_path_keeps_marker_escaping_and_secret_rejection() -> None:
    serializer = JSONSerializer()
    shaped = {"outer": {"__b64__": "YWJj"}, "typed": {"__b64__": "!!!"}}
    assert serializer.deserialize(serializer.serialize(shaped)) == shaped
    with pytest.raises(TypeError, match="SecretStr"):
        serializer.serialize({"nested": [SecretStr("hunter2")]})


def test_json_serialize_throughput_smoke() -> None:
    """Generous ceiling for repeated mixed-payload encoding pairs."""
    serializer = JSONSerializer()
    payload = _mixed_payload(200)
    started = time.perf_counter()
    for _ in range(20):
        wire = serializer.serialize(payload)
        decoded = serializer.deserialize(wire)
    elapsed = time.perf_counter() - started

    assert decoded == payload
    assert elapsed < 2.0


# --------------------------------------------------------------------------- redaction


_REDACTION_PATTERN_NAMES = (
    "_URI_IN_MESSAGE",
    "_SCHEMELESS_USERINFO_IN_MESSAGE",
    "_AUTH_SCHEME_CREDENTIAL",
    "_AUTH_SCHEME_SENSITIVE_TOKEN",
    "_AWS_ACCESS_KEY_ID",
    "_JWT_TOKEN",
    "_SENSITIVE_HEADER_LINE",
    "_SENSITIVE_HEADER",
    "_SENSITIVE_ASSIGNMENT",
    "_SENSITIVE_ASSIGNMENT_PREFIX",
)


def test_benign_message_skips_all_redaction_scanners(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No regex scan runs when no redaction precondition is present."""
    proxies: dict[str, _CountingPattern] = {}
    for name in _REDACTION_PATTERN_NAMES:
        proxy = _CountingPattern(getattr(exceptions_base, name))
        proxies[name] = proxy
        monkeypatch.setattr(exceptions_base, name, proxy)

    scanner_calls = 0
    original_scanner = exceptions_base._redact_container_assignments

    def counting_scanner(text: str) -> str:
        nonlocal scanner_calls
        scanner_calls += 1
        return original_scanner(text)

    monkeypatch.setattr(
        exceptions_base, "_redact_container_assignments", counting_scanner
    )
    message = ("log line " * 10 + "\n") * 20

    assert _redact_message(message, None) == message
    assert scanner_calls == 0
    assert all(proxy.calls == 0 for proxy in proxies.values())


def test_benign_looks_sensitive_skips_credential_regexes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The benign fast path avoids credential regexes but still permits urlsplit."""
    names = (
        "_AWS_ACCESS_KEY_ID",
        "_JWT_TOKEN",
        "_SENSITIVE_HEADER",
        "_AUTH_SCHEME",
        "_AUTH_SCHEME_CREDENTIAL",
        "_URI_PREFIX",
        "_SCHEMELESS_USERINFO",
    )
    proxies = {name: _CountingPattern(getattr(exceptions_base, name)) for name in names}
    for name, proxy in proxies.items():
        monkeypatch.setattr(exceptions_base, name, proxy)

    fragment_calls = 0
    original_fragment = exceptions_base._contains_sensitive_fragment

    def counting_fragment(value: str) -> bool:
        nonlocal fragment_calls
        fragment_calls += 1
        return original_fragment(value)

    monkeypatch.setattr(
        exceptions_base, "_contains_sensitive_fragment", counting_fragment
    )
    message = ("log line " * 10 + "\n") * 20

    assert _looks_sensitive_text(message) is False
    assert fragment_calls == 0
    assert all(proxy.calls == 0 for proxy in proxies.values())


def test_container_scanner_runs_only_for_container_assignments(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A sensitive assignment without a container opener skips the scanner."""
    scanner_calls = 0
    original_scanner = exceptions_base._redact_container_assignments

    def counting_scanner(text: str) -> str:
        nonlocal scanner_calls
        scanner_calls += 1
        return original_scanner(text)

    monkeypatch.setattr(
        exceptions_base, "_redact_container_assignments", counting_scanner
    )

    assert _redact_message("token: abc") == "token=***REDACTED***"
    assert scanner_calls == 0
    assert _redact_message("password=['x']") == "password=***REDACTED***"
    assert scanner_calls == 1


@pytest.mark.parametrize(
    "raw",
    [
        "author\u0131zation: Bearer abc123",
        "cook\u0131e: session=abc123",
        "password=pa\u017f\u017fword123",
    ],
)
def test_prefilter_unicode_case_fold_edges_still_redact(raw: str) -> None:
    """Unicode letters matched by re.IGNORECASE remain covered by the prefilter."""
    redacted = _redact_message(raw)
    assert redacted != raw
    assert "abc123" not in redacted
    assert "password123" not in redacted
    assert _redact_message(redacted) == redacted
    assert _looks_sensitive_text(raw) is True


def test_large_benign_message_redaction_throughput_smoke() -> None:
    """Generous ceiling for prefiltered large-message redaction."""
    message = (("log line " * 10 + "\n") * 2000)[:200_000]
    started = time.perf_counter()
    for _ in range(5):
        rendered = _redact_message(message, None)
    elapsed = time.perf_counter() - started

    assert rendered == message
    assert elapsed < 2.0


# --------------------------------------------------------------------------- snapshot


def test_snapshot_commit_and_read_hash_logical_key_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Chunked commit/read hash the logical key once, not once per chunk."""
    storage = _DictStorage()
    chunk_bytes = 256
    chunk_count = 16
    payload = bytes(range(256)) * chunk_count
    repository = SnapshotRepository(
        storage,
        max_bytes=len(payload) * 2,
        chunk_bytes=chunk_bytes,
    )
    calls = _counting_hashlib(monkeypatch)

    repository.commit(_SNAPSHOT_KEY, payload)
    commit_hashes = len(calls)
    calls.clear()
    read = repository.read(_SNAPSHOT_KEY)
    read_hashes = len(calls)

    assert read.found is True
    assert read.state == payload
    # Commit: logical-key digest + payload checksum.
    # Read: logical-key digest + state checksum.
    assert commit_hashes == 2
    assert read_hashes == 2
    assert storage.store_calls == chunk_count + 1


def test_snapshot_legacy_read_caches_json_prefix_across_chunks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Legacy v5 reads JSON-encode key/generation once instead of per chunk."""
    generation = "a" * 32
    chunk_bytes = 256
    chunk_count = 8
    payload = bytes(range(256)) * chunk_count
    storage = _DictStorage()
    for index in range(chunk_count):
        storage.values[
            SnapshotRepository._legacy_chunk_key(_SNAPSHOT_KEY, generation, index)
        ] = payload[index * chunk_bytes : (index + 1) * chunk_bytes]
    manifest = {
        "schema": "scrapy-extension.queue-strategy-snapshot",
        "version": 5,
        "generation": generation,
        "length": len(payload),
        "chunk_bytes": chunk_bytes,
        "chunks": chunk_count,
        "sha256": hashlib.sha256(payload).hexdigest(),
    }
    storage.values[_SNAPSHOT_KEY] = json.dumps(manifest).encode("utf-8")
    repository = SnapshotRepository(
        storage,
        max_bytes=len(payload) * 2,
        chunk_bytes=chunk_bytes,
    )

    real_dumps = snapshot_module.json.dumps
    dumps_calls = 0

    def counting_dumps(*args: Any, **kwargs: Any) -> Any:
        nonlocal dumps_calls
        dumps_calls += 1
        return real_dumps(*args, **kwargs)

    monkeypatch.setattr(snapshot_module.json, "dumps", counting_dumps)
    calls = _counting_hashlib(monkeypatch)

    read = repository.read(_SNAPSHOT_KEY)

    assert read.found is True
    assert read.manifest is True
    assert read.state == payload
    assert dumps_calls == 2
    assert len(calls) == chunk_count + 1


def test_snapshot_gc_reuses_logical_digest_across_candidates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """GC hashing does not grow with the number of stale chunk candidates."""
    hash_counts: dict[int, int] = {}
    for stale_count in (2, 8):
        storage = _DictStorage()
        repository = SnapshotRepository(storage, max_bytes=512, chunk_bytes=256)
        repository.commit(_SNAPSHOT_KEY, b"state")
        for index in range(stale_count):
            stale_generation = f"{index:032x}"
            storage.values[
                SnapshotRepository._chunk_key(_SNAPSHOT_KEY, stale_generation, 0)
            ] = b"stale"
        with monkeypatch.context() as scoped:
            calls = _counting_hashlib(scoped)
            deleted = repository.gc(_SNAPSHOT_KEY, quiescent=True)

        assert deleted == stale_count
        hash_counts[stale_count] = len(calls)

    assert hash_counts[2] == hash_counts[8] == 3
