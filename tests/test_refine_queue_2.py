"""Round-2 regression tests for queue and snapshot refinement fixes.

Covers:
- ``_decode_body`` converts malformed wire types (and unhashable codec fields)
  into ``SerializationError`` instead of leaking raw ``TypeError``.
- Oversized manifest-shaped values are fenced as invalid manifests instead of
  falling through as legacy raw strategy state.
- Snapshot key helpers clear sensitive locals when interrupted, including the
  ``gc`` validation path.
- Snapshot cleanup only treats a delete as complete after confirming an
  explicit ``False`` return did not leave the key present.
"""

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

import scrapy_extension.queue.snapshot as snapshot_module
from scrapy_extension.exceptions import QueueError, SerializationError
from scrapy_extension.queue.queue import BackendQueue
from scrapy_extension.queue.snapshot import (
    SnapshotRepository,
    SnapshotRepositoryError,
)
from tests._package_frames import is_package_frame

_LEGACY_SNAPSHOT_KEY = "queue:snapshot:q"
_SNAPSHOT_KEY = "queue:snapshot:v3:0::1:q"
_TOMBSTONE_KEY = "queue:snapshot-tombstone:v3:0::1:q"
_MARKER = "snapshot_private_backend_marker"
_SCHEMA = "scrapy-extension.queue-strategy-snapshot"


def _assert_package_frames_clear(error: BaseException, marker: str) -> None:
    inspected = 0
    trace = error.__traceback__
    while trace is not None:
        frame = trace.tb_frame
        if is_package_frame(frame.f_code.co_filename):
            inspected += 1
            assert marker not in repr(frame.f_locals)
        trace = trace.tb_next
    assert inspected >= 1


def _consumer_queue() -> tuple[BackendQueue, MagicMock]:
    manager = MagicMock(name="queue-manager")
    manager.get_storage_backend.side_effect = NotImplementedError("queue only")
    backend = MagicMock(name="queue-backend")
    manager.get_queue_backend.return_value = backend
    queue = BackendQueue(
        manager,
        "shared",
        spider=SimpleNamespace(name="consumer"),
        project_name="project",
        monitor=MagicMock(),
    )
    return queue, backend


@pytest.mark.parametrize(
    "stamp",
    [
        {},
        {
            "_scrapy_extension_project": "project",
            "_scrapy_extension_spider": "consumer",
        },
    ],
    ids=["legacy", "current-owner"],
)
def test_pop_accepts_legacy_and_matching_identities(stamp: dict[str, str]) -> None:
    queue, backend = _consumer_queue()
    url = "https://example.com/ready"
    backend.pop.return_value = queue._serializer.serialize({"url": url, **stamp})

    request = queue.pop()

    assert request is not None
    assert request.url == url
    backend.push.assert_not_called()


@pytest.fixture(
    params=[
        {"_scrapy_extension_project": "project", "_scrapy_extension_spider": 1},
        {"_scrapy_extension_project": None},
        {"_scrapy_extension_spider": None},
        {"_scrapy_extension_project": None, "_scrapy_extension_spider": None},
        {"_scrapy_extension_project": "", "_scrapy_extension_spider": "consumer"},
        {"_scrapy_extension_project": "project", "_scrapy_extension_spider": ""},
    ],
    ids=[
        "non-string",
        "null-project",
        "null-spider",
        "both-null",
        "empty-project",
        "empty-spider",
    ],
)
def malformed_identity(request: pytest.FixtureRequest) -> bytes:
    return json.dumps(
        {"url": "https://example.com/malformed", **request.param}
    ).encode()


def test_malformed_envelope_identity_is_poison_not_republished(
    malformed_identity: bytes,
) -> None:
    queue, backend = _consumer_queue()
    backend.pop.return_value = malformed_identity

    with pytest.raises(SerializationError):
        queue.pop()

    backend.push.assert_not_called()
    backend.ack.assert_not_called()


def test_malformed_envelope_identity_with_broker_token_is_acked_as_poison(
    monkeypatch: pytest.MonkeyPatch,
    malformed_identity: bytes,
) -> None:
    queue, backend = _consumer_queue()
    monkeypatch.setattr(
        queue, "_pop_with_ack", lambda _timeout: (malformed_identity, "token-1")
    )

    with pytest.raises(SerializationError):
        queue.pop()

    backend.ack.assert_called_once_with("shared", token="token-1")
    backend.nack.assert_not_called()
    backend.push.assert_not_called()


# ---------------------------------------------------------------------------
# _decode_body malformed wire types
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("codec", "body"),
    [
        (None, 123),
        (None, True),
        (None, 1.5),
        (None, []),
        (None, {}),
        ("base64-v1", 7),
        ("base64-v1", []),
    ],
    ids=[
        "legacy-int",
        "legacy-bool",
        "legacy-float",
        "legacy-list",
        "legacy-dict",
        "base64-int",
        "base64-list",
    ],
)
def test_decode_body_malformed_wire_types_raise_serialization_error(
    codec: str | None, body: object
) -> None:
    request_dict: dict[str, object] = {"body": body}
    if codec is not None:
        request_dict["_scrapy_extension_body_codec"] = codec

    with pytest.raises(SerializationError):
        BackendQueue._decode_body(request_dict)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "codec", [[], {}, ["base64-v1"]], ids=["list", "dict", "list-value"]
)
def test_decode_body_unhashable_codec_raises_serialization_error(
    codec: object,
) -> None:
    request_dict: dict[str, object] = {
        "_scrapy_extension_body_codec": codec,
        "body": "YWJj",
    }

    with pytest.raises(
        SerializationError, match="Unsupported queued request body codec"
    ):
        BackendQueue._decode_body(request_dict)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# Oversized manifest-shaped values
# ---------------------------------------------------------------------------


def _oversized_manifest(padding_where: str) -> bytes:
    manifest = (
        b'{"schema":"'
        + _SCHEMA.encode()
        + b'","version":7,"generation":"'
        + b"a" * 32
        + b'","length":0,"chunk_bytes":4,"chunks":0,"sha256":"'
        + b"0" * 64
        + b'","state":"none"'
    )
    padding = b"x" * (64 * 1024 + 128)
    if padding_where == "trailing":
        return manifest + b"}" + b" " * len(padding)
    if padding_where == "leading":
        return b" " * len(padding) + manifest + b"}"
    return (
        b'{"padding":"'
        + padding
        + b'","schema":"'
        + _SCHEMA.encode()
        + b'","version":7}'
    )


@pytest.mark.parametrize(
    "padding_where",
    ["trailing", "leading", "before-schema"],
    ids=["trailing-whitespace", "leading-whitespace", "schema-after-padding"],
)
def test_oversized_manifest_shaped_value_is_fenced(padding_where: str) -> None:
    value = _oversized_manifest(padding_where)
    assert len(value) > 64 * 1024
    storage = MagicMock(name="snapshot-storage")
    storage.retrieve.return_value = value
    repository = SnapshotRepository(storage)

    with pytest.raises(SnapshotRepositoryError, match="schema"):
        repository.read(_SNAPSHOT_KEY)

    storage.delete.assert_not_called()


def test_oversized_legacy_raw_value_remains_restorable() -> None:
    legacy = json.dumps(
        {
            "version": 2,
            "strategy": "delay",
            "items": [{"item_b64": "A" * (70 * 1024)}],
        }
    ).encode()
    assert len(legacy) > 64 * 1024
    storage = MagicMock(name="snapshot-storage")
    storage.retrieve.return_value = legacy
    repository = SnapshotRepository(storage)

    result = repository.read(_SNAPSHOT_KEY)

    assert result.found is True
    assert result.manifest is False
    assert result.state == legacy


# ---------------------------------------------------------------------------
# Sensitive key clearing on interruption
# ---------------------------------------------------------------------------


def test_logical_key_digest_clears_key_on_interruption(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secret = f"queue:snapshot:{_MARKER}"
    interruption = KeyboardInterrupt("digest interrupted")

    def interrupt(_value: bytes) -> str:
        raise interruption

    monkeypatch.setattr(snapshot_module.hashlib, "sha256", interrupt)

    with pytest.raises(KeyboardInterrupt) as exc_info:
        SnapshotRepository._logical_key_digest(secret)

    assert exc_info.value is interruption
    _assert_package_frames_clear(interruption, _MARKER)


def test_parse_current_chunk_key_clears_key_and_prefix_on_interruption(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    prefix = f"queue:snapshot:{_MARKER}:"
    key = f"{prefix}{'a' * 32}:0"
    interruption = KeyboardInterrupt("generation validation interrupted")
    pattern = MagicMock(name="generation-pattern")
    pattern.fullmatch.side_effect = interruption
    monkeypatch.setattr(snapshot_module, "_GENERATION_RE", pattern)

    with pytest.raises(KeyboardInterrupt) as exc_info:
        SnapshotRepository._parse_current_chunk_key(key, prefix)

    assert exc_info.value is interruption
    _assert_package_frames_clear(interruption, _MARKER)


def test_gc_validation_clears_sensitive_key_on_interruption(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repository = SnapshotRepository(MagicMock(), max_bytes=32, chunk_bytes=4)
    secret = f"queue:snapshot:{_MARKER}"
    interruption = KeyboardInterrupt("validation interrupted")

    def interrupt(_key: object, _field: object) -> None:
        raise interruption

    monkeypatch.setattr(snapshot_module, "_validate_key_name", interrupt)

    with pytest.raises(KeyboardInterrupt) as exc_info:
        repository.gc(secret, quiescent=True)

    assert exc_info.value is interruption
    _assert_package_frames_clear(interruption, _MARKER)


# ---------------------------------------------------------------------------
# Snapshot delete confirmation
# ---------------------------------------------------------------------------


def _queue_manager(storage: MagicMock) -> MagicMock:
    manager = MagicMock(name="queue-manager")
    manager.get_storage_backend.return_value = storage
    manager.get_queue_backend.return_value = MagicMock(name="queue-backend")
    return manager


def _unread_legacy_storage(
    *,
    remove_tombstone_on_delete: bool,
) -> tuple[MagicMock, dict[str, bytes]]:
    state = {_TOMBSTONE_KEY: b"1"}
    tombstone_read_failed = False

    def retrieve(key: str) -> bytes | None:
        nonlocal tombstone_read_failed
        if key == _TOMBSTONE_KEY and not tombstone_read_failed:
            tombstone_read_failed = True
            raise RuntimeError("tombstone transient read failure")
        if key == _LEGACY_SNAPSHOT_KEY:
            raise RuntimeError("legacy transient read failure")
        return state.get(key)

    def delete(key: str) -> bool:
        if key == _TOMBSTONE_KEY:
            if remove_tombstone_on_delete:
                state.pop(key, None)
            return False
        return state.pop(key, None) is not None

    storage = MagicMock(name="stateful-storage")
    storage.retrieve.side_effect = retrieve
    storage.delete.side_effect = delete
    return storage, state


def test_unread_legacy_stale_tombstone_delete_keeps_close_retryable() -> None:
    storage, state = _unread_legacy_storage(remove_tombstone_on_delete=False)
    strategy = MagicMock(name="strategy")
    strategy.snapshot.return_value = None
    queue = BackendQueue(
        _queue_manager(storage),
        "q",
        queue_strategy=strategy,
        monitor=MagicMock(),
    )
    assert queue._defer_legacy_retirement is True

    with pytest.raises(QueueError, match="cannot be preserved"):
        queue.close()

    assert queue._defer_legacy_retirement is True
    assert queue._checkpoint_complete is False
    assert queue._strategy_cleanup_state == "not-started"
    assert state[_TOMBSTONE_KEY] == b"1"
    strategy.close.assert_not_called()


def test_unread_legacy_stale_tombstone_delete_after_removal_succeeds() -> None:
    storage, state = _unread_legacy_storage(remove_tombstone_on_delete=True)
    strategy = MagicMock(name="strategy")
    strategy.snapshot.return_value = None
    queue = BackendQueue(
        _queue_manager(storage),
        "q",
        queue_strategy=strategy,
        monitor=MagicMock(),
    )

    queue.close()

    assert queue._defer_legacy_retirement is False
    assert _TOMBSTONE_KEY not in state
    assert _SNAPSHOT_KEY not in state
    assert queue._close_complete is True
    strategy.close.assert_called_once_with()


def test_legacy_retirement_stale_false_delete_keeps_tombstone_fence() -> None:
    legacy_state = b"legacy-state"
    state = {_LEGACY_SNAPSHOT_KEY: legacy_state}

    def retrieve(key: str) -> bytes | None:
        return state.get(key)

    def delete(key: str) -> bool:
        if key == _LEGACY_SNAPSHOT_KEY:
            return False
        return state.pop(key, None) is not None

    storage = MagicMock(name="stateful-storage")
    storage.retrieve.side_effect = retrieve
    storage.store.side_effect = lambda key, value: state.__setitem__(key, value)
    storage.delete.side_effect = delete
    strategy = MagicMock(name="strategy")
    strategy.snapshot.return_value = None
    queue = BackendQueue(
        _queue_manager(storage),
        "q",
        queue_strategy=strategy,
        monitor=MagicMock(),
    )
    assert queue._legacy_snapshot_retirement_pending is True

    queue.close()

    assert queue._close_complete is True
    assert _SNAPSHOT_KEY in state
    assert _LEGACY_SNAPSHOT_KEY in state
    assert state[_TOMBSTONE_KEY] == b"1"
    strategy.close.assert_called_once_with()
