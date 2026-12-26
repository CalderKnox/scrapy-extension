"""Round-9 coverage tests for codec/snapshot/queue defensive branches.

Each test targets deterministic fallback, hostile-metadata, and
mutation-during-encoding paths that remain meaningful outside version-specific
interpreter internals.
"""

from __future__ import annotations

import json
import pathlib
import re
from datetime import date, datetime
from typing import Any
from unittest.mock import MagicMock

import pytest
from pydantic import SecretStr
from scrapy.http import Request

import scrapy_extension.backends._json_codec as json_codec
import scrapy_extension.queue.queue as queue_module
import scrapy_extension.queue.snapshot as snapshot_module
from scrapy_extension.backends.base import JSONSerializer
from scrapy_extension.exceptions import QueueError
from scrapy_extension.monitor import NullMonitor
from scrapy_extension.queue.queue import BACKEND_ACK_TOKEN_META_KEY, BackendQueue
from scrapy_extension.queue.snapshot import SnapshotRepository
from scrapy_extension.queue.strategies.base import (
    QueueStrategy,
    _PreparedQueuePush,
)

_SNAPSHOT_KEY = "queue:snapshot:v3:0::1:q"


# ---------------------------------------------------------------------------
# JSON codec: class metadata helpers and hostile dispatch guards
# ---------------------------------------------------------------------------


class _DescriptorProbe:
    """Module-level descriptor double returning a fixed value or raising."""

    def __init__(self, *, result: object = None, error: BaseException | None = None):
        self._result = result
        self._error = error

    def __get__(self, obj: object, owner: type | None = None) -> object:
        del obj, owner
        if self._error is not None:
            raise self._error
        return self._result


def test_class_mro_rejects_hostile_or_non_type_mro_results(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Descriptor failure, non-tuple MRO, and non-class bases all fail closed."""
    boom = RuntimeError("mro descriptor failed")
    monkeypatch.setattr(
        json_codec, "_TYPE_MRO_DESCRIPTOR", _DescriptorProbe(error=boom)
    )
    assert json_codec._class_mro(int) is None

    monkeypatch.setattr(
        json_codec, "_TYPE_MRO_DESCRIPTOR", _DescriptorProbe(result="not-a-tuple")
    )
    assert json_codec._class_mro(int) is None

    monkeypatch.setattr(
        json_codec,
        "_TYPE_MRO_DESCRIPTOR",
        _DescriptorProbe(result=(int, "not-a-class")),
    )
    assert json_codec._class_mro(int) is None


def test_class_dict_rejects_descriptor_failure_and_non_mappingproxy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Class mapping access never trusts a failing or non-mappingproxy result."""
    boom = RuntimeError("dict descriptor failed")
    monkeypatch.setattr(
        json_codec, "_TYPE_DICT_DESCRIPTOR", _DescriptorProbe(error=boom)
    )
    assert json_codec._class_dict(int) is None

    monkeypatch.setattr(
        json_codec, "_TYPE_DICT_DESCRIPTOR", _DescriptorProbe(result={})
    )
    assert json_codec._class_dict(int) is None


def test_secret_wrapper_name_rejects_non_type_input() -> None:
    """A non-class value cannot satisfy the SecretStr subclass check."""
    assert json_codec._secret_wrapper_name(42) is None  # type: ignore[arg-type]


def test_safe_instance_dict_fallback_paths(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every unreadable instance-dictionary shape returns None."""
    assert json_codec._safe_instance_dict(1, int) is None
    assert json_codec._safe_instance_dict(int, type) is None
    assert json_codec._safe_instance_dict(1, 42) is None  # type: ignore[arg-type]

    class _WithDict:
        pass

    assert json_codec._safe_instance_dict(object(), _WithDict) is None

    monkeypatch.setattr(json_codec, "_class_dict", lambda _base: None)
    assert json_codec._safe_instance_dict(object(), int) is None


def test_enum_value_missing_instance_dict_is_unsupported() -> None:
    """An object without a readable instance dict has no enum value."""
    assert json_codec._enum_instance_value(1, int) is json_codec._MISSING


def test_path_lookup_override_detection_branches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Path lookup hardening handles base, hostile, and custom descriptor cases."""
    assert json_codec._path_subclass_overrides_lookup(pathlib.PurePath) is False
    assert json_codec._path_subclass_overrides_lookup(42) is True  # type: ignore[arg-type]

    class _PlainPure(pathlib.PurePath):
        pass

    assert json_codec._path_subclass_overrides_lookup(_PlainPure) is False

    class _CustomStrPure(pathlib.PurePath):
        _str = "override"

    assert json_codec._path_subclass_overrides_lookup(_CustomStrPure) is True

    class _PlainObject:
        pass

    monkeypatch.setattr(json_codec, "_class_dict", lambda _base: {})
    assert json_codec._path_subclass_overrides_lookup(_PlainObject) is False

    monkeypatch.setattr(json_codec, "_class_dict", lambda _base: None)
    assert json_codec._path_subclass_overrides_lookup(_PlainPure) is True


def test_uninitialized_path_subclass_falls_back_and_serialization_fails_closed() -> (
    None
):
    """The slow Path fallback refuses a Path whose cached string is absent."""

    class _UninitializedPath(pathlib.Path):
        pass

    hostile = object.__new__(_UninitializedPath)
    assert json_codec._path_text(hostile) is None
    with pytest.raises(TypeError, match="not JSON serializable"):
        JSONSerializer().serialize(hostile)


def test_non_finite_exact_float_in_encoder_raises_value_error() -> None:
    """A mixed payload reaching the encoder still rejects non-finite floats."""
    payload = {"blob": b"bytes", "number": float("inf")}
    with pytest.raises(ValueError, match="^JSON numbers must be finite$"):
        JSONSerializer().serialize(payload)


def test_non_finite_float_subclass_in_encoder_raises_value_error() -> None:
    """The slow float-subclass branch enforces the same finite-number guard."""

    class _FloatSub(float):
        pass

    with pytest.raises(ValueError, match="^JSON numbers must be finite$"):
        JSONSerializer().serialize(_FloatSub("nan"))


def test_date_isoformat_failure_raises_unsupported_type_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A date whose text extraction fails is rejected rather than coerced."""

    def _no_date_text(_value: object) -> str | None:
        return None

    monkeypatch.setattr(json_codec, "_date_text", _no_date_text)
    with pytest.raises(TypeError, match="Object of type date is not JSON serializable"):
        JSONSerializer().serialize(date(2026, 1, 2))


def test_encoder_dict_shrink_during_value_encoding_does_not_corrupt_prefix_copy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A value encoder that mutates its parent mapping fails deterministically."""
    payload: dict[str, object] = {"when": datetime(2026, 1, 2, 3, 4, 5)}
    original_datetime_text = json_codec._datetime_text

    def _mutating_datetime_text(value: object) -> str | None:
        payload.clear()
        return original_datetime_text(value)

    monkeypatch.setattr(json_codec, "_datetime_text", _mutating_datetime_text)
    with pytest.raises(RuntimeError, match="dictionary changed size during iteration"):
        json_codec._encode_json_value(payload)


def test_deserialize_tolerates_unmatched_closing_bracket_during_depth_scan() -> None:
    """The linear nesting scan ignores closing delimiters at zero depth."""
    with pytest.raises(json.JSONDecodeError, match="Extra data"):
        JSONSerializer().deserialize(b"1]")


def test_secret_value_returns_none_when_instance_dict_is_unreadable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Secret extraction fails closed when instance storage cannot be read."""
    secret = SecretStr("secret-value")
    monkeypatch.setattr(json_codec, "_safe_instance_dict", lambda _value, _type: None)
    assert json_codec.secret_value(secret) is None


# ---------------------------------------------------------------------------
# Snapshot repository: marker scanning, buffer validation, assembly, fence
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "raw",
    [
        b'{"a":1,"',
        b'{"a":1, ',
        b'{"a":1,2',
        b'{"schema" x',
        b'{"a":1 ',
        b'{"a":{',
        b'{"a":{"k',
        b'{"a":{"k":1',
    ],
)
def test_malformed_and_truncated_marker_shapes_are_not_fenced(raw: bytes) -> None:
    """Incomplete or malformed top-level shapes are classified as non-markers."""
    assert SnapshotRepository._has_current_manifest_marker(raw) is False


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (b"{", 1),
        (b'{"a', 3),
        (b'{"a":1', 6),
    ],
)
def test_skip_json_container_unterminated_returns_full_length(
    value: bytes, expected: int
) -> None:
    """Truncated nested containers report end-of-input without slicing."""
    assert snapshot_module._skip_json_container(value, 0) == expected


def test_skip_json_container_advances_on_unrecognized_structural_byte(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A non-delimiter structural match is skipped rather than stalling."""
    monkeypatch.setattr(snapshot_module, "_JSON_STRUCTURAL_BYTES", re.compile(rb"."))
    assert snapshot_module._skip_json_container(b"{x}", 0) == 3


class _BaseFakeView:
    nbytes = 4
    c_contiguous = True
    readonly = True

    def __init__(self, value: object) -> None:
        del value
        self.obj = b"abcd"

    def tobytes(self) -> bytes:
        return b"abcd"

    def release(self) -> None:
        return None


class _NbytesRaisesView(_BaseFakeView):
    @property
    def nbytes(self) -> int:
        raise RuntimeError("nbytes failed")


class _ContiguousRaisesView(_BaseFakeView):
    @property
    def c_contiguous(self) -> bool:
        raise RuntimeError("c_contiguous failed")


class _ContiguousNonBoolView(_BaseFakeView):
    c_contiguous = 1


class _ReadonlyRaisesView(_BaseFakeView):
    @property
    def readonly(self) -> bool:
        raise RuntimeError("readonly failed")


class _ReadonlyNonBoolView(_BaseFakeView):
    readonly = 1


class _ObjRaisesView(_BaseFakeView):
    def __init__(self, value: object) -> None:
        del value

    @property
    def obj(self) -> object:
        raise RuntimeError("obj failed")


class _RaisingLenBytes(bytes):
    def __len__(self) -> int:
        raise RuntimeError("length failed")


class _LyingLenView(_BaseFakeView):
    def tobytes(self) -> bytes:
        return _RaisingLenBytes(b"abcd")


class _ReleaseRaisesView(_BaseFakeView):
    def release(self) -> None:
        raise RuntimeError("release failed")


@pytest.mark.parametrize(
    "view_type",
    [
        _NbytesRaisesView,
        _ContiguousRaisesView,
        _ContiguousNonBoolView,
        _ReadonlyRaisesView,
        _ReadonlyNonBoolView,
        _ObjRaisesView,
        _LyingLenView,
    ],
)
def test_copy_buffer_maps_hostile_view_failures_to_conversion_failed(
    view_type: type[_BaseFakeView], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Hostile view metadata and lying result lengths fail closed."""
    monkeypatch.setattr(snapshot_module, "memoryview", view_type, raising=False)
    copied, error = SnapshotRepository._copy_buffer(memoryview(b"abcd"), 8)
    assert copied is None
    assert error == snapshot_module._BUFFER_CONVERSION_FAILED


def test_copy_buffer_ignores_release_runtime_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An ordinary release failure is swallowed without masking the result."""
    monkeypatch.setattr(
        snapshot_module, "memoryview", _ReleaseRaisesView, raising=False
    )
    copied, error = SnapshotRepository._copy_buffer(memoryview(b"abcd"), 8)
    assert copied == b"abcd"
    assert error is None


class _MemoryStorage:
    def __init__(self) -> None:
        self.values: dict[str, object] = {}

    def retrieve(self, key: str) -> object:
        return self.values.get(key)


def test_logical_key_validation_maps_backend_type_lookup_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unexpected backend-type conversion failure is a static key error."""
    storage = _MemoryStorage()
    storage.backend_type = "redis"  # type: ignore[attr-defined]

    def _boom(_value: object) -> object:
        raise RuntimeError("backend type lookup failed")

    monkeypatch.setattr(snapshot_module, "BackendType", _boom)
    repository = SnapshotRepository(storage, max_bytes=64, chunk_bytes=4)
    with pytest.raises(
        snapshot_module.SnapshotRepositoryError, match="logical key is invalid"
    ) as exc_info:
        repository.read("queue-snapshot-key")
    assert exc_info.value.__cause__ is None
    assert exc_info.value.__context__ is None


def test_read_rejects_inconsistent_manifest_assembly_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A manifest that assembles to no state fails at the assembly boundary."""

    class _ZeroIndexOneChunk:
        def __eq__(self, other: object) -> bool:
            return other == 1

        def __gt__(self, other: object) -> bool:
            del other
            return False

        def __index__(self) -> int:
            return 0

    storage = _MemoryStorage()
    storage.values[_SNAPSHOT_KEY] = b"manifest-placeholder"
    repository = SnapshotRepository(storage, max_bytes=64, chunk_bytes=4)
    manifest = snapshot_module._Manifest(
        version=7,
        generation="a" * 32,
        length=1,
        chunk_bytes=1,
        chunks=_ZeroIndexOneChunk(),  # type: ignore[arg-type]
        checksum="0" * 64,
        state_present=True,
    )
    monkeypatch.setattr(repository, "_decode_manifest", lambda _value: (manifest, None))
    with pytest.raises(
        snapshot_module.SnapshotRepositoryError, match="assembly failed"
    ):
        repository.read(_SNAPSHOT_KEY)


def test_clear_maintenance_fence_retries_and_uses_final_cleanup_pass(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two interrupted notifications still clear the fence on the final pass."""
    repository = SnapshotRepository(_MemoryStorage(), max_bytes=64, chunk_bytes=4)
    notify_calls = 0
    original_notify = repository._lease_condition.notify_all

    def _flaky_notify() -> None:
        nonlocal notify_calls
        notify_calls += 1
        if notify_calls <= 2:
            raise RuntimeError("notify interrupted")
        original_notify()

    monkeypatch.setattr(repository._lease_condition, "notify_all", _flaky_notify)
    repository._maintenance_active = True
    repository._maintenance_owner = 123
    with pytest.raises(RuntimeError, match="notify interrupted"):
        repository._clear_maintenance_fence()
    assert notify_calls == 3
    assert repository._maintenance_active is False
    assert repository._maintenance_owner is None


# ---------------------------------------------------------------------------
# Queue core: defensive cleanup, repush, envelope routing, priority checks
# ---------------------------------------------------------------------------


def _make_queue(
    *,
    strategy: Any | None = None,
    spider: Any | None = None,
    project_name: str | None = "project",
    monitor: Any | None = None,
) -> BackendQueue:
    manager = MagicMock(name="queue-manager")
    manager.get_storage_backend.side_effect = NotImplementedError("queue only")
    manager.get_queue_backend.return_value = MagicMock(name="queue-backend")
    return BackendQueue(
        manager,
        "q",
        spider=spider,
        project_name=project_name,
        queue_strategy=strategy if strategy is not None else MagicMock(name="strategy"),
        monitor=monitor if monitor is not None else NullMonitor(),
    )


def test_safe_class_name_fails_closed_for_non_type_input() -> None:
    """A non-type input cannot dispatch a hostile class-name lookup."""
    assert queue_module._safe_class_name(42) == "object"
    assert queue_module._safe_class_name(int) == "int"


class _FailBeforeAppendList(list[bool]):
    def append(self, value: bool) -> None:
        del value
        raise RuntimeError("context append failed")


def test_push_context_append_failure_before_publication_resets_context() -> None:
    """A failed context publication is cleaned up without leaving stale state."""
    queue = _make_queue()
    contexts = _FailBeforeAppendList()
    queue._operation_context.push_commits = contexts
    queue._operation_context.post_commit_push = True  # type: ignore[attr-defined]

    with pytest.raises(RuntimeError, match="context append failed"):
        queue.push(Request("https://example.com/context-append-failure"))

    assert contexts == []
    assert queue._operation_context.post_commit_push is False
    assert queue._active_operations == 0
    assert queue._active_operation_threads == {}


def test_finish_pop_result_repushes_after_monitor_interruption(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Monitor interruption repushes the payload and survives logging failure."""
    monitor = MagicMock(name="monitor")
    monitor.on_pop.side_effect = KeyboardInterrupt("monitor interrupted")
    queue = _make_queue(monitor=monitor)
    strategy = queue._strategy
    strategy.push.side_effect = RuntimeError("repush failed")
    fake_logger = MagicMock(name="logger")
    fake_logger.error.side_effect = RuntimeError("log failed")
    monkeypatch.setattr(queue_module, "logger", fake_logger)

    class _BrokenPriority:
        @property
        def priority(self) -> float:
            raise TypeError("priority unavailable")

    with pytest.raises(KeyboardInterrupt, match="monitor interrupted"):
        queue._finish_pop_result(
            _BrokenPriority(),  # type: ignore[arg-type]
            None,
            raw_payload=b"payload",
            ack_token=None,
        )

    assert strategy.push.call_count == 3
    fake_logger.error.assert_called_once()


class _UnavailableNameSpider:
    @property
    def name(self) -> str:
        raise RuntimeError("spider name unavailable")


class _NamedSpider:
    name = "local-spider"


def test_pop_identity_unavailable_repush_error_raises_queue_error() -> None:
    """A failed repush after identity lookup failure surfaces as QueueError."""
    queue = _make_queue(spider=_UnavailableNameSpider())
    queue._strategy.push.side_effect = RuntimeError("repush failed")
    payload = JSONSerializer().serialize({"url": "https://example.com/identity"})
    queue._pop_with_ack = lambda _timeout: (payload, None)  # type: ignore[method-assign]

    with pytest.raises(QueueError, match="after identity lookup failed") as exc_info:
        queue.pop()

    assert exc_info.value.__cause__ is None
    assert queue._strategy.push.call_count == 3


def test_pop_identity_unavailable_repush_control_flow_propagates() -> None:
    """A BaseException repush failure propagates unchanged instead of wrapping."""
    queue = _make_queue(spider=_UnavailableNameSpider())
    queue._strategy.push.side_effect = KeyboardInterrupt("repush interrupted")
    payload = JSONSerializer().serialize({"url": "https://example.com/identity"})
    queue._pop_with_ack = lambda _timeout: (payload, None)  # type: ignore[method-assign]

    with pytest.raises(KeyboardInterrupt, match="repush interrupted"):
        queue.pop()

    assert queue._strategy.push.call_count == 3


def _foreign_envelope_payload() -> bytes:
    return JSONSerializer().serialize(
        {
            "url": "https://example.com/foreign",
            "_scrapy_extension_project": "other-project",
            "_scrapy_extension_spider": "other-spider",
        }
    )


def test_pop_foreign_envelope_nack_failure_raises_queue_error() -> None:
    """A foreign delivery whose nack fails is reported as a QueueError."""
    queue = _make_queue(spider=_NamedSpider())
    backend = queue.connection_manager.get_queue_backend()
    backend.nack.side_effect = RuntimeError("nack failed")
    payload = _foreign_envelope_payload()
    queue._pop_with_ack = lambda _timeout: (payload, "foreign-token")  # type: ignore[method-assign]

    with pytest.raises(
        QueueError, match="Unable to return a foreign request envelope"
    ) as exc_info:
        queue.pop()

    assert exc_info.value.__cause__ is None
    backend.nack.assert_called_once_with("q", token="foreign-token")


def test_pop_foreign_envelope_repush_control_flow_propagates() -> None:
    """A BaseException repush failure for a foreign delivery propagates."""
    queue = _make_queue(spider=_NamedSpider())
    backend = queue.connection_manager.get_queue_backend()
    queue._strategy.push.side_effect = KeyboardInterrupt("foreign repush interrupted")
    payload = _foreign_envelope_payload()
    queue._pop_with_ack = lambda _timeout: (payload, None)  # type: ignore[method-assign]

    with pytest.raises(KeyboardInterrupt, match="foreign repush interrupted"):
        queue.pop()

    assert queue._strategy.push.call_count == 3
    backend.nack.assert_not_called()


class _RecordingDurableStrategy(QueueStrategy):
    def __init__(self, connection_manager: Any) -> None:
        super().__init__(connection_manager)
        self.items: list[bytes] = []

    def push(
        self,
        queue_name: str,
        item: bytes,
        *,
        priority: float = 0.0,
        delay: float = 0.0,
        source: str = "default",
    ) -> None:
        del queue_name, priority, delay, source
        self.items.append(item)

    def pop(self, queue_name: str, timeout: float = 0.0) -> bytes | None:
        del queue_name, timeout
        return self.items.pop(0) if self.items else None

    def queue_len(self, queue_name: str) -> int:
        del queue_name
        return len(self.items)

    def clear(self, queue_name: str) -> None:
        del queue_name
        self.items.clear()

    def _prepare_push(
        self,
        queue_name: str,
        *,
        priority: float = 0.0,
        delay: float = 0.0,
        source: str = "default",
    ) -> _PreparedQueuePush:
        def _commit(item: bytes, require_durable: bool) -> bool:
            del require_durable
            self.push(
                queue_name,
                item,
                priority=priority,
                delay=delay,
                source=source,
            )
            return True

        return _PreparedQueuePush(backend_route=True, _commit=_commit)


def test_replacement_ack_skips_token_pop_when_meta_token_was_replaced(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Ack success keeps a newer meta token instead of removing it."""
    manager = MagicMock(name="queue-manager")
    manager.get_storage_backend.side_effect = NotImplementedError("queue only")
    backend = MagicMock(name="queue-backend")
    manager.get_queue_backend.return_value = backend
    strategy = _RecordingDurableStrategy(manager)
    monkeypatch.setattr(queue_module, "reactor_is_running", lambda: False)
    queue = BackendQueue(
        manager,
        "q",
        queue_strategy=strategy,
        monitor=NullMonitor(),
    )
    request = Request(
        "https://example.com/replacement",
        meta={BACKEND_ACK_TOKEN_META_KEY: "old-token"},
    )

    def _replace_token(queue_name: str, *, token: object | None = None) -> None:
        del queue_name, token
        request.meta[BACKEND_ACK_TOKEN_META_KEY] = "newer-token"

    backend.ack.side_effect = _replace_token

    queue.push(request)

    assert len(strategy.items) == 1
    backend.ack.assert_called_once_with("q", token="old-token")
    assert request.meta[BACKEND_ACK_TOKEN_META_KEY] == "newer-token"


class _NonExactInt(int):
    def __new__(cls, value: object) -> int:
        del cls
        return int.__new__(int, value)


def test_serialized_priority_rejects_non_exact_int_conversion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Only an exact built-in int conversion is accepted as priority."""
    payload: dict[str, object] = {"priority": 1.0}
    monkeypatch.setattr(queue_module, "int", _NonExactInt, raising=False)

    with pytest.raises(
        TypeError, match="queued request field 'priority' must be a finite integer"
    ):
        BackendQueue._validate_serialized_priority(payload)  # type: ignore[arg-type]

    assert payload["priority"] == 1.0
