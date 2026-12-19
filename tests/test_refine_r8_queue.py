"""Round-8 regression tests for queue core, snapshots, and shared types.

Covers:
- Push-side request validation matches the pop wire contract so Scrapy-accepted
  but wire-invalid request fields (bool priority, non-bool ``dont_filter``,
  non-string flags, malformed cookies, huge priorities, empty callbacks) fail
  before enqueueing instead of being poison-dropped after pop.
- Snapshot GC drops the full decoded state before deletion/error paths so an
  exception traceback cannot retain an authoritative snapshot payload.
- Snapshot size bounds and maintenance limits reject hostile numeric subclasses
  without dispatching their comparison/protocol hooks, and invalid types raise
  the documented static ``ValueError``.
- Hostile storage ``backend_type`` / manager ``get_storage_backend`` metadata
  and spider ``name`` properties become static redacted failures, fencing
  startup instead of escaping raw.
- Nested reader/commit leases do not deadlock against pending maintenance.
- ``BackendType`` renders huge integers without tripping CPython's int-digit
  repr limit.
"""

from __future__ import annotations

import threading
import time
from typing import Any
from unittest.mock import MagicMock

import pytest
from scrapy.http import Request

from scrapy_extension.core.types import BackendType
from scrapy_extension.exceptions import QueueError, SerializationError
from scrapy_extension.monitor import NullMonitor
from scrapy_extension.queue.queue import BackendQueue
from scrapy_extension.queue.snapshot import SnapshotRepository, SnapshotRepositoryError
from tests._package_frames import is_package_frame

_MARKER = "r8-queue-private-marker"
_KEY = "queue:snapshot:v3:0::1:q"


def _manager_with_storage(storage: Any) -> MagicMock:
    manager = MagicMock(name="queue-manager")
    manager.get_storage_backend.return_value = storage
    manager.get_queue_backend.return_value = MagicMock(name="queue-backend")
    return manager


def _package_frames_clear(error: BaseException, marker: str) -> None:
    inspected = 0
    trace = error.__traceback__
    while trace is not None:
        frame = trace.tb_frame
        if is_package_frame(frame.f_code.co_filename):
            inspected += 1
            assert marker not in repr(frame.f_locals)
        trace = trace.tb_next
    assert inspected >= 1


# ---------------------------------------------------------------------------
# Push/pop wire-contract parity
# ---------------------------------------------------------------------------


def _wire_invalid_request(kind: str) -> Request:
    if kind == "bool-priority":
        return Request("https://example.com/r8", priority=True)
    if kind == "huge-priority":
        return Request("https://example.com/r8", priority=10**309)
    if kind == "non-bool-dont-filter":
        return Request("https://example.com/r8", dont_filter=1)
    if kind == "non-string-flags":
        return Request("https://example.com/r8", flags=["ok", 2])
    if kind == "invalid-cookies":
        return Request("https://example.com/r8", cookies="not-a-container")
    if kind == "empty-callback":
        request = Request("https://example.com/r8")
        request.callback = ""  # type: ignore[assignment]
        return request
    raise AssertionError(kind)


@pytest.mark.parametrize(
    "kind",
    [
        "bool-priority",
        "huge-priority",
        "non-bool-dont-filter",
        "non-string-flags",
        "invalid-cookies",
        "empty-callback",
    ],
)
def test_push_rejects_wire_invalid_request_fields_before_enqueue(kind: str) -> None:
    manager = MagicMock(name="queue-manager")
    manager.get_storage_backend.side_effect = NotImplementedError("queue only")
    backend = MagicMock(name="queue-backend")
    manager.get_queue_backend.return_value = backend
    queue = BackendQueue(
        manager,
        "q",
        monitor=NullMonitor(),
    )
    request = _wire_invalid_request(kind)
    request.meta["delay"] = 5.0
    request.meta["source"] = "feed-r8"

    with pytest.raises((ValueError, TypeError), match="queued request|Request"):
        queue._request_to_dict(request)  # noqa: SLF001

    with pytest.raises(SerializationError, match="Failed to serialize request"):
        queue.push(request)

    backend.push.assert_not_called()
    assert request.meta["delay"] == 5.0
    assert request.meta["source"] == "feed-r8"


def test_push_accepts_scrapy_valid_request_fields() -> None:
    manager = MagicMock(name="queue-manager")
    manager.get_storage_backend.side_effect = NotImplementedError("queue only")
    strategy = MagicMock(name="strategy")
    queue = BackendQueue(manager, "q", queue_strategy=strategy, monitor=NullMonitor())
    request = Request(
        "https://example.com/r8-valid",
        cookies=[("a", "b")],
        flags=["seed", "retry"],
        dont_filter=True,
        priority=7,
        meta={"keep": "value"},
    )

    queue.push(request, priority=2.0)

    strategy.push.assert_called_once()
    assert request.meta == {"keep": "value"}


# ---------------------------------------------------------------------------
# Snapshot GC payload redaction
# ---------------------------------------------------------------------------


class _StatefulStorage:
    def __init__(self) -> None:
        self.values: dict[str, object] = {}
        self.delete_mode: str | None = None

    def store(self, key: str, value: bytes) -> None:
        self.values[key] = value

    def retrieve(self, key: str) -> object:
        return self.values.get(key)

    def delete(self, key: str) -> bool:
        if self.delete_mode == "raise":
            raise RuntimeError(_MARKER)
        if self.delete_mode == "interrupt":
            raise KeyboardInterrupt(_MARKER)
        return self.values.pop(key, None) is not None

    def list_storage_keys(self, prefix: str = "", *, limit: int = 1000) -> list[str]:
        return [key for key in self.values if key.startswith(prefix)][:limit]


@pytest.mark.parametrize("mode", ["raise", "interrupt"])
def test_gc_drops_decoded_snapshot_state_before_error_paths(mode: str) -> None:
    storage = _StatefulStorage()
    repository = SnapshotRepository(storage, max_bytes=128, chunk_bytes=8)
    repository.commit(_KEY, b"old-state")
    repository.commit(_KEY, f"{_MARKER}-authoritative".encode())
    storage.delete_mode = mode

    if mode == "raise":
        with pytest.raises(SnapshotRepositoryError) as exc_info:
            repository.gc(_KEY, quiescent=True)
        error = exc_info.value
        assert _MARKER not in str(error)
        _package_frames_clear(error, _MARKER)
    else:
        with pytest.raises(KeyboardInterrupt) as exc_info:
            repository.gc(_KEY, quiescent=True)
        error = exc_info.value
        _package_frames_clear(error, _MARKER)
    assert repository._maintenance_active is False
    assert repository._maintenance_owner is None


def test_small_chunk_manifest_readable_by_default_repository() -> None:
    """A smaller-limits writer must remain readable by a default repository.

    The configured chunk size bounds what this repository *writes* (and still
    rejects manifests whose chunk size exceeds its configured ceiling), but a
    reader must not reject a valid small-chunk manifest merely because its own
    ``max_bytes`` is larger. ``MAX_SNAPSHOT_CHUNKS`` already bounds retrieval.
    """
    storage = _StatefulStorage()
    writer = SnapshotRepository(storage, max_bytes=4_096, chunk_bytes=32)

    for state in (None, b"", b"authoritative-payload"):
        writer.commit(_KEY, state)
        result = SnapshotRepository(storage).read(_KEY)
        assert result.found is True
        assert result.manifest is True
        assert result.state == state

    # Shrinking the configured ceiling below the manifest's chunk size stays
    # fail-closed (documented read contract).
    writer.commit(_KEY, b"x" * 64)
    with pytest.raises(SnapshotRepositoryError, match="size limit"):
        SnapshotRepository(storage, max_bytes=4_096, chunk_bytes=16).read(_KEY)


# ---------------------------------------------------------------------------
# Exact-type snapshot limit validation
# ---------------------------------------------------------------------------


class _HostileInt(int):
    calls = 0

    def _trip(self, *_args: object) -> bool:
        type(self).calls += 1
        raise AssertionError("hostile int hook dispatched")

    __add__ = _trip  # type: ignore[assignment]
    __radd__ = _trip  # type: ignore[assignment]
    __lt__ = _trip  # type: ignore[assignment]
    __le__ = _trip  # type: ignore[assignment]
    __gt__ = _trip  # type: ignore[assignment]
    __ge__ = _trip  # type: ignore[assignment]
    __eq__ = _trip  # type: ignore[assignment]
    __hash__ = _trip  # type: ignore[assignment]
    __repr__ = _trip  # type: ignore[assignment]


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        (
            {"max_bytes": _HostileInt(64), "chunk_bytes": 4},
            "Invalid snapshot repository size limits",
        ),
        (
            {"max_bytes": 64, "chunk_bytes": _HostileInt(4)},
            "Invalid snapshot repository size limits",
        ),
        (
            {"max_bytes": 64, "chunk_bytes": "4"},
            "Invalid snapshot repository size limits",
        ),
        (
            {"max_bytes": True, "chunk_bytes": 4},
            "Invalid snapshot repository size limits",
        ),
    ],
)
def test_repository_limits_reject_hostile_types_without_hooks(
    kwargs: dict[str, object], message: str
) -> None:
    _HostileInt.calls = 0
    with pytest.raises(ValueError, match=message):
        SnapshotRepository(MagicMock(), **kwargs)  # type: ignore[arg-type]
    assert _HostileInt.calls == 0


@pytest.mark.parametrize(
    "kwargs",
    [
        {"snapshot_max_bytes": _HostileInt(64)},
        {"snapshot_chunk_bytes": _HostileInt(4)},
        {"snapshot_chunk_bytes": "4"},
        {"snapshot_chunk_bytes": None},
    ],
)
def test_queue_snapshot_limits_reject_hostile_types_without_hooks(
    kwargs: dict[str, object],
) -> None:
    _HostileInt.calls = 0
    manager = MagicMock(name="queue-manager")
    manager.get_storage_backend.side_effect = NotImplementedError("queue only")
    with pytest.raises(ValueError, match="Invalid snapshot size limits"):
        BackendQueue(
            manager,
            "q",
            snapshot_max_bytes=kwargs.get("snapshot_max_bytes"),  # type: ignore[arg-type]
            snapshot_chunk_bytes=kwargs.get("snapshot_chunk_bytes", 4),  # type: ignore[arg-type]
        )
    assert _HostileInt.calls == 0


def test_gc_limits_reject_hostile_int_subclass_without_hooks() -> None:
    repository = SnapshotRepository(_StatefulStorage(), max_bytes=64, chunk_bytes=4)
    _HostileInt.calls = 0
    with pytest.raises(ValueError, match="positive integers"):
        repository.gc(_KEY, quiescent=True, max_generations=_HostileInt(1))
    with pytest.raises(ValueError, match="positive integers"):
        repository.gc(_KEY, quiescent=True, max_deletions=_HostileInt(1))
    assert _HostileInt.calls == 0


def test_backend_queue_rejects_non_string_project_name() -> None:
    manager = MagicMock(name="queue-manager")
    manager.get_storage_backend.side_effect = NotImplementedError("queue only")
    with pytest.raises(ValueError, match="project_name must be a string"):
        BackendQueue(manager, "q", project_name=123)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# Hostile storage/spider metadata
# ---------------------------------------------------------------------------


class _HostileBackendTypeStorage(_StatefulStorage):
    @property
    def backend_type(self) -> object:
        raise RuntimeError(_MARKER)


def test_storage_backend_type_property_failure_is_static_and_fenced() -> None:
    repository = SnapshotRepository(
        _HostileBackendTypeStorage(), max_bytes=64, chunk_bytes=4
    )
    with pytest.raises(SnapshotRepositoryError) as exc_info:
        repository.read(_KEY)

    error = exc_info.value
    assert str(error) == "Snapshot logical key is invalid."
    assert error.__cause__ is None
    assert error.__context__ is None
    assert _MARKER not in str(error)
    _package_frames_clear(error, _MARKER)

    storage = _HostileBackendTypeStorage()
    strategy = MagicMock(name="strategy")
    strategy.snapshot.return_value = b"state"
    queue = BackendQueue(
        _manager_with_storage(storage),
        "q",
        queue_strategy=strategy,
        monitor=NullMonitor(),
    )
    assert queue._snapshot_persistence_fenced is True
    with pytest.raises(QueueError, match="fenced") as raised:
        queue.close()
    assert _MARKER not in str(raised.value)
    _package_frames_clear(raised.value, _MARKER)


class _HostileStorageLookupManager:
    @property
    def get_storage_backend(self) -> object:
        raise RuntimeError(_MARKER)


def test_storage_resolver_attribute_failure_is_redacted_and_fenced() -> None:
    strategy = MagicMock(name="strategy")
    queue = BackendQueue(
        _HostileStorageLookupManager(),  # type: ignore[arg-type]
        "q",
        queue_strategy=strategy,
        monitor=NullMonitor(),
    )
    assert queue._snapshot_persistence_fenced is True
    strategy.restore.assert_not_called()
    with pytest.raises(QueueError, match="fenced") as exc_info:
        queue.close()
    assert _MARKER not in str(exc_info.value)
    assert exc_info.value.__cause__ is None
    assert exc_info.value.__context__ is None
    _package_frames_clear(exc_info.value, _MARKER)


class _HostileNameSpider:
    @property
    def name(self) -> str:
        raise RuntimeError(_MARKER)


def test_hostile_spider_name_is_redacted_and_fences_snapshot() -> None:
    storage = _StatefulStorage()
    strategy = MagicMock(name="strategy")
    strategy.snapshot.return_value = b"state"
    queue = BackendQueue(
        _manager_with_storage(storage),
        "q",
        spider=_HostileNameSpider(),  # type: ignore[arg-type]
        queue_strategy=strategy,
        monitor=NullMonitor(),
    )
    assert queue._snapshot_persistence_fenced is True
    with pytest.raises(QueueError, match="fenced") as exc_info:
        queue.close()
    assert _MARKER not in str(exc_info.value)
    _package_frames_clear(exc_info.value, _MARKER)

    no_storage_manager = MagicMock(name="queue-manager")
    no_storage_manager.get_storage_backend.side_effect = NotImplementedError(
        "queue only"
    )
    no_storage_queue = BackendQueue(
        no_storage_manager,
        "q",
        spider=_HostileNameSpider(),  # type: ignore[arg-type]
        monitor=NullMonitor(),
    )
    for method_name in ("_snapshot_key", "_legacy_snapshot_key"):
        with pytest.raises(QueueError, match="identity is unavailable") as raised:
            getattr(no_storage_queue, method_name)()
        assert _MARKER not in str(raised.value)
        assert raised.value.__cause__ is None
        assert raised.value.__context__ is None
        _package_frames_clear(raised.value, _MARKER)


# ---------------------------------------------------------------------------
# Reentrant leases vs pending maintenance
# ---------------------------------------------------------------------------


def _wait_until(predicate: Any, timeout: float = 2.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.001)
    return bool(predicate())


@pytest.mark.parametrize(
    ("outer_lease", "inner_lease"),
    [
        ("_reader_lease", "_reader_lease"),
        ("_reader_lease", "_commit_lease"),
        ("_commit_lease", "_reader_lease"),
        ("_commit_lease", "_commit_lease"),
    ],
)
@pytest.mark.timeout(10)
def test_nested_leases_do_not_deadlock_pending_maintenance(
    outer_lease: str, inner_lease: str
) -> None:
    repository = SnapshotRepository(_StatefulStorage(), max_bytes=64, chunk_bytes=4)
    outer_entered = threading.Event()
    maintenance_pending = threading.Event()
    release_outer = threading.Event()
    nested_done = threading.Event()
    maintenance_acquired = threading.Event()
    release_maintenance = threading.Event()
    errors: list[BaseException] = []

    def run_outer() -> None:
        try:
            with getattr(repository, outer_lease)():
                outer_entered.set()
                assert maintenance_pending.wait(timeout=2.0)
                with getattr(repository, inner_lease)():
                    nested_done.set()
                assert release_outer.wait(timeout=2.0)
        except BaseException as error:  # pragma: no cover - assertion aid
            errors.append(error)

    def run_maintenance() -> None:
        try:
            with repository._maintenance_lease():  # noqa: SLF001
                maintenance_acquired.set()
                assert release_maintenance.wait(timeout=2.0)
        except BaseException as error:  # pragma: no cover - assertion aid
            errors.append(error)

    outer_thread = threading.Thread(target=run_outer, daemon=True)
    maintenance_thread = threading.Thread(target=run_maintenance, daemon=True)
    outer_thread.start()
    try:
        assert outer_entered.wait(timeout=2.0)
        maintenance_thread.start()
        assert _wait_until(lambda: repository._maintenance_active)
        maintenance_pending.set()
        try:
            assert nested_done.wait(timeout=2.0)
        finally:
            release_outer.set()
            outer_thread.join(timeout=2.0)
        assert maintenance_acquired.wait(timeout=2.0)
    finally:
        release_outer.set()
        release_maintenance.set()
        outer_thread.join(timeout=2.0)
        maintenance_thread.join(timeout=2.0)

    assert errors == []
    assert not outer_thread.is_alive()
    assert not maintenance_thread.is_alive()
    assert repository._active_readers == 0
    assert repository._active_commits == 0
    assert repository._maintenance_active is False
    assert repository._maintenance_owner is None


# ---------------------------------------------------------------------------
# BackendType hostile numeric rendering
# ---------------------------------------------------------------------------


def test_backend_type_huge_int_repr_failure_is_redacted() -> None:
    with pytest.raises(ValueError) as exc_info:
        BackendType(10**5000)  # type: ignore[arg-type]

    error = exc_info.value
    assert str(error).startswith("<redacted> is not a valid BackendType.")
    assert error.__cause__ is None
    assert error.__context__ is None
    _package_frames_clear(error, "Exceeds the limit")

    with pytest.raises(ValueError, match="^123 is not a valid BackendType"):
        BackendType(123)  # type: ignore[arg-type]


def test_backend_type_accepts_exact_member_and_string_values() -> None:
    assert BackendType("redis") is BackendType.REDIS
    assert BackendType(BackendType.KAFKA) is BackendType.KAFKA
