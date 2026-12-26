"""Snapshot namespace, backend-limit, and exception-isolation regressions."""

from __future__ import annotations

import dis
import logging
import sys
import traceback
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any
from unittest.mock import MagicMock

import boto3
import pytest

import scrapy_extension.backends.memcached as memcached_mod
import scrapy_extension.queue.snapshot as snapshot_mod
from scrapy_extension.backends.base import BackendType
from scrapy_extension.backends.dynamodb import DynamoDBBackend
from scrapy_extension.backends.elasticsearch import ElasticSearchBackend
from scrapy_extension.backends.memcached import MemcachedBackend
from scrapy_extension.core.types import validate_key_name as _validate_key_name
from scrapy_extension.exceptions import QueueError
from scrapy_extension.monitor import NullMonitor
from scrapy_extension.queue.queue import BackendQueue
from scrapy_extension.queue.snapshot import (
    MAX_SNAPSHOT_CHUNK_BYTES,
    SnapshotRead,
    SnapshotRepository,
    SnapshotRepositoryError,
)
from scrapy_extension.settings import (
    DynamoDBSettings,
    ElasticSearchSettings,
    MemcachedSettings,
)
from tests._package_frames import is_package_frame
from tests._trace_subprocess import run_trace_probe_in_subprocess

_KEY = "queue:snapshot:v3:0::1:q"
_MARKER = "snapshot_private_backend_marker"
_SENSITIVE_VALID_KEY = f"queue:snapshot:{_MARKER}"
_SENSITIVE_INVALID_KEY = f"{_MARKER}/invalid"


class _ExceptionContextProbe(logging.Handler):
    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.records: list[logging.LogRecord] = []
        self.contexts: list[tuple[object | None, object | None, object | None]] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)
        self.contexts.append(sys.exc_info())


@contextmanager
def _queue_log_probe() -> Iterator[_ExceptionContextProbe]:
    target = logging.getLogger("scrapy_extension.queue.queue")
    old_level = target.level
    probe = _ExceptionContextProbe()
    target.setLevel(logging.DEBUG)
    target.addHandler(probe)
    try:
        yield probe
    finally:
        target.removeHandler(probe)
        target.setLevel(old_level)


def _assert_callback_isolated(probe: _ExceptionContextProbe) -> None:
    assert probe.records
    assert probe.contexts == [(None, None, None)] * len(probe.records)
    for record in probe.records:
        assert _MARKER not in record.getMessage()
        assert _MARKER not in repr(record.args)
        assert record.exc_info is None
        assert record.exc_text is None


def _assert_public_error_graph_isolated(error: BaseException) -> None:
    assert error.__cause__ is None
    assert error.__context__ is None
    assert _MARKER not in "".join(traceback.format_exception(error))
    pending: list[BaseException] = [error]
    seen: set[int] = set()
    while pending:
        current = pending.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        assert _MARKER not in str(current)
        assert _MARKER not in repr(getattr(current, "__dict__", {}))
        for linked in (current.__cause__, current.__context__):
            if linked is not None:
                pending.append(linked)
        trace = current.__traceback__
        while trace is not None:
            frame = trace.tb_frame
            if is_package_frame(frame.f_code.co_filename):
                assert _MARKER not in repr(frame.f_locals)
            trace = trace.tb_next


def _assert_no_owned_payload(value: object, seen: set[int]) -> None:
    if id(value) in seen:
        return
    seen.add(id(value))
    if isinstance(value, (str, bytes, bytearray)):
        assert _MARKER not in repr(value)
    elif isinstance(value, memoryview):
        assert _MARKER.encode() not in value.tobytes()
    elif isinstance(value, SnapshotRead):
        _assert_no_owned_payload(value.state, seen)
    elif isinstance(value, dict):
        for key, item in value.items():
            _assert_no_owned_payload(key, seen)
            _assert_no_owned_payload(item, seen)
    elif isinstance(value, (list, tuple, set, frozenset)):
        for item in value:
            _assert_no_owned_payload(item, seen)


def _assert_package_frame_payloads_cleared(error: BaseException) -> None:
    trace = error.__traceback__
    while trace is not None:
        frame = trace.tb_frame
        if is_package_frame(frame.f_code.co_filename):
            for name, value in frame.f_locals.items():
                if name != "self":
                    _assert_no_owned_payload(value, set())
        trace = trace.tb_next


def _first_traceable_line_after(instructions: list[dis.Instruction], index: int) -> int:
    """Find a source-line trace boundary after an assignment.

    CPython 3.12 may not emit opcode events for a short traced frame, while line
    events remain stable. The returned offset still lies strictly after the
    sensitive local has taken ownership.
    """
    if sys.version_info[:2] != (3, 12):
        return instructions[index + 1].offset
    for candidate in instructions[index + 1 :]:
        if candidate.starts_line is not None:
            return candidate.offset
    return instructions[index + 1].offset


def _instruction_after_result_assignment(function: object) -> int:
    instructions = list(dis.get_instructions(function))
    stores = [
        index
        for index, instruction in enumerate(instructions)
        if instruction.opname == "STORE_FAST" and instruction.argval == "result"
    ]
    assert len(stores) >= 2
    return _first_traceable_line_after(instructions, stores[1])


def _instruction_after_snapshot_state_assignment() -> int:
    instructions = list(dis.get_instructions(BackendQueue._persist_snapshot))
    stores = [
        index
        for index, instruction in enumerate(instructions)
        if instruction.opname == "STORE_FAST" and instruction.argval == "state"
    ]
    assert len(stores) >= 2
    return _first_traceable_line_after(instructions, stores[1])


class _SnapshotControlFlow(BaseException):
    pass


class _Storage:
    def __init__(
        self,
        values: dict[str, bytes] | None = None,
        *,
        fail_retrieve: str | None = None,
        fail_store: bool = False,
        fail_delete: str | None = None,
    ) -> None:
        self.values = dict(values or {})
        self.fail_retrieve = fail_retrieve
        self.fail_store = fail_store
        self.fail_delete = fail_delete

    def retrieve(self, key: str) -> bytes | None:
        if key == self.fail_retrieve:
            raise RuntimeError(_MARKER)
        return self.values.get(key)

    def store(self, key: str, value: bytes) -> None:
        if self.fail_store:
            raise RuntimeError(_MARKER)
        self.values[key] = value

    def delete(self, key: str) -> bool:
        if key == self.fail_delete:
            raise RuntimeError(_MARKER)
        return self.values.pop(key, None) is not None


class _Manager:
    def __init__(self, storage: _Storage) -> None:
        self.storage = storage

    def get_storage_backend(self) -> _Storage:
        return self.storage

    def get_queue_backend(self) -> MagicMock:
        return MagicMock(name="QueueBackend")


def _queue(storage: _Storage, strategy: MagicMock | None = None) -> BackendQueue:
    selected = strategy or MagicMock(name="QueueStrategy")
    selected.snapshot.return_value = b"state"
    return BackendQueue(
        _Manager(storage),  # type: ignore[arg-type]
        "q",
        queue_strategy=selected,
        monitor=NullMonitor(),
        snapshot_max_bytes=64,
        snapshot_chunk_bytes=4,
    )


@pytest.mark.parametrize(
    ("function", "invoke"),
    [
        (
            SnapshotRepository.read,
            lambda repository, queue: repository.read(_KEY),
        ),
        (
            BackendQueue._restore_snapshot,
            lambda repository, queue: queue._restore_snapshot(),
        ),
    ],
    ids=["repository-read", "queue-restore"],
)
def test_snapshot_result_assignment_interruption_clears_owned_payload(
    function: object,
    invoke: Any,
    request: pytest.FixtureRequest,
) -> None:
    if run_trace_probe_in_subprocess(request):
        return

    storage = _Storage()
    strategy = MagicMock(name="QueueStrategy")
    queue = _queue(storage, strategy)
    storage.values[_KEY] = _MARKER.encode()
    repository = SnapshotRepository(storage, max_bytes=64, chunk_bytes=4)
    interruption = _SnapshotControlFlow("result assignment interrupted")
    target_offset = _instruction_after_result_assignment(function)

    def inject(frame: object, event: str, _arg: object) -> object:
        if getattr(frame, "f_code", None) is getattr(function, "__code__", None):
            frame.f_trace_opcodes = True  # type: ignore[attr-defined]
            if event in {"opcode", "line"} and frame.f_lasti == target_offset:  # type: ignore[attr-defined]
                raise interruption
        return inject

    previous_trace = sys.gettrace()
    sys.settrace(inject)
    try:
        with pytest.raises(_SnapshotControlFlow) as exc_info:
            invoke(repository, queue)
    finally:
        sys.settrace(previous_trace)

    assert exc_info.value is interruption
    _assert_package_frame_payloads_cleared(interruption)


def test_snapshot_acquisition_assignment_interruption_clears_owned_payload(
    request: pytest.FixtureRequest,
) -> None:
    if run_trace_probe_in_subprocess(request):
        return

    strategy = MagicMock(name="QueueStrategy")
    strategy.snapshot.return_value = _MARKER.encode()
    queue = _queue(_Storage(), strategy)
    interruption = _SnapshotControlFlow("snapshot assignment interrupted")
    target_offset = _instruction_after_snapshot_state_assignment()

    def inject(frame: object, event: str, _arg: object) -> object:
        if getattr(frame, "f_code", None) is BackendQueue._persist_snapshot.__code__:
            frame.f_trace_opcodes = True  # type: ignore[attr-defined]
            if event in {"opcode", "line"} and frame.f_lasti == target_offset:  # type: ignore[attr-defined]
                raise interruption
        return inject

    previous_trace = sys.gettrace()
    sys.settrace(inject)
    try:
        with pytest.raises(_SnapshotControlFlow) as exc_info:
            queue.close()
    finally:
        sys.settrace(previous_trace)

    assert exc_info.value is interruption
    _assert_package_frame_payloads_cleared(interruption)
    queue.close()
    strategy.close.assert_called_once_with()


def test_restore_control_error_clears_state_without_mutating_exception() -> None:
    strategy = MagicMock(name="QueueStrategy")
    interruption = _SnapshotControlFlow("strategy restore interrupted")
    sentinel = object()
    interruption.metadata = {"sentinel": sentinel}  # type: ignore[attr-defined]
    strategy.restore.side_effect = interruption

    with pytest.raises(_SnapshotControlFlow) as exc_info:
        _queue(_Storage({_KEY: _MARKER.encode()}), strategy)

    assert exc_info.value is interruption
    assert interruption.args == ("strategy restore interrupted",)
    assert interruption.metadata == {"sentinel": sentinel}  # type: ignore[attr-defined]
    _assert_package_frame_payloads_cleared(interruption)


@pytest.mark.parametrize("operation", ["commit", "read"])
def test_invalid_sensitive_logical_key_has_static_terminal_error(
    operation: str,
) -> None:
    repository = SnapshotRepository(MagicMock(), max_bytes=64, chunk_bytes=4)

    with pytest.raises(SnapshotRepositoryError) as exc_info:
        if operation == "commit":
            repository.commit(_SENSITIVE_INVALID_KEY, b"state")
        else:
            repository.read(_SENSITIVE_INVALID_KEY)

    _assert_public_error_graph_isolated(exc_info.value)
    _assert_package_frame_payloads_cleared(exc_info.value)


def test_shared_key_validation_does_not_echo_or_retain_invalid_sensitive_key() -> None:
    with pytest.raises(ValueError) as exc_info:
        _validate_key_name(_SENSITIVE_INVALID_KEY, "snapshot logical key")

    assert _MARKER not in str(exc_info.value)
    assert exc_info.value.__context__ is None
    _assert_package_frame_payloads_cleared(exc_info.value)


@pytest.mark.parametrize("failure_point", ["store", "retrieve", "parser", "checksum"])
def test_valid_sensitive_repository_key_is_cleared_before_control_propagation(
    failure_point: str, mocker: Any
) -> None:
    interruption = _SnapshotControlFlow(f"{failure_point} interrupted")
    storage = MagicMock()
    storage.retrieve.return_value = None
    repository = SnapshotRepository(storage, max_bytes=64, chunk_bytes=4)

    if failure_point == "store":
        storage.store.side_effect = interruption
        invoke = lambda: repository.commit(_SENSITIVE_VALID_KEY, None)
    elif failure_point == "retrieve":
        storage.retrieve.side_effect = interruption
        invoke = lambda: repository.read(_SENSITIVE_VALID_KEY)
    elif failure_point == "parser":
        storage.retrieve.return_value = b"manifest"
        mocker.patch.object(snapshot_mod.json, "loads", side_effect=interruption)
        invoke = lambda: repository.read(_SENSITIVE_VALID_KEY)
    else:
        repository.commit(_SENSITIVE_VALID_KEY, None)
        manifest = storage.store.call_args.args[1]
        storage.reset_mock()
        storage.retrieve.return_value = manifest
        mocker.patch.object(snapshot_mod.hashlib, "sha256", side_effect=interruption)
        invoke = lambda: repository.read(_SENSITIVE_VALID_KEY)

    with pytest.raises(_SnapshotControlFlow) as exc_info:
        invoke()

    assert exc_info.value is interruption
    _assert_package_frame_payloads_cleared(interruption)


@pytest.mark.parametrize("failure_point", ["store", "retrieve", "parser", "checksum"])
def test_valid_sensitive_repository_key_has_static_ordinary_failure(
    failure_point: str, mocker: Any
) -> None:
    storage = MagicMock()
    storage.retrieve.return_value = None
    repository = SnapshotRepository(storage, max_bytes=64, chunk_bytes=4)

    if failure_point == "store":
        storage.store.side_effect = RuntimeError(_MARKER)
        invoke = lambda: repository.commit(_SENSITIVE_VALID_KEY, None)
    elif failure_point == "retrieve":
        storage.retrieve.side_effect = RuntimeError(_MARKER)
        invoke = lambda: repository.read(_SENSITIVE_VALID_KEY)
    elif failure_point == "parser":
        storage.retrieve.return_value = b"manifest"
        mocker.patch.object(
            snapshot_mod.json, "loads", side_effect=RuntimeError(_MARKER)
        )
        invoke = lambda: repository.read(_SENSITIVE_VALID_KEY)
    else:
        repository.commit(_SENSITIVE_VALID_KEY, None)
        manifest = storage.store.call_args.args[1]
        storage.reset_mock()
        storage.retrieve.return_value = manifest
        mocker.patch.object(
            snapshot_mod.hashlib, "sha256", side_effect=RuntimeError(_MARKER)
        )
        invoke = lambda: repository.read(_SENSITIVE_VALID_KEY)

    with pytest.raises(SnapshotRepositoryError) as exc_info:
        invoke()

    _assert_public_error_graph_isolated(exc_info.value)
    _assert_package_frame_payloads_cleared(exc_info.value)


def test_sensitive_legacy_delete_key_is_cleared_before_control_propagation() -> None:
    interruption = _SnapshotControlFlow("delete interrupted")
    storage = MagicMock()
    storage.retrieve.return_value = None
    storage.delete.side_effect = interruption
    manager = MagicMock()
    manager.get_storage_backend.return_value = storage
    manager.get_queue_backend.return_value = MagicMock()
    strategy = MagicMock()
    strategy.snapshot.return_value = b"state"
    queue = BackendQueue(
        manager,
        _MARKER,
        queue_strategy=strategy,
        snapshot_max_bytes=64,
        snapshot_chunk_bytes=4,
    )

    with pytest.raises(_SnapshotControlFlow) as exc_info:
        queue.close()

    assert exc_info.value is interruption
    _assert_package_frame_payloads_cleared(interruption)
    strategy.close.assert_not_called()


def test_sensitive_legacy_delete_ordinary_failure_has_static_log_context() -> None:
    storage = MagicMock()
    storage.retrieve.return_value = None
    storage.delete.side_effect = RuntimeError(_MARKER)
    manager = MagicMock()
    manager.get_storage_backend.return_value = storage
    manager.get_queue_backend.return_value = MagicMock()
    strategy = MagicMock()
    strategy.snapshot.return_value = b"state"
    queue = BackendQueue(
        manager,
        _MARKER,
        queue_strategy=strategy,
        snapshot_max_bytes=64,
        snapshot_chunk_bytes=4,
    )

    with _queue_log_probe() as probe:
        queue.close()

    _assert_callback_isolated(probe)
    strategy.close.assert_called_once_with()


def test_commit_queue_error_and_log_have_no_backend_exception_graph() -> None:
    queue = _queue(_Storage(fail_store=True))

    with _queue_log_probe() as probe:
        with pytest.raises(QueueError, match="snapshot commit") as exc_info:
            queue.close()

    _assert_callback_isolated(probe)
    _assert_public_error_graph_isolated(exc_info.value)


def test_commit_queue_error_drops_the_complete_snapshot_payload() -> None:
    strategy = MagicMock(name="QueueStrategy")
    strategy.snapshot.return_value = _MARKER.encode()
    queue = _queue(_Storage(fail_store=True), strategy)

    with pytest.raises(QueueError, match="snapshot commit") as exc_info:
        queue.close()

    _assert_public_error_graph_isolated(exc_info.value)


def test_snapshot_creation_queue_error_has_no_strategy_exception_graph() -> None:
    strategy = MagicMock(name="QueueStrategy")
    queue = _queue(_Storage(), strategy)
    strategy.snapshot.side_effect = RuntimeError(_MARKER)

    with _queue_log_probe() as probe:
        with pytest.raises(QueueError, match="snapshot creation") as exc_info:
            queue.close()

    _assert_callback_isolated(probe)
    _assert_public_error_graph_isolated(exc_info.value)


def test_read_log_has_no_backend_exception_context() -> None:
    with _queue_log_probe() as probe:
        queue = _queue(_Storage(fail_retrieve=_KEY))

    _assert_callback_isolated(probe)
    queue._strategy.restore.assert_not_called()  # type: ignore[attr-defined]


def test_legacy_cleanup_log_has_no_backend_exception_context() -> None:
    legacy_key = "queue:snapshot:q"
    storage = _Storage({legacy_key: b"old-state"}, fail_delete=legacy_key)
    queue = _queue(storage)

    with _queue_log_probe() as probe:
        queue.close()

    _assert_callback_isolated(probe)
    assert _KEY in storage.values


def test_restore_log_has_no_strategy_exception_context() -> None:
    strategy = MagicMock(name="QueueStrategy")
    strategy.restore.side_effect = RuntimeError(_MARKER)

    with _queue_log_probe() as probe:
        _queue(_Storage({_KEY: b"state"}), strategy)

    _assert_callback_isolated(probe)


@pytest.mark.parametrize(
    ("failing_key", "expected_message"),
    [
        (
            "queue:snapshot-tombstone:v3:0::1:q",
            "Failed to retrieve empty strategy snapshot tombstone; checking legacy checkpoint",
        ),
        ("queue:snapshot:q", "Failed to read legacy strategy snapshot; starting clean"),
    ],
)
def test_legacy_read_logs_have_no_backend_exception_context(
    failing_key: str, expected_message: str
) -> None:
    with _queue_log_probe() as probe:
        _queue(_Storage(fail_retrieve=failing_key))

    _assert_callback_isolated(probe)
    assert [record.getMessage() for record in probe.records] == [expected_message]


@pytest.mark.parametrize(
    ("backend_type", "maximum_key_bytes"),
    [
        (BackendType.MEMCACHED, 250),
        (BackendType.ELASTICSEARCH, 256),
        (BackendType.DYNAMODB, 2_048),
    ],
)
def test_manifest_key_backend_limit_is_rejected_before_storage_io(
    backend_type: BackendType, maximum_key_bytes: int
) -> None:
    storage = MagicMock()
    storage.backend_type = backend_type
    repository = SnapshotRepository(storage, max_bytes=64, chunk_bytes=4)
    key = _SENSITIVE_VALID_KEY.ljust(maximum_key_bytes + 1, "k")

    with pytest.raises(SnapshotRepositoryError, match="storage backend limit") as error:
        repository.commit(key, b"state")
    _assert_public_error_graph_isolated(error.value)
    with pytest.raises(SnapshotRepositoryError, match="storage backend limit"):
        repository.read(key)
    with pytest.raises(SnapshotRepositoryError, match="storage backend limit"):
        repository.gc(key, quiescent=True)

    assert storage.method_calls == []


def test_unknown_custom_backend_does_not_inherit_a_bundled_key_limit() -> None:
    storage = MagicMock()
    storage.backend_type = "third-party-storage"
    repository = SnapshotRepository(storage, max_bytes=64, chunk_bytes=4)

    repository.commit("k" * 3_000, b"state")

    assert storage.store.call_count == 3


def test_memcached_contract_accepts_maximum_snapshot_chunk(mocker: Any) -> None:
    backend = MemcachedBackend(MemcachedSettings())
    client = MagicMock()
    client.stats.return_value = {}

    def checked_set(key: str, value: bytes, *, expire: int) -> bool:
        assert len(key.encode("ascii")) <= 250
        assert len(value) <= 1024 * 1024
        assert expire == 0
        return True

    client.set.side_effect = checked_set
    mocker.patch.object(memcached_mod, "MemcachedClient", return_value=client)
    backend.connect()

    SnapshotRepository(backend).commit(_KEY, b"x" * MAX_SNAPSHOT_CHUNK_BYTES)

    assert client.set.call_count == 2


def test_dynamodb_contract_accepts_maximum_snapshot_chunk(mocker: Any) -> None:
    backend = DynamoDBBackend(DynamoDBSettings())
    resource = MagicMock()
    table = MagicMock()
    table.load.return_value = None
    table.table_status = "ACTIVE"
    resource.Table.return_value = table
    table.meta.client = resource.meta.client
    # R144 P2-1 phase 1: the data plane runs on the thread-safe client.
    table.put_item = resource.meta.client.put_item
    table.get_item = resource.meta.client.get_item
    table.delete_item = resource.meta.client.delete_item
    table.scan = resource.meta.client.scan
    table.describe_table = resource.meta.client.describe_table
    session = MagicMock()
    session.resource.return_value = resource
    mocker.patch.object(boto3.session, "Session", return_value=session)
    backend.connect()

    SnapshotRepository(backend).commit(_KEY, b"x" * MAX_SNAPSHOT_CHUNK_BYTES)

    items = [call.kwargs["Item"] for call in table.put_item.call_args_list]
    assert len(items) == 2
    assert max(len(item["value"]) for item in items) == MAX_SNAPSHOT_CHUNK_BYTES
    assert all(len(item["pk"].encode("utf-8")) <= 2_048 for item in items)


def test_elasticsearch_snapshot_checks_manifest_key_before_indexing_chunks() -> None:
    backend = ElasticSearchBackend(ElasticSearchSettings())
    client = MagicMock()
    client.options.return_value = client
    client.index.side_effect = lambda **kwargs: {
        "_id": kwargs["id"],
        "_index": kwargs["index"],
        "_shards": {"failed": 0, "successful": 1, "total": 1},
        "result": "created",
    }
    backend._client = client
    backend._connection_snapshot = backend._capture_connection_snapshot()

    repository = SnapshotRepository(backend)
    key = "queue:snapshot:v2:1:o:0::".ljust(256, "q")
    with pytest.raises(SnapshotRepositoryError, match="storage backend limit"):
        repository.commit(key + "q", b"state")
    client.index.assert_not_called()

    repository.commit(key, b"x" * MAX_SNAPSHOT_CHUNK_BYTES)
    chunk_id, manifest_id = [call.kwargs["id"] for call in client.index.call_args_list]
    assert len(chunk_id.encode("utf-8")) <= 256
    assert manifest_id == key
