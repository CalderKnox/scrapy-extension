"""Round-9 MongoDB and Elasticsearch backend hardening contracts.

Focused on malformed or hostile SDK replies, optimistic-lock pop identity and
delete outcomes, shard accounting, health-check normalization, storage schema
validation, diagnostic-probe isolation, and reply handling under a live lease.
"""

from __future__ import annotations

import math
import threading
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest
from bson.int64 import Int64
from elastic_transport import ApiResponseMeta, HttpHeaders, NodeConfig
from elasticsearch import RequestError
from hypothesis import given, settings
from hypothesis import strategies as st
from pymongo.results import DeleteResult

from scrapy_extension.backends import elasticsearch as es_module
from scrapy_extension.backends import mongodb as mongo_module
from scrapy_extension.backends.base import _hash_item
from scrapy_extension.backends.elasticsearch import (
    ElasticSearchBackend,
    _api_error_has_type,
    _decode_queue_hit,
    _ElasticSearchResponseError,
    _index_mapping_properties,
    _mapping_drift_fields,
    _normalize_exists_response,
    _validate_count_response,
    _validate_delete_by_query_response,
    _validate_delete_response,
    _validate_index_create_response,
    _validate_index_response,
    _validate_refresh_response,
    _validate_search_response,
    _validate_shards,
)
from scrapy_extension.backends.mongodb import (
    MongoDBBackend,
    _coerce_bytes_like,
    _mapping_get,
    _queue_result_payload,
)
from scrapy_extension.exceptions import (
    BackendConnectionError,
    QueueError,
    QueueOutcomeIndeterminateError,
    SetOutcomeIndeterminateError,
    StorageError,
    StorageOutcomeIndeterminateError,
)
from scrapy_extension.settings import MongoDBSettings
from scrapy_extension.settings.elasticsearch import ElasticSearchSettings

_MUTATION_SHARDS = {"total": 2, "successful": 1, "failed": 0}
_READ_SHARDS = {"total": 1, "successful": 1, "failed": 0}
_DELETE_BY_QUERY_RESPONSE = {
    "took": 3,
    "timed_out": False,
    "total": 1,
    "deleted": 1,
    "batches": 1,
    "version_conflicts": 0,
    "noops": 0,
    "retries": {"bulk": 0, "search": 0},
    "throttled_millis": 0,
    "requests_per_second": -1.0,
    "throttled_until_millis": 0,
    "failures": [],
}


@pytest.fixture(autouse=True)
def _authorize_legacy_remote_mongodb_fixtures(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SCRAPY_MONGO_ALLOW_REMOTE_PLAINTEXT", "true")


class _HostileReply:
    """Result object whose common protocols must never be invoked."""

    def __init__(self) -> None:
        self.calls: list[str] = []

    def _explode(self, name: str) -> Any:
        self.calls.append(name)
        raise AssertionError(f"hostile reply protocol invoked: {name}")

    @property
    def __class__(self) -> type[object]:  # type: ignore[override]
        return self._explode("__class__")

    def __eq__(self, other: object) -> bool:
        del other
        return self._explode("__eq__")

    def __ne__(self, other: object) -> bool:
        del other
        return self._explode("__ne__")

    def __bool__(self) -> bool:
        return self._explode("__bool__")

    def __len__(self) -> int:
        return self._explode("__len__")

    def __iter__(self) -> Any:
        return self._explode("__iter__")

    def __getitem__(self, key: object) -> Any:
        del key
        return self._explode("__getitem__")

    def __repr__(self) -> str:
        return self._explode("__repr__")

    def __str__(self) -> str:
        return self._explode("__str__")


_HOSTILE = "round9-hostile-reply-sentinel"


def _resolve_hostile(value: object) -> tuple[object, _HostileReply | None]:
    if type(value) is str and value == _HOSTILE:
        hostile = _HostileReply()
        return hostile, hostile
    return value, None


class _HostileDict(dict[str, Any]):
    """A real dict subclass whose protocol overrides must be bypassed."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.calls: list[str] = []

    def _explode(self, name: str) -> Any:
        self.calls.append(name)
        raise AssertionError(f"hostile dict protocol invoked: {name}")

    def __eq__(self, other: object) -> bool:
        del other
        return self._explode("__eq__")

    def __bool__(self) -> bool:
        return self._explode("__bool__")

    def __len__(self) -> int:
        return self._explode("__len__")

    def __iter__(self) -> Any:
        return self._explode("__iter__")

    def __getitem__(self, key: str) -> Any:
        del key
        return self._explode("__getitem__")

    def get(self, key: str, default: Any = None) -> Any:
        del key, default
        return self._explode("get")


def _mongo_backend(mocker: Any) -> tuple[MongoDBBackend, Any, Any, Any, Any]:
    backend = MongoDBBackend(MongoDBSettings())
    client = mocker.MagicMock(name="mongo-client")
    queue = mocker.MagicMock(name="mongo-queue")
    sets = mocker.MagicMock(name="mongo-sets")
    storage = mocker.MagicMock(name="mongo-storage")
    backend._client = client
    backend._db = mocker.MagicMock(name="mongo-db")
    backend._queue_collection = queue
    backend._set_collection = sets
    backend._storage_collection = storage
    return backend, client, queue, sets, storage


def _es_backend(mocker: Any) -> tuple[ElasticSearchBackend, Any]:
    backend = ElasticSearchBackend(ElasticSearchSettings())
    client = mocker.MagicMock(name="es-client")
    client.options.return_value = client
    client.ping.return_value = True
    client.indices.create.side_effect = lambda **kwargs: {
        "acknowledged": True,
        "shards_acknowledged": True,
        "index": kwargs["index"],
    }
    client.indices.refresh.return_value = {"_shards": _MUTATION_SHARDS}
    client.index.side_effect = lambda **kwargs: {
        "_index": kwargs["index"],
        "_id": kwargs["id"],
        "result": "created",
        "_shards": _MUTATION_SHARDS,
    }
    client.delete.side_effect = lambda **kwargs: {
        "_index": kwargs["index"],
        "_id": kwargs["id"],
        "result": "deleted",
        "_shards": _MUTATION_SHARDS,
    }
    client.delete_by_query.return_value = _DELETE_BY_QUERY_RESPONSE
    backend._client = client
    backend._connection_snapshot = backend._capture_connection_snapshot()
    backend.connect()
    return backend, client


def _search_response(hits: list[object]) -> dict[str, Any]:
    return {
        "timed_out": False,
        "_shards": dict(_READ_SHARDS),
        "hits": {
            "total": {"value": len(hits), "relation": "eq"},
            "hits": hits,
        },
    }


def _count_response(count: int) -> dict[str, Any]:
    return {"count": count, "_shards": dict(_READ_SHARDS)}


def _queue_hit(
    *,
    document_id: object = "doc-1",
    seq_no: object = 7,
    primary_term: object = 2,
    queue_name: object = "jobs",
    item: object = "cGF5bG9hZA==",
) -> dict[str, Any]:
    source: dict[str, Any] = {"item": item}
    if queue_name is not None:
        source["queue_name"] = queue_name
    return {
        "_id": document_id,
        "_seq_no": seq_no,
        "_primary_term": primary_term,
        "_source": source,
    }


def _structured_request_error(body: object) -> RequestError:
    meta = ApiResponseMeta(
        status=400,
        http_version="1.1",
        headers=HttpHeaders(),
        duration=0.0,
        node=NodeConfig("http", "localhost", 9200),
    )
    return RequestError("static test", meta, body)


# ---------------------------------------------------------------------------
# MongoDB: exact reply validation and hostile protocol isolation
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "reply",
    [
        True,
        False,
        -1,
        Int64(-1),
        100_001,
        Int64(100_001),
        1.5,
        "1",
        None,
        [],
        {},
        object(),
    ],
    ids=[
        "true",
        "false",
        "negative",
        "negative-int64",
        "over-limit",
        "over-limit-int64",
        "float",
        "string",
        "none",
        "list",
        "dict",
        "object",
    ],
)
def test_mongodb_length_operations_reject_malformed_count_replies(
    mocker: Any, reply: object
) -> None:
    backend, _client, queue, sets, _storage = _mongo_backend(mocker)
    queue.count_documents.side_effect = lambda *_args, **_kwargs: reply
    sets.count_documents.side_effect = lambda *_args, **_kwargs: reply

    with pytest.raises(QueueError) as queue_error:
        backend.queue_len("jobs")
    assert str(queue_error.value) == mongo_module._MONGODB_QUEUE_LENGTH_ERROR
    assert queue_error.value.operation == "queue_len"

    with pytest.raises(BackendConnectionError) as set_error:
        backend.set_len("seen")
    assert str(set_error.value) == mongo_module._MONGODB_SET_LENGTH_ERROR
    assert set_error.value.backend_type == "mongodb"


@pytest.mark.parametrize("reply", [0, 17, Int64(0), Int64(100_000)])
def test_mongodb_length_operations_return_plain_bounded_counts(
    mocker: Any, reply: int
) -> None:
    backend, _client, queue, sets, _storage = _mongo_backend(mocker)
    queue.count_documents.return_value = reply
    sets.count_documents.return_value = reply

    for count in (backend.queue_len("jobs"), backend.set_len("seen")):
        assert type(count) is int
        assert count == reply
    for collection in (queue, sets):
        assert collection.count_documents.call_args.kwargs["limit"] == 100_000


@pytest.mark.parametrize("base", [int, Int64])
def test_mongodb_length_rejects_count_subclasses_without_dispatch(
    mocker: Any, base: type[int]
) -> None:
    calls: list[str] = []

    def trap(*args: object) -> int:
        calls.append("numeric protocol")
        raise AssertionError("unexpected count coercion or comparison")

    subclass = type("Count", (base,), {"__int__": trap, "__ge__": trap, "__le__": trap})
    backend, _client, queue, sets, _storage = _mongo_backend(mocker)
    queue.count_documents.return_value = sets.count_documents.return_value = subclass(1)
    with pytest.raises(QueueError):
        backend.queue_len("jobs")
    with pytest.raises(BackendConnectionError):
        backend.set_len("seen")
    assert calls == []


def test_mongodb_length_operations_do_not_dispatch_hostile_replies(
    mocker: Any,
) -> None:
    backend, _client, queue, sets, _storage = _mongo_backend(mocker)
    queue_reply = _HostileReply()
    set_reply = _HostileReply()
    queue.count_documents.side_effect = lambda *_args, **_kwargs: queue_reply
    sets.count_documents.side_effect = lambda *_args, **_kwargs: set_reply

    with pytest.raises(QueueError):
        backend.queue_len("jobs")
    with pytest.raises(BackendConnectionError):
        backend.set_len("seen")

    assert queue_reply.calls == []
    assert set_reply.calls == []
    assert type(queue_reply).__name__ == "_HostileReply"


_INVALID_DELETE_RESULTS = [
    pytest.param(None, id="no-result"),
    pytest.param(SimpleNamespace(deleted_count=0), id="unverified-count"),
    pytest.param(DeleteResult({"n": 1}, acknowledged=False), id="unacknowledged"),
    # PyMongo's deleted_count defaults to zero when the response omits n.
    pytest.param(DeleteResult({"ok": 1.0}, acknowledged=True), id="missing-count"),
    *[
        pytest.param(DeleteResult({"n": count}, acknowledged=True), id=label)
        for label, count in (
            ("true", True),
            ("false", False),
            ("negative", -1),
            ("float", 1.0),
            ("string", "1"),
            ("null", None),
            ("overflow", 2**63),
        )
    ],
]


@pytest.mark.parametrize(
    "reply",
    [*_INVALID_DELETE_RESULTS, pytest.param(DeleteResult({"n": 2}, True), id="two")],
)
def test_mongodb_single_deletes_require_confirmed_zero_or_one(
    mocker: Any, reply: object
) -> None:
    backend, _client, _queue, sets, storage = _mongo_backend(mocker)
    sets.delete_one.return_value = storage.delete_one.return_value = reply

    with pytest.raises(BackendConnectionError) as removed:
        backend.remove("seen", b"item")
    assert str(removed.value) == mongo_module._MONGODB_SET_REMOVE_ERROR
    assert removed.value.backend_type == "mongodb"
    with pytest.raises(StorageError) as deleted:
        backend.delete("key")
    assert str(deleted.value) == mongo_module._MONGODB_STORAGE_DELETE_ERROR
    assert deleted.value.operation == "delete"
    assert deleted.value.key is None
    for error in (removed.value, deleted.value):
        assert error.__cause__ is None
        assert error.__context__ is None
    sets.delete_one.assert_called_once()
    storage.delete_one.assert_called_once()


@pytest.mark.parametrize("count", [0, 1, Int64(0), Int64(1)])
def test_mongodb_single_deletes_return_exact_booleans(mocker: Any, count: int) -> None:
    backend, _client, _queue, sets, storage = _mongo_backend(mocker)
    reply = DeleteResult({"n": count}, acknowledged=True)
    sets.delete_one.return_value = storage.delete_one.return_value = reply
    assert backend.remove("seen", b"item") is (count == 1)
    assert backend.delete("key") is (count == 1)


@pytest.mark.parametrize("reply", _INVALID_DELETE_RESULTS)
@pytest.mark.parametrize(
    ("method", "target", "error_type", "message"),
    [
        ("clear_queue", "jobs", QueueError, mongo_module._MONGODB_QUEUE_CLEAR_ERROR),
        (
            "clear_set",
            "seen",
            BackendConnectionError,
            mongo_module._MONGODB_SET_CLEAR_ERROR,
        ),
        (
            "clear_storage",
            "items:",
            StorageError,
            mongo_module._MONGODB_STORAGE_CLEAR_ERROR,
        ),
        (
            "clear_storage",
            None,
            StorageError,
            mongo_module._MONGODB_STORAGE_CLEAR_ERROR,
        ),
    ],
)
def test_mongodb_clears_require_a_confirmed_delete_count(
    mocker: Any,
    method: str,
    target: str | None,
    error_type: type[Exception],
    message: str,
    reply: object,
) -> None:
    backend, _client, queue, sets, storage = _mongo_backend(mocker)
    collection = {"clear_queue": queue, "clear_set": sets, "clear_storage": storage}[
        method
    ]
    collection.delete_many.return_value = reply

    with pytest.raises(error_type) as caught:
        getattr(backend, method)(target)

    collection.delete_many.assert_called_once()
    assert str(caught.value) == message
    assert caught.value.__cause__ is None
    assert caught.value.__context__ is None


@pytest.mark.parametrize("count", [0, 2, 100_001, Int64(2**32)])
def test_mongodb_clears_are_not_capped_by_the_length_query(
    mocker: Any, count: int
) -> None:
    backend, _client, queue, sets, storage = _mongo_backend(mocker)
    for collection in (queue, sets, storage):
        collection.delete_many.return_value = DeleteResult(
            {"n": count}, acknowledged=True
        )
    assert backend.clear_queue("jobs") is None
    assert backend.clear_set("seen") is None
    assert backend.clear_storage("items:") is None
    assert backend.clear_storage() is None


def test_mongodb_single_deletes_ignore_foreign_reply_hooks(mocker: Any) -> None:
    backend, _client, _queue, sets, storage = _mongo_backend(mocker)
    hostile = _HostileReply()
    raw = _HostileDict(n=hostile)
    for reply in (hostile, DeleteResult(raw, acknowledged=True)):
        sets.delete_one.side_effect = storage.delete_one.side_effect = (
            lambda *_args, value=reply, **_kwargs: value
        )
        with pytest.raises(BackendConnectionError):
            backend.remove("seen", b"item")
        with pytest.raises(StorageError):
            backend.delete("key")
    assert raw.calls == []
    assert hostile.calls == []


@pytest.mark.parametrize(
    "reply",
    [
        False,
        0,
        [],
        "present",
        SimpleNamespace(),
        {},
        {"item_hash": None},
        {"item_hash": 123},
        {"item_hash": ""},
        {"item_hash": True},
        {"item_hash": _HOSTILE},
        _HOSTILE,
    ],
    ids=[
        "false",
        "zero",
        "list",
        "string",
        "object",
        "empty-dict",
        "null-hash",
        "int-hash",
        "empty-hash",
        "bool-hash",
        "hostile-hash",
        "hostile-result",
    ],
)
def test_mongodb_contains_rejects_malformed_find_one_replies(
    mocker: Any, reply: object
) -> None:
    backend, _client, _queue, sets, _storage = _mongo_backend(mocker)
    reply, hostile = _resolve_hostile(reply)
    hostile_hash: _HostileReply | None = None
    if type(reply) is dict and reply.get("item_hash") == _HOSTILE:
        hostile_hash = _HostileReply()
        reply = {"item_hash": hostile_hash}
    sets.find_one.side_effect = lambda *_args, **_kwargs: reply

    with pytest.raises(BackendConnectionError) as exc_info:
        backend.contains("seen", b"item")

    error = exc_info.value
    assert str(error) == mongo_module._MONGODB_SET_CONTAINS_ERROR
    assert error.backend_type == "mongodb"
    assert error.__cause__ is None
    assert error.__context__ is None
    if hostile is not None:
        assert hostile.calls == []
    if hostile_hash is not None:
        assert hostile_hash.calls == []


@pytest.mark.parametrize(("name", "item"), [("Seen", b"item"), ("seen", b"other")])
def test_mongodb_contains_rejects_mismatched_member(mocker, name, item):
    backend, _client, _queue, sets, _storage = _mongo_backend(mocker)
    sets.find_one.return_value = {"set_name": name, "item_hash": _hash_item(item)}
    with pytest.raises(
        BackendConnectionError, match="MongoDB set membership check failed"
    ):
        backend.contains("seen", b"item")


def test_mongodb_contains_accepts_present_document_and_absent_none(
    mocker: Any,
) -> None:
    backend, _client, _queue, sets, _storage = _mongo_backend(mocker)
    sets.find_one.return_value = {"set_name": "seen", "item_hash": _hash_item(b"item")}
    assert backend.contains("seen", b"item") is True
    sets.find_one.return_value = None
    assert backend.contains("seen", b"item") is False


@pytest.mark.parametrize(
    "reply",
    [False, 0, [], "document", SimpleNamespace(), _HOSTILE],
    ids=["false", "zero", "list", "string", "object", "hostile"],
)
def test_mongodb_retrieve_rejects_malformed_find_one_results(
    mocker: Any, reply: object
) -> None:
    backend, _client, _queue, _sets, storage = _mongo_backend(mocker)
    reply, hostile = _resolve_hostile(reply)
    storage.find_one.side_effect = lambda *_args, **_kwargs: reply

    with pytest.raises(StorageError) as exc_info:
        backend.retrieve("key")

    error = exc_info.value
    assert str(error) == mongo_module._MONGODB_STORAGE_RETRIEVE_ERROR
    assert error.operation == "retrieve"
    assert error.key is None
    assert error.__cause__ is None
    assert error.__context__ is None
    if hostile is not None:
        assert hostile.calls == []


@pytest.mark.parametrize(
    "reply",
    [False, 0, [], "document", SimpleNamespace(), _HOSTILE],
    ids=["false", "zero", "list", "string", "object", "hostile"],
)
def test_mongodb_exists_rejects_malformed_find_one_results(
    mocker: Any, reply: object
) -> None:
    backend, _client, _queue, _sets, storage = _mongo_backend(mocker)
    reply, hostile = _resolve_hostile(reply)
    storage.find_one.side_effect = lambda *_args, **_kwargs: reply

    with pytest.raises(StorageError) as exc_info:
        backend.exists("key")

    error = exc_info.value
    assert str(error) == mongo_module._MONGODB_STORAGE_EXISTS_ERROR
    assert error.operation == "exists"
    assert error.key is None
    assert error.__cause__ is None
    assert error.__context__ is None
    if hostile is not None:
        assert hostile.calls == []


@pytest.mark.parametrize(
    "reply",
    [False, 0, [], "document", SimpleNamespace(), _HOSTILE],
    ids=["false", "zero", "list", "string", "object", "hostile"],
)
def test_mongodb_ttl_rejects_malformed_find_one_results(
    mocker: Any, reply: object
) -> None:
    backend, _client, _queue, _sets, storage = _mongo_backend(mocker)
    reply, hostile = _resolve_hostile(reply)
    storage.find_one.side_effect = lambda *_args, **_kwargs: reply

    with pytest.raises(StorageError) as exc_info:
        backend.ttl("key")

    error = exc_info.value
    assert str(error) == mongo_module._MONGODB_STORAGE_TTL_ERROR
    assert error.operation == "ttl"
    assert error.key is None
    assert error.__cause__ is None
    assert error.__context__ is None
    if hostile is not None:
        assert hostile.calls == []


@pytest.mark.parametrize(
    "expire_at",
    ["tomorrow", 123, True, object(), _HOSTILE],
    ids=["string", "int", "bool", "object", "hostile"],
)
def test_mongodb_storage_ttl_handles_malformed_expiry_without_raw_exception(
    mocker: Any, expire_at: object
) -> None:
    backend, _client, _queue, _sets, storage = _mongo_backend(mocker)
    expire_at, hostile = _resolve_hostile(expire_at)
    storage.find_one.side_effect = lambda *_args, **_kwargs: {
        "key": "key",
        "expireAt": expire_at,
    }

    with pytest.raises(StorageError) as exc_info:
        backend.ttl("key")
    assert str(exc_info.value) == mongo_module._MONGODB_STORAGE_TTL_ERROR
    assert exc_info.value.operation == "ttl"
    if hostile is not None:
        assert hostile.calls == []


def test_mongodb_storage_ttl_accepts_future_and_permanent_values(
    mocker: Any,
) -> None:
    backend, _client, _queue, _sets, storage = _mongo_backend(mocker)
    future = datetime.now(tz=UTC) + timedelta(seconds=120)
    storage.find_one.side_effect = lambda *_args, **_kwargs: {
        "key": "key",
        "expireAt": future,
    }
    assert 100 <= backend.ttl("key") <= 120
    storage.find_one.side_effect = lambda *_args, **_kwargs: {"key": "key"}
    assert backend.ttl("key") is None


def test_mongodb_pop_reply_validation_avoids_hostile_protocol_dispatch(
    mocker: Any,
) -> None:
    valid_result = {
        "queue_name": "jobs",
        "item": b"payload",
        "priority": 0,
        "created_at": datetime.now(tz=UTC),
    }
    for kind in ("hostile-result", "valid", "hostile-dict-subclass"):
        backend, _client, queue, _sets, _storage = _mongo_backend(mocker)
        if kind == "hostile-result":
            result: object = _HostileReply()
        elif kind == "valid":
            result = valid_result
        else:
            result = _HostileDict(valid_result)
        queue.find_one_and_delete.side_effect = lambda *_args, _r=result, **_kwargs: _r

        if kind == "hostile-result":
            with pytest.raises(QueueError) as exc_info:
                backend.pop("jobs")
            assert str(exc_info.value) == mongo_module._MONGODB_QUEUE_POP_ERROR
            assert exc_info.value.operation == "pop"
            assert type(result) is _HostileReply
            assert result.calls == []
        else:
            assert backend.pop("jobs") == b"payload"
            if type(result) is _HostileDict:
                assert result.calls == []


@pytest.mark.parametrize(
    "payload",
    [
        SimpleNamespace(),
        {"payload": "x"},
    ],
    ids=["object", "dict"],
)
def test_mongodb_pop_rejects_non_mapping_queue_results(
    mocker: Any, payload: object
) -> None:
    backend, _client, queue, _sets, _storage = _mongo_backend(mocker)
    queue.find_one_and_delete.side_effect = lambda *_args, **_kwargs: payload

    with pytest.raises(QueueError) as exc_info:
        backend.pop("jobs")
    assert str(exc_info.value) == mongo_module._MONGODB_QUEUE_POP_ERROR
    assert exc_info.value.operation == "pop"


@pytest.mark.parametrize(
    "priority",
    [True, False, float("nan"), float("inf"), "1", None, object(), _HOSTILE],
    ids=[
        "true",
        "false",
        "nan",
        "inf",
        "string",
        "none",
        "object",
        "hostile",
    ],
)
def test_mongodb_queue_result_validator_rejects_bad_priority(
    priority: object,
) -> None:
    priority, hostile = _resolve_hostile(priority)
    result = {
        "queue_name": "jobs",
        "item": b"payload",
        "priority": priority,
        "created_at": datetime.now(tz=UTC),
    }
    assert _queue_result_payload(result, "jobs") is None
    if hostile is not None:
        assert hostile.calls == []


def test_mongodb_queue_result_priority_subclasses_avoid_python_hooks() -> None:
    class _HostileFloat(float):
        def __float__(self) -> float:
            raise AssertionError("priority float hook invoked")

    class _HostileIntPriority(int):
        def __int__(self) -> int:
            raise AssertionError("priority int hook invoked")

        def __float__(self) -> float:
            raise AssertionError("priority float-conversion hook invoked")

        def __lt__(self, other: object) -> bool:
            del other
            raise AssertionError("priority comparison hook invoked")

    class _HostileDate(datetime):
        @property
        def tzinfo(self) -> Any:
            raise AssertionError("date tzinfo hook invoked")

        def replace(self, *args: object, **kwargs: object) -> Any:
            del args, kwargs
            raise AssertionError("date replace hook invoked")

    base = {
        "queue_name": "jobs",
        "item": b"payload",
        "created_at": datetime.now(tz=UTC),
    }
    hostile_float = _HostileFloat(1.5)
    assert (
        _queue_result_payload({**base, "priority": hostile_float}, "jobs") == b"payload"
    )
    hostile_int = _HostileIntPriority(2)
    assert (
        _queue_result_payload({**base, "priority": hostile_int}, "jobs") == b"payload"
    )
    assert (
        _queue_result_payload(
            {**base, "priority": 1.5, "created_at": _HostileDate(2026, 1, 1)}, "jobs"
        )
        is None
    )


def test_mongodb_storage_ttl_rejects_datetime_subclass_without_hooks(
    mocker: Any,
) -> None:
    class _HostileDate(datetime):
        @property
        def tzinfo(self) -> Any:
            raise AssertionError("tzinfo hook invoked")

    backend, _client, _queue, _sets, storage = _mongo_backend(mocker)
    storage.find_one.side_effect = lambda *_args, **_kwargs: {
        "key": "key",
        "expireAt": _HostileDate(2030, 1, 1),
    }

    with pytest.raises(StorageError) as exc_info:
        backend.ttl("key")
    assert str(exc_info.value) == mongo_module._MONGODB_STORAGE_TTL_ERROR


def test_mongodb_queue_result_validator_accepts_bson_binary_and_safe_dict() -> None:
    from bson.binary import Binary
    from bson.decimal128 import Decimal128

    result = {
        "queue_name": "jobs",
        "item": Binary(b"payload", subtype=128),
        "priority": Decimal128("1.5"),
        "created_at": datetime.now(tz=UTC),
    }
    assert _queue_result_payload(_HostileDict(result), "jobs") == b"payload"
    assert _coerce_bytes_like(Binary(b"payload", subtype=128)) == b"payload"
    assert _mapping_get(_HostileDict(result), "queue_name") == "jobs"


class _HostileInt(int):
    def __lt__(self, other: object) -> bool:
        del other
        raise AssertionError("hostile int comparison invoked")

    def __le__(self, other: object) -> bool:
        del other
        raise AssertionError("hostile int comparison invoked")

    def __eq__(self, other: object) -> bool:
        del other
        raise AssertionError("hostile int equality invoked")

    __hash__ = int.__hash__


class _HostileMode:
    @property
    def __class__(self) -> type[object]:  # type: ignore[override]
        raise AssertionError("hostile mode class hook invoked")


def test_mongodb_snapshot_validation_rejects_hostile_int_and_mode(
    mocker: Any,
) -> None:
    backend, _client, _queue, _sets, _storage = _mongo_backend(mocker)
    with pytest.raises(Exception) as exc_info:
        MongoDBBackend._validated_snapshot_int(_HostileInt(1), "max_pool_size", 1)
    assert type(exc_info.value) is not AssertionError

    # Injecting a hostile mode into mutable settings must be rejected without
    # dispatching the object's __class__ protocol.
    backend.config.__dict__["mode"] = _HostileMode()
    with pytest.raises(Exception) as mode_error:
        backend._capture_connection_snapshot()
    assert type(mode_error.value) is not AssertionError


def test_mongodb_ping_response_normalization(mocker: Any) -> None:
    backend, client, _queue, _sets, _storage = _mongo_backend(mocker)
    client.admin.command.side_effect = lambda *_args, **_kwargs: None
    assert backend.is_connected() is False

    client.admin.command.side_effect = lambda *_args, **_kwargs: {"ok": 1}
    assert backend.is_connected() is True
    client.admin.command.side_effect = lambda *_args, **_kwargs: {"ok": 0}
    assert backend.is_connected() is False
    client.admin.command.side_effect = lambda *_args, **_kwargs: {"ok": True}
    assert backend.is_connected() is False
    client.admin.command.side_effect = lambda *_args, **_kwargs: None
    assert backend.is_connected() is False
    client.admin.command.side_effect = lambda *_args, **_kwargs: False
    assert backend.is_connected() is False
    client.admin.command.side_effect = lambda *_args, **_kwargs: True
    assert backend.is_connected() is True
    client.admin.command.side_effect = lambda *_args, **_kwargs: 1
    assert backend.is_connected() is True
    client.admin.command.side_effect = lambda *_args, **_kwargs: 0
    assert backend.is_connected() is False
    client.admin.command.side_effect = lambda *_args, **_kwargs: float("nan")
    assert backend.is_connected() is False
    client.admin.command.side_effect = lambda *_args, **_kwargs: _HostileReply()
    assert backend.is_connected() is False


def test_mongodb_disconnect_closes_fallback_legacy_client(mocker: Any) -> None:
    backend = MongoDBBackend(MongoDBSettings())
    client = mocker.MagicMock(name="legacy-mongo-client")
    backend._client = client
    backend._generation = SimpleNamespace(client=None)

    backend.disconnect()

    client.close.assert_called_once_with()
    assert backend._client is None


def test_mongodb_remove_waits_for_reply_processing_lease_before_close(
    mocker: Any,
) -> None:
    backend, client, _queue, sets, _storage = _mongo_backend(mocker)
    entered = threading.Event()
    release = threading.Event()
    closed = threading.Event()

    def blocking_reply(_result: DeleteResult) -> dict[str, int]:
        entered.set()
        assert release.wait(5.0)
        return {"n": 1}

    mocker.patch.object(DeleteResult, "raw_result", property(blocking_reply))
    sets.delete_one.return_value = DeleteResult({"n": 1}, acknowledged=True)
    client.close.side_effect = lambda: closed.set()

    failures: list[BaseException] = []

    def _remove() -> None:
        try:
            assert backend.remove("seen", b"item") is True
        except BaseException as exc:  # pragma: no cover - diagnostic path
            failures.append(exc)

    operation = threading.Thread(target=_remove)
    operation.start()
    assert entered.wait(5.0)

    disconnecting = threading.Thread(target=backend.disconnect)
    disconnecting.start()
    assert not closed.wait(0.2)
    release.set()
    operation.join(5.0)
    disconnecting.join(5.0)

    assert not failures
    assert closed.is_set()
    client.close.assert_called_once_with()


# ---------------------------------------------------------------------------
# Elasticsearch: hostile replies, malformed validators, and shard accounting
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "validator",
    [
        lambda value: _validate_shards(value, require_success=True),
        lambda value: _validate_shards(value, require_success=False),
        _validate_refresh_response,
        lambda value: _validate_index_create_response(value, expected_index="idx"),
        lambda value: _validate_index_response(
            value,
            frozenset({"created"}),
            expected_index="idx",
            expected_id="doc",
        ),
        lambda value: _validate_delete_response(
            value, expected_index="idx", expected_id="doc"
        ),
        _validate_search_response,
        _validate_count_response,
        _validate_delete_by_query_response,
    ],
)
def test_es_validators_reject_hostile_replies_without_protocol_dispatch(
    validator: Callable[[object], object],
) -> None:
    hostile = _HostileReply()
    with pytest.raises(_ElasticSearchResponseError):
        validator(hostile)
    assert hostile.calls == []
    assert type(hostile).__name__ == "_HostileReply"


def test_es_helpers_reject_hostile_replies_without_protocol_dispatch() -> None:
    hostile = _HostileReply()
    with pytest.raises(_ElasticSearchResponseError):
        es_module._response_mapping(hostile)
    assert hostile.calls == []

    hostile = _HostileReply()
    assert _index_mapping_properties(hostile, "idx") is None
    assert hostile.calls == []

    hostile = _HostileReply()
    assert _api_error_has_type(hostile, "resource_already_exists_exception") is False
    assert hostile.calls == []

    hostile = _HostileReply()
    with pytest.raises(QueueError):
        _decode_queue_hit(hostile)
    assert hostile.calls == []

    hostile = _HostileReply()
    drifted = _mapping_drift_fields(
        hostile,
        es_module._ELASTICSEARCH_QUEUE_INDEX_MAPPING["properties"],
    )
    assert set(drifted) == {"queue_name", "priority", "created_at"}
    assert hostile.calls == []


def test_es_helper_rejects_nested_hostile_mapping_values() -> None:
    hostile = _HostileReply()
    response = {
        "timed_out": False,
        "_shards": {"total": 1, "successful": 1, "failed": 0},
        "hits": {
            "total": {"value": 1, "relation": "eq"},
            "hits": hostile,
        },
    }
    with pytest.raises(_ElasticSearchResponseError):
        _validate_search_response(response)
    assert hostile.calls == []

    hostile = _HostileReply()
    with pytest.raises(_ElasticSearchResponseError):
        _validate_shards({"_shards": hostile}, require_success=False)
    assert hostile.calls == []


@pytest.mark.parametrize(
    "shards",
    [
        {"total": 0, "successful": 0, "failed": 0},
        {"total": 0, "successful": 0, "failed": 0, "skipped": 0},
        {"total": True, "successful": True, "failed": 0},
        {"total": 1, "successful": 1, "failed": 0, "skipped": 2},
        {"total": 1, "successful": 1, "failed": 0, "failures": ["detail"]},
        {"total": 1, "successful": 1, "failed": 0, "failures": "detail"},
    ],
    ids=[
        "zero-total",
        "zero-total-with-skipped",
        "bool-total",
        "skipped-over-successful",
        "failure-detail-list",
        "failure-detail-string",
    ],
)
def test_es_shard_validation_rejects_zero_total_and_malformed_accounting(
    shards: dict[str, Any],
) -> None:
    with pytest.raises(_ElasticSearchResponseError):
        _validate_shards(
            {"timed_out": False, "_shards": shards, "hits": {}},
            require_success=False,
        )
    with pytest.raises(_ElasticSearchResponseError):
        _validate_shards({"_shards": shards}, require_success=True)


def test_es_read_validation_rejects_zero_shard_hub(mocker: Any) -> None:
    backend, client = _es_backend(mocker)
    zero_search = _search_response([])
    zero_search["_shards"] = {"total": 0, "successful": 0, "failed": 0}
    zero_count = _count_response(0)
    zero_count["_shards"] = {"total": 0, "successful": 0, "failed": 0}

    client.search.return_value = zero_search
    with pytest.raises(QueueError) as exc_info:
        backend.pop("jobs")
    assert str(exc_info.value) == es_module._ELASTICSEARCH_QUEUE_POP_ERROR
    assert exc_info.value.operation == "pop"
    client.delete.assert_not_called()

    client.count.return_value = zero_count
    with pytest.raises(QueueError) as queue_error:
        backend.queue_len("jobs")
    assert str(queue_error.value) == es_module._ELASTICSEARCH_QUEUE_LENGTH_ERROR
    with pytest.raises(BackendConnectionError) as set_error:
        backend.set_len("seen")
    assert str(set_error.value) == es_module._ELASTICSEARCH_SET_LENGTH_ERROR


def test_es_counts_reject_bool_and_negative_values() -> None:
    for count in (True, False, -1, 1.0, "1", None):
        with pytest.raises(_ElasticSearchResponseError):
            _validate_count_response(_count_response(count))


def test_es_mutation_and_delete_validators_reject_malformed_result_types() -> None:
    base = {
        "_index": "idx",
        "_id": "doc",
        "_shards": dict(_MUTATION_SHARDS),
    }
    for result in (None, True, 1, "updated", "not_found", ""):
        with pytest.raises(_ElasticSearchResponseError):
            _validate_index_response(
                {**base, "result": result},
                frozenset({"created"}),
                expected_index="idx",
                expected_id="doc",
            )
    for result in (None, True, 1, "created", "updated", "", "deleted_extra"):
        with pytest.raises(_ElasticSearchResponseError):
            _validate_delete_response(
                {**base, "result": result},
                expected_index="idx",
                expected_id="doc",
            )
    assert (
        _validate_delete_response(
            {**base, "result": "deleted"},
            expected_index="idx",
            expected_id="doc",
        )
        is True
    )
    assert (
        _validate_delete_response(
            {**base, "result": "not_found"},
            expected_index="idx",
            expected_id="doc",
        )
        is False
    )


def test_es_mutation_validator_rejects_hostile_result_field() -> None:
    hostile = _HostileReply()
    with pytest.raises(_ElasticSearchResponseError):
        _validate_index_response(
            {
                "_index": "idx",
                "_id": "doc",
                "result": hostile,
                "_shards": dict(_MUTATION_SHARDS),
            },
            frozenset({"created"}),
            expected_index="idx",
            expected_id="doc",
        )
    assert hostile.calls == []


def test_es_delete_by_query_validator_rejects_hostile_optional_fields() -> None:
    for field in (
        "timed_out",
        "failures",
        "total",
        "deleted",
        "version_conflicts",
        "took",
        "retries",
        "requests_per_second",
        "task",
    ):
        hostile = _HostileReply()
        response = dict(_DELETE_BY_QUERY_RESPONSE)
        response[field] = hostile
        with pytest.raises(_ElasticSearchResponseError):
            _validate_delete_by_query_response(response)
        assert hostile.calls == []


def test_es_delete_by_query_validator_rejects_malformed_documented_counters() -> None:
    base = dict(_DELETE_BY_QUERY_RESPONSE)
    bad_updates = [
        {"total": -1},
        {"deleted": -1},
        {"deleted": 0},
        {"version_conflicts": 1},
        {"retries": {"bulk": -1, "search": 0}},
        {"retries": {"bulk": 0}},
        {"requests_per_second": 0},
        {"requests_per_second": True},
        {"requests_per_second": float("nan")},
        {"task": ""},
        {"task": 1},
    ]
    for update in bad_updates:
        with pytest.raises(_ElasticSearchResponseError):
            _validate_delete_by_query_response({**base, **update})

    # Huge JSON integers are valid finite numbers; validating them must not
    # convert to float and leak a raw OverflowError past the response boundary.
    _validate_delete_by_query_response({**base, "requests_per_second": 10**400})


def test_es_mapping_drift_fields_reports_missing_priority_and_created_at() -> None:
    expected = es_module._ELASTICSEARCH_QUEUE_INDEX_MAPPING["properties"]
    properties = {"queue_name": es_module._logical_name_field_mapping()}
    assert _mapping_drift_fields(properties, expected) == ["priority", "created_at"]


def test_es_mapping_drift_fields_validates_keyword_ignore_above() -> None:
    expected = es_module._ELASTICSEARCH_QUEUE_INDEX_MAPPING["properties"]
    for ignore_above, drifted in (
        (256, False),
        (1024, False),
        (255, True),
        (True, True),
        (256.0, True),
        ("256", True),
    ):
        properties = {
            "queue_name": {
                "type": "text",
                "fields": {
                    "keyword": {"type": "keyword", "ignore_above": ignore_above}
                },
            },
            "priority": {"type": "float"},
            "created_at": {"type": "date"},
        }
        fields = _mapping_drift_fields(properties, expected)
        assert ("queue_name" in fields) is drifted


def test_es_mapping_drift_probe_hostile_response_cannot_fail_startup(
    mocker: Any,
) -> None:
    backend, client = _es_backend(mocker)
    client.indices.create.side_effect = _structured_request_error(
        {"error": {"type": "resource_already_exists_exception"}}
    )
    client.indices.get_mapping.side_effect = lambda **_kwargs: _HostileReply()
    warning = mocker.patch("scrapy_extension.backends.elasticsearch.logger.warning")

    backend._ensure_indices(client=client)

    assert client.indices.create.call_count == 3
    client.indices.get_mapping.assert_called()
    warning.assert_not_called()


class _ExplodingBody:
    @property
    def body(self) -> Any:
        raise AssertionError("body probe exploded")

    def __bool__(self) -> bool:
        raise AssertionError("bool probe exploded")


def test_es_mapping_drift_probe_exploding_body_is_ignored(mocker: Any) -> None:
    backend, client = _es_backend(mocker)
    client.indices.create.side_effect = _structured_request_error(
        {"error": {"type": "resource_already_exists_exception"}}
    )
    client.indices.get_mapping.side_effect = lambda **_kwargs: _ExplodingBody()
    warning = mocker.patch("scrapy_extension.backends.elasticsearch.logger.warning")

    backend._ensure_indices(client=client)

    assert client.indices.create.call_count == 3
    warning.assert_not_called()


@pytest.mark.parametrize(
    ("reply", "expected"),
    [
        (True, True),
        (False, False),
        (None, False),
        (0, False),
        (1, True),
        (-1, True),
        (0.0, False),
        (1.0, True),
        (float("nan"), False),
        (float("inf"), False),
        ("", False),
        ("ok", False),
        (b"ok", False),
        ([], False),
        ([1], False),
        ({}, False),
        ({"x": 1}, False),
    ],
)
def test_es_health_bool_normalization(reply: object, expected: bool) -> None:
    assert es_module._coerce_health_bool(reply) is expected


def test_es_health_bool_rejects_hostile_reply_without_protocol_dispatch() -> None:
    hostile = _HostileReply()
    assert es_module._coerce_health_bool(hostile) is False
    assert hostile.calls == []


def test_es_connect_rejects_hostile_ping_reply_without_protocol_dispatch(
    mocker: Any,
) -> None:
    candidate = mocker.MagicMock(name="es-candidate")
    hostile = _HostileReply()
    candidate.ping.side_effect = lambda *_args, **_kwargs: hostile
    candidate.options.return_value = candidate
    candidate.transport = object()
    mocker.patch(
        "scrapy_extension.backends.elasticsearch.Elasticsearch", return_value=candidate
    )
    backend = ElasticSearchBackend(ElasticSearchSettings())

    with pytest.raises(BackendConnectionError) as exc_info:
        backend.connect()

    assert str(exc_info.value) == "Failed to connect to Elasticsearch."
    assert hostile.calls == []
    candidate.close.assert_called_once_with()
    assert backend._client is None


def test_es_is_connected_normalizes_hostile_and_malformed_ping_replies(
    mocker: Any,
) -> None:
    backend, client = _es_backend(mocker)

    hostile = _HostileReply()
    client.ping.side_effect = lambda *_args, **_kwargs: hostile
    assert backend.is_connected() is False
    assert hostile.calls == []

    client.ping.side_effect = lambda *_args, **_kwargs: None
    assert backend.is_connected() is False
    client.ping.side_effect = lambda *_args, **_kwargs: 1
    assert backend.is_connected() is True
    client.ping.side_effect = lambda *_args, **_kwargs: 0
    assert backend.is_connected() is False


def test_es_contains_normalizes_bool_head_status_and_body(mocker: Any) -> None:
    backend, client = _es_backend(mocker)
    cases = [
        (True, True),
        (False, False),
        (SimpleNamespace(meta=SimpleNamespace(status=200)), True),
        (SimpleNamespace(meta=SimpleNamespace(status=404)), False),
        (SimpleNamespace(body=True), True),
        (SimpleNamespace(body=False), False),
    ]
    for response, expected in cases:
        client.exists.side_effect = lambda *_args, _response=response, **_kwargs: (
            _response
        )
        assert backend.contains("seen", b"item") is expected


@pytest.mark.parametrize(
    "response",
    [
        None,
        0,
        1,
        "yes",
        [],
        {},
        SimpleNamespace(),
        SimpleNamespace(meta=SimpleNamespace(status=True)),
        SimpleNamespace(meta=SimpleNamespace(status="200")),
        SimpleNamespace(body=1),
        SimpleNamespace(body=[1]),
        SimpleNamespace(body="true"),
    ],
    ids=[
        "none",
        "zero",
        "one",
        "string",
        "list",
        "dict",
        "empty-object",
        "bool-status",
        "string-status",
        "int-body",
        "list-body",
        "string-body",
    ],
)
def test_es_contains_rejects_malformed_exists_replies(
    mocker: Any, response: object
) -> None:
    backend, client = _es_backend(mocker)
    client.exists.side_effect = lambda *_args, **_kwargs: response

    with pytest.raises(BackendConnectionError) as exc_info:
        backend.contains("seen", b"item")

    error = exc_info.value
    assert str(error) == es_module._ELASTICSEARCH_SET_CONTAINS_ERROR
    assert error.backend_type == "elasticsearch"
    assert error.__cause__ is None
    assert error.__context__ is None


def test_es_contains_hostile_reply_does_not_dispatch_protocols(mocker: Any) -> None:
    backend, client = _es_backend(mocker)
    hostile = _HostileReply()
    client.exists.side_effect = lambda *_args, **_kwargs: hostile

    with pytest.raises(BackendConnectionError) as exc_info:
        backend.contains("seen", b"item")

    assert str(exc_info.value) == es_module._ELASTICSEARCH_SET_CONTAINS_ERROR
    assert hostile.calls == []


def test_es_contains_head_status_short_circuits_hostile_body() -> None:
    hostile = _HostileReply()
    response = SimpleNamespace(meta=SimpleNamespace(status=200), body=hostile)
    assert _normalize_exists_response(response) is True
    assert hostile.calls == []


def test_es_zero_shard_delete_by_query_is_not_shard_accounted() -> None:
    response = {
        **_DELETE_BY_QUERY_RESPONSE,
        "_shards": {"total": 0, "successful": 0, "failed": 0},
    }
    # delete-by-query validates its documented counters, not _shards; the
    # counters still prove the synchronous outcome.
    _validate_delete_by_query_response(response)


def test_es_pop_rejects_negative_or_nonint_document_versions(
    mocker: Any,
) -> None:
    bad_versions = [
        {"seq_no": -1},
        {"seq_no": True},
        {"seq_no": 1.0},
        {"seq_no": "7"},
        {"seq_no": None},
        {"primary_term": -1},
        {"primary_term": True},
        {"primary_term": 2.0},
        {"primary_term": "2"},
        {"primary_term": None},
    ]
    for overrides in bad_versions:
        backend, client = _es_backend(mocker)
        client.search.return_value = _search_response([_queue_hit(**overrides)])
        with pytest.raises(QueueError) as exc_info:
            backend.pop("jobs")
        assert str(exc_info.value) == es_module._ELASTICSEARCH_QUEUE_POP_ERROR
        assert exc_info.value.operation == "pop"
        client.delete.assert_not_called()


def test_es_pop_rejects_missing_or_nonstring_document_id(mocker: Any) -> None:
    for document_id in (None, "", 123, True, _HostileReply()):
        backend, client = _es_backend(mocker)
        hit = _queue_hit(document_id=document_id)
        client.search.return_value = _search_response([hit])
        with pytest.raises(QueueError):
            backend.pop("jobs")
        client.delete.assert_not_called()
        if type(document_id) is _HostileReply:
            assert document_id.calls == []


def test_es_pop_rejects_source_queue_name_mismatch_without_deleting(
    mocker: Any,
) -> None:
    for queue_name in ("other", 123, None):
        if queue_name is None:
            # Absent queue_name is accepted for legacy hits; only present values
            # are compared. Use a missing key for the legacy case.
            backend, client = _es_backend(mocker)
            hit = _queue_hit(queue_name=None)
            client.search.return_value = _search_response([hit])
            assert backend.pop("jobs") == b"payload"
            client.delete.assert_called_once()
            continue
        backend, client = _es_backend(mocker)
        hit = _queue_hit(queue_name=queue_name)
        client.search.return_value = _search_response([hit])
        with pytest.raises(QueueError) as exc_info:
            backend.pop("jobs")
        assert str(exc_info.value) == es_module._ELASTICSEARCH_QUEUE_POP_ERROR
        client.delete.assert_not_called()


def test_es_pop_queues_dequeue_with_optimistic_lock_fields(mocker: Any) -> None:
    backend, client = _es_backend(mocker)
    hit = _queue_hit(seq_no=11, primary_term=3)
    client.search.return_value = _search_response([hit])

    assert backend.pop("jobs") == b"payload"

    client.search.assert_called_once()
    search_kwargs = client.search.call_args.kwargs
    assert search_kwargs["seq_no_primary_term"] is True
    client.delete.assert_called_once()
    delete_kwargs = client.delete.call_args.kwargs
    assert delete_kwargs["if_seq_no"] == 11
    assert delete_kwargs["if_primary_term"] == 3


def test_es_pop_not_found_delete_result_retries_search(mocker: Any) -> None:
    backend, client = _es_backend(mocker)
    hit = _queue_hit(document_id="doc-1")
    client.search.side_effect = [
        _search_response([hit]),
        _search_response([]),
    ]
    client.delete.side_effect = lambda **kwargs: {
        "_index": kwargs["index"],
        "_id": kwargs["id"],
        "result": "not_found",
        "_shards": dict(_MUTATION_SHARDS),
    }

    assert backend.pop("jobs") is None
    assert client.search.call_count == 2
    client.delete.assert_called_once()


def test_es_pop_not_found_delete_then_success_returns_item(mocker: Any) -> None:
    backend, client = _es_backend(mocker)
    hit = _queue_hit(document_id="doc-1")
    client.search.side_effect = [
        _search_response([hit]),
        _search_response([hit]),
        _search_response([hit]),
    ]
    not_found = {
        "_index": "scrapy_queue",
        "_id": "doc-1",
        "result": "not_found",
        "_shards": dict(_MUTATION_SHARDS),
    }
    deleted = {
        "_index": "scrapy_queue",
        "_id": "doc-1",
        "result": "deleted",
        "_shards": dict(_MUTATION_SHARDS),
    }
    client.delete.side_effect = [not_found, not_found, deleted]

    assert backend.pop("jobs") == b"payload"
    assert client.search.call_count == 3
    assert client.delete.call_count == 3


def test_es_pop_quarantine_not_found_result_continues_to_next_item(
    mocker: Any,
) -> None:
    backend, client = _es_backend(mocker)
    corrupt = _queue_hit(document_id="bad-doc", item="not-base64!@#")
    good = _queue_hit(document_id="good-doc")
    client.search.side_effect = [
        _search_response([corrupt]),
        _search_response([good]),
    ]
    client.delete.side_effect = lambda **kwargs: {
        "_index": kwargs["index"],
        "_id": kwargs["id"],
        "result": "not_found" if kwargs["id"] == "bad-doc" else "deleted",
        "_shards": dict(_MUTATION_SHARDS),
    }

    assert backend.pop("jobs") == b"payload"
    assert client.search.call_count == 2
    assert client.delete.call_count == 2


def test_es_pop_corrupt_item_is_quarantined_and_next_item_returned(
    mocker: Any,
) -> None:
    backend, client = _es_backend(mocker)
    corrupt = _queue_hit(document_id="bad-doc", item=None)
    good = _queue_hit(document_id="good-doc")
    client.search.side_effect = [
        _search_response([corrupt]),
        _search_response([good]),
    ]

    assert backend.pop("jobs") == b"payload"
    assert client.delete.call_count == 2
    first_delete = client.delete.call_args_list[0].kwargs
    assert first_delete["id"] == "bad-doc"
    second_delete = client.delete.call_args_list[1].kwargs
    assert second_delete["id"] == "good-doc"


def test_es_pop_hostile_source_item_is_quarantined_without_protocol_dispatch(
    mocker: Any,
) -> None:
    backend, client = _es_backend(mocker)
    hostile_item = _HostileReply()
    hit = _queue_hit(document_id="doc-1", item=hostile_item)
    client.search.side_effect = [
        _search_response([hit]),
        _search_response([]),
    ]

    assert backend.pop("jobs") is None
    client.delete.assert_called_once()
    assert hostile_item.calls == []


def test_es_storage_reads_reject_hostile_get_replies(mocker: Any) -> None:
    cases = [
        ("retrieve", es_module._ELASTICSEARCH_STORAGE_RETRIEVE_ERROR),
        ("exists", es_module._ELASTICSEARCH_STORAGE_EXISTS_ERROR),
        ("ttl", es_module._ELASTICSEARCH_STORAGE_TTL_ERROR),
    ]
    for method_name, expected_message in cases:
        backend, client = _es_backend(mocker)
        hostile = _HostileReply()
        client.get.side_effect = lambda *_args, _hostile=hostile, **_kwargs: _hostile
        operation = getattr(backend, method_name)

        with pytest.raises(StorageError) as exc_info:
            operation("key")

        error = exc_info.value
        assert str(error) == expected_message
        assert error.operation == method_name
        assert error.key is None
        assert error.__cause__ is None
        assert error.__context__ is None
        assert hostile.calls == []
        client.delete.assert_not_called()


def test_es_retrieve_with_hostile_response_body_is_redacted(mocker: Any) -> None:
    backend, client = _es_backend(mocker)
    hostile = _HostileReply()
    client.get.side_effect = lambda *_args, **_kwargs: SimpleNamespace(body=hostile)

    with pytest.raises(StorageError) as exc_info:
        backend.retrieve("key")

    error = exc_info.value
    assert str(error) == es_module._ELASTICSEARCH_STORAGE_RETRIEVE_ERROR
    assert error.operation == "retrieve"
    assert error.key is None
    assert error.__cause__ is None
    assert error.__context__ is None
    assert hostile.calls == []


@pytest.mark.parametrize(
    "response",
    [
        {"_source": None},
        {"_source": []},
        {"_source": "payload"},
        {"_source": SimpleNamespace()},
        {"_source": _HOSTILE},
        {"_source": 123},
        {},
    ],
    ids=[
        "null-source",
        "list-source",
        "string-source",
        "object-source",
        "hostile-source",
        "int-source",
        "missing-source",
    ],
)
def test_es_storage_source_rejects_non_mapping_sources(response: object) -> None:
    hostile_source: _HostileReply | None = None
    if type(response) is dict and response.get("_source") == _HOSTILE:
        hostile_source = _HostileReply()
        response = {"_source": hostile_source}
    with pytest.raises(StorageError) as exc_info:
        ElasticSearchBackend._storage_source(response, "key", "retrieve")

    error = exc_info.value
    assert "missing object _source" in str(error)
    assert error.operation == "retrieve"
    assert error.key == "key"
    if hostile_source is not None:
        assert hostile_source.calls == []


def test_es_storage_source_rejects_hostile_response_without_protocol_dispatch() -> None:
    hostile = _HostileReply()
    with pytest.raises(StorageError) as exc_info:
        ElasticSearchBackend._storage_source(hostile, "key", "retrieve")
    assert str(exc_info.value) == es_module._ELASTICSEARCH_STORAGE_RETRIEVE_ERROR
    assert hostile.calls == []


def test_es_storage_source_copies_dict_subclass_without_protocol_dispatch() -> None:
    source = _HostileDict({"data": "cGF5bG9hZA=="})
    response = {"_source": source}

    copied = ElasticSearchBackend._storage_source(response, "key", "retrieve")

    assert type(copied) is dict
    assert copied == {"data": "cGF5bG9hZA=="}
    assert source.calls == []


@pytest.mark.parametrize(
    "expire_at",
    [123, True, [], {}, object(), _HOSTILE],
    ids=["int", "bool", "list", "dict", "object", "hostile"],
)
def test_es_storage_expiry_rejects_non_string_values(expire_at: object) -> None:
    expire_at, hostile = _resolve_hostile(expire_at)
    with pytest.raises(StorageError) as exc_info:
        ElasticSearchBackend._storage_expiry({"expireAt": expire_at}, "key", "retrieve")
    error = exc_info.value
    assert "expected ISO string" in str(error)
    assert error.operation == "retrieve"
    assert error.key == "key"
    if hostile is not None:
        assert hostile.calls == []


def test_es_storage_expiry_rejects_hostile_dict_without_protocol_dispatch() -> None:
    source = _HostileDict({"expireAt": "2030-01-01T00:00:00+00:00"})
    expiry = ElasticSearchBackend._storage_expiry(source, "key", "retrieve")
    assert expiry == datetime(2030, 1, 1, tzinfo=UTC)
    assert source.calls == []

    hostile_value = _HostileReply()
    source = _HostileDict({"expireAt": hostile_value})
    with pytest.raises(StorageError):
        ElasticSearchBackend._storage_expiry(source, "key", "retrieve")
    assert source.calls == []
    assert hostile_value.calls == []


def test_es_storage_expiry_parses_naive_and_invalid_strings() -> None:
    naive = ElasticSearchBackend._storage_expiry(
        {"expireAt": "2030-01-01T00:00:00"}, "key", "retrieve"
    )
    assert naive == datetime(2030, 1, 1, tzinfo=UTC)
    assert ElasticSearchBackend._storage_expiry({}, "key", "retrieve") is None
    assert (
        ElasticSearchBackend._storage_expiry({"expireAt": None}, "key", "retrieve")
        is None
    )

    with pytest.raises(StorageError) as exc_info:
        ElasticSearchBackend._storage_expiry(
            {"expireAt": "not-a-timestamp"}, "key", "retrieve"
        )
    assert "Corrupt ElasticSearch expiry" in str(exc_info.value)
    assert isinstance(exc_info.value.__cause__, ValueError)


@pytest.mark.parametrize(
    "encoded",
    [None, 123, True, [], {}, object(), _HOSTILE, "not base64!@#"],
    ids=[
        "none",
        "int",
        "bool",
        "list",
        "dict",
        "object",
        "hostile",
        "invalid-base64",
    ],
)
def test_es_storage_data_rejects_malformed_payload(encoded: object) -> None:
    encoded, hostile = _resolve_hostile(encoded)
    with pytest.raises(StorageError) as exc_info:
        ElasticSearchBackend._storage_data({"data": encoded}, "key")
    error = exc_info.value
    assert error.operation == "retrieve"
    assert error.key == "key"
    if hostile is not None:
        assert "payload" in str(error)
        assert hostile.calls == []


def test_es_storage_data_reads_dict_subclass_without_protocol_dispatch() -> None:
    source = _HostileDict({"data": "cGF5bG9hZA=="})
    assert ElasticSearchBackend._storage_data(source, "key") == b"payload"
    assert source.calls == []


def test_es_storage_data_rejects_missing_and_non_string() -> None:
    with pytest.raises(StorageError):
        ElasticSearchBackend._storage_data({}, "key")
    with pytest.raises(StorageError):
        ElasticSearchBackend._storage_data({"data": 123}, "key")


def test_es_total_zero_refresh_response_rejected(mocker: Any) -> None:
    backend, client = _es_backend(mocker)
    client.indices.refresh.return_value = {
        "_shards": {"total": 0, "successful": 0, "failed": 0}
    }
    with pytest.raises(QueueError) as exc_info:
        backend.queue_len("jobs")
    assert str(exc_info.value) == es_module._ELASTICSEARCH_QUEUE_LENGTH_ERROR
    with pytest.raises(BackendConnectionError) as set_error:
        backend.set_len("seen")
    assert str(set_error.value) == es_module._ELASTICSEARCH_SET_LENGTH_ERROR


def test_es_count_operations_reject_hostile_count_replies(mocker: Any) -> None:
    backend, client = _es_backend(mocker)
    queue_reply = _HostileReply()
    set_reply = _HostileReply()
    replies = [queue_reply, set_reply]
    client.count.side_effect = lambda *_args, **_kwargs: replies.pop(0)

    with pytest.raises(QueueError) as queue_error:
        backend.queue_len("jobs")
    assert str(queue_error.value) == es_module._ELASTICSEARCH_QUEUE_LENGTH_ERROR
    assert queue_error.value.operation == "queue_len"
    assert queue_reply.calls == []

    with pytest.raises(BackendConnectionError) as set_error:
        backend.set_len("seen")
    assert str(set_error.value) == es_module._ELASTICSEARCH_SET_LENGTH_ERROR
    assert set_reply.calls == []


@pytest.mark.parametrize(
    ("operation_name", "method_name", "args", "expected_error"),
    [
        ("push", "push", ("jobs", b"item"), QueueOutcomeIndeterminateError),
        ("add", "add", ("seen", b"item"), SetOutcomeIndeterminateError),
        ("store", "store", ("key", b"item"), StorageOutcomeIndeterminateError),
    ],
)
def test_es_index_mutations_reject_hostile_replies_with_indeterminate_outcome(
    mocker: Any,
    operation_name: str,
    method_name: str,
    args: tuple[object, ...],
    expected_error: type[Exception],
) -> None:
    backend, client = _es_backend(mocker)
    hostile = _HostileReply()
    client.index.side_effect = lambda *_args, **_kwargs: hostile
    operation = getattr(backend, method_name)

    with pytest.raises(expected_error) as exc_info:
        operation(*args)

    expected_messages = {
        QueueOutcomeIndeterminateError: es_module._ELASTICSEARCH_QUEUE_PUSH_ERROR,
        SetOutcomeIndeterminateError: es_module._ELASTICSEARCH_SET_ADD_ERROR,
        StorageOutcomeIndeterminateError: es_module._ELASTICSEARCH_STORAGE_STORE_ERROR,
    }
    assert str(exc_info.value) == expected_messages[expected_error]
    if expected_error is not SetOutcomeIndeterminateError:
        assert exc_info.value.operation == operation_name
    assert hostile.calls == []


@pytest.mark.parametrize(
    ("operation_name", "method_name", "expected_error", "message"),
    [
        (
            "remove",
            "remove",
            SetOutcomeIndeterminateError,
            es_module._ELASTICSEARCH_SET_REMOVE_ERROR,
        ),
        (
            "delete",
            "delete",
            StorageOutcomeIndeterminateError,
            es_module._ELASTICSEARCH_STORAGE_DELETE_ERROR,
        ),
    ],
)
def test_es_delete_mutations_reject_hostile_replies_with_indeterminate_outcome(
    mocker: Any,
    operation_name: str,
    method_name: str,
    expected_error: type[Exception],
    message: str,
) -> None:
    del operation_name
    backend, client = _es_backend(mocker)
    hostile = _HostileReply()
    client.delete.side_effect = lambda *_args, **_kwargs: hostile
    operation = getattr(backend, method_name)
    args = ("seen", b"item") if method_name == "remove" else ("key",)

    with pytest.raises(expected_error) as exc_info:
        operation(*args)

    assert str(exc_info.value) == message
    assert hostile.calls == []


def test_es_pop_refresh_search_and_delete_hostile_replies_are_typed(
    mocker: Any,
) -> None:
    backend, client = _es_backend(mocker)
    hostile_refresh = _HostileReply()
    client.indices.refresh.side_effect = lambda *_args, **_kwargs: hostile_refresh
    with pytest.raises(QueueError) as refresh_error:
        backend.pop("jobs")
    assert str(refresh_error.value) == es_module._ELASTICSEARCH_QUEUE_POP_ERROR
    assert hostile_refresh.calls == []

    backend, client = _es_backend(mocker)
    hostile_search = _HostileReply()
    client.search.side_effect = lambda *_args, **_kwargs: hostile_search
    with pytest.raises(QueueError) as search_error:
        backend.pop("jobs")
    assert str(search_error.value) == es_module._ELASTICSEARCH_QUEUE_POP_ERROR
    assert hostile_search.calls == []

    backend, client = _es_backend(mocker)
    hostile_delete = _HostileReply()
    client.search.return_value = _search_response([_queue_hit()])
    client.delete.side_effect = lambda *_args, **_kwargs: hostile_delete
    with pytest.raises(QueueOutcomeIndeterminateError) as delete_error:
        backend.pop("jobs")
    assert str(delete_error.value) == es_module._ELASTICSEARCH_QUEUE_POP_ERROR
    assert delete_error.value.operation == "pop"
    assert hostile_delete.calls == []


def test_es_clear_operations_reject_hostile_delete_by_query_reply(
    mocker: Any,
) -> None:
    backend, client = _es_backend(mocker)
    hostile = _HostileReply()
    client.delete_by_query.side_effect = lambda *_args, **_kwargs: hostile
    with pytest.raises(QueueOutcomeIndeterminateError) as exc_info:
        backend.clear_queue("jobs")
    assert str(exc_info.value) == es_module._ELASTICSEARCH_QUEUE_CLEAR_ERROR
    assert hostile.calls == []

    backend, client = _es_backend(mocker)
    hostile = _HostileReply()
    client.delete_by_query.side_effect = lambda *_args, **_kwargs: hostile
    with pytest.raises(SetOutcomeIndeterminateError) as set_error:
        backend.clear_set("seen")
    assert str(set_error.value) == es_module._ELASTICSEARCH_SET_CLEAR_ERROR
    assert hostile.calls == []


def test_es_expired_document_with_malformed_version_rejects_without_delete(
    mocker: Any,
) -> None:
    backend, client = _es_backend(mocker)
    expired = (datetime.now(tz=UTC) - timedelta(seconds=60)).isoformat()
    hostile = _HostileReply()
    response = {
        "_source": {"key": "key", "data": "cGF5bG9hZA==", "expireAt": expired},
        "_seq_no": hostile,
        "_primary_term": 0,
    }
    client.get.side_effect = lambda *_args, **_kwargs: response

    with pytest.raises(StorageError) as exc_info:
        backend.exists("key")

    assert str(exc_info.value) == es_module._ELASTICSEARCH_STORAGE_EXISTS_ERROR
    assert hostile.calls == []
    client.delete.assert_not_called()


def test_es_expired_document_conditional_reap_uses_versions(mocker: Any) -> None:
    backend, client = _es_backend(mocker)
    expired = (datetime.now(tz=UTC) - timedelta(seconds=60)).isoformat()
    response = {
        "_source": {"key": "key", "data": "cGF5bG9hZA==", "expireAt": expired},
        "_seq_no": 9,
        "_primary_term": 4,
    }
    client.get.side_effect = lambda *_args, **_kwargs: response

    assert backend.exists("key") is False

    client.delete.assert_called_once()
    kwargs = client.delete.call_args.kwargs
    assert kwargs["if_seq_no"] == 9
    assert kwargs["if_primary_term"] == 4


def test_es_disconnect_closes_fallback_legacy_client(mocker: Any) -> None:
    backend = ElasticSearchBackend(ElasticSearchSettings())
    client = mocker.MagicMock(name="legacy-es-client")
    backend._client = client
    backend._generation = SimpleNamespace(client=None)

    backend.disconnect()

    client.close.assert_called_once_with()
    assert backend._client is None
    assert backend._generation is None
    assert backend._connection_snapshot is None


def test_es_contains_waits_for_reply_processing_lease_before_close(
    mocker: Any,
) -> None:
    backend, client = _es_backend(mocker)
    entered = threading.Event()
    release = threading.Event()
    closed = threading.Event()

    class _BlockingHead:
        @property
        def meta(self) -> Any:
            entered.set()
            assert release.wait(5.0)
            return SimpleNamespace(status=200)

        def __bool__(self) -> bool:
            raise AssertionError("HEAD response truthiness must not be used")

    client.exists.side_effect = lambda *_args, **_kwargs: _BlockingHead()
    client.close.side_effect = lambda: closed.set()

    failures: list[BaseException] = []

    def _contains() -> None:
        try:
            assert backend.contains("seen", b"item") is True
        except BaseException as exc:  # pragma: no cover - diagnostic path
            failures.append(exc)

    operation = threading.Thread(target=_contains)
    operation.start()
    assert entered.wait(5.0)

    disconnecting = threading.Thread(target=backend.disconnect)
    disconnecting.start()
    assert not closed.wait(0.2)
    release.set()
    operation.join(5.0)
    disconnecting.join(5.0)

    assert not failures
    assert closed.is_set()
    client.close.assert_called()


# ---------------------------------------------------------------------------
# Hypothesis properties for reply validators
# ---------------------------------------------------------------------------

_SCALARS = st.one_of(
    st.none(),
    st.booleans(),
    st.integers(min_value=-(10**9), max_value=10**9),
    st.floats(allow_nan=True, allow_infinity=True),
    st.text(max_size=20),
    st.binary(max_size=20),
)


@settings(max_examples=80, deadline=None, derandomize=True)
@given(_SCALARS)
def test_es_nonnegative_int_validator_accepts_only_exact_nonnegative_ints(
    value: object,
) -> None:
    if type(value) is int and value >= 0:
        assert es_module._exact_nonnegative_int(value) == value
    else:
        with pytest.raises(_ElasticSearchResponseError):
            es_module._exact_nonnegative_int(value)


@settings(max_examples=80, deadline=None, derandomize=True)
@given(st.dictionaries(st.text(max_size=10), _SCALARS, max_size=5))
def test_es_shards_validator_rejects_missing_or_invalid_shard_fields(
    payload: dict[str, object],
) -> None:
    # Any mapping without a complete, exact shard account must fail closed.
    try:
        _validate_shards(payload, require_success=False)
    except _ElasticSearchResponseError:
        pass
    else:
        shards = payload.get("_shards")
        assert type(shards) is dict
        assert type(shards.get("total")) is int
        assert shards["total"] > 0


@settings(max_examples=80, deadline=None, derandomize=True)
@given(
    st.text(max_size=20), st.dictionaries(st.text(max_size=10), _SCALARS, max_size=4)
)
def test_es_storage_expiry_rejects_arbitrary_non_string_or_unparseable(
    key: str, source: dict[str, object]
) -> None:
    expire_at = source.get("expireAt")
    if expire_at is None:
        assert ElasticSearchBackend._storage_expiry(source, key, "retrieve") is None
        return
    if type(expire_at) is str:
        try:
            expiry = ElasticSearchBackend._storage_expiry(source, key, "retrieve")
        except StorageError as error:
            assert "expiry" in str(error).lower()
        else:
            assert expiry is not None
    else:
        with pytest.raises(StorageError):
            ElasticSearchBackend._storage_expiry(source, key, "retrieve")


@settings(max_examples=80, deadline=None, derandomize=True)
@given(
    st.one_of(
        st.dictionaries(
            st.sampled_from(["queue_name", "item", "priority", "created_at"]),
            st.one_of(_SCALARS, st.datetimes(timezones=st.just(UTC)), st.just("jobs")),
            max_size=4,
        ),
        st.fixed_dictionaries(
            {
                "queue_name": st.just("jobs"),
                "item": st.binary(max_size=20),
                "priority": st.integers(),
                "created_at": st.datetimes(timezones=st.just(UTC)),
            }
        ),
    )
)
def test_mongodb_queue_result_validator_never_raises_on_arbitrary_mappings(
    result: dict[str, object],
) -> None:
    payload = _queue_result_payload(result, "jobs")
    priority = result.get("priority")
    if (
        result.get("queue_name") == "jobs"
        and type(result.get("item")) is bytes
        and type(result.get("created_at")) is datetime
        and (
            type(priority) is int
            or (type(priority) is float and math.isfinite(priority))
        )
    ):
        assert type(payload) is bytes
        assert payload == result["item"]
    else:
        assert payload is None
