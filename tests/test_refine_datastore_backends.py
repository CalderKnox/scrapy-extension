"""Regression contracts for datastore poison-record and corrupt-storage handling."""

from __future__ import annotations

import logging
import traceback
from typing import Any

import pytest
from bson.binary import Binary
from elasticsearch import ConflictError, TransportError

from scrapy_extension.backends.elasticsearch import (
    _ELASTICSEARCH_QUEUE_POISON_QUARANTINE_LIMIT,
    ElasticSearchBackend,
)
from scrapy_extension.backends.mongodb import (
    _MONGODB_STORAGE_EXISTS_ERROR,
    _MONGODB_STORAGE_RETRIEVE_ERROR,
    _MONGODB_STORAGE_TTL_ERROR,
    MongoDBBackend,
)
from scrapy_extension.exceptions import (
    QueueOutcomeIndeterminateError,
    StorageError,
)
from scrapy_extension.settings.elasticsearch import ElasticSearchSettings
from scrapy_extension.settings.mongodb import MongoDBSettings

_MISSING = object()
_READ_SHARDS = {"total": 1, "successful": 1, "failed": 0}
_MUTATION_SHARDS = {"total": 2, "successful": 1, "failed": 0}


def _search_response(hits: list[object]) -> dict[str, Any]:
    return {
        "timed_out": False,
        "_shards": _READ_SHARDS,
        "hits": {
            "total": {"value": len(hits), "relation": "eq"},
            "hits": hits,
        },
    }


def _hit(
    document_id: str,
    sequence_number: int,
    primary_term: int,
    source: object,
) -> dict[str, Any]:
    hit: dict[str, Any] = {
        "_id": document_id,
        "_seq_no": sequence_number,
        "_primary_term": primary_term,
    }
    if source is not _MISSING:
        hit["_source"] = source
    return hit


def _delete_response(document_id: str, *, result: str = "deleted") -> dict[str, Any]:
    return {
        "_index": "scrapy_queue",
        "_id": document_id,
        "result": result,
        "_shards": _MUTATION_SHARDS,
    }


def _es_backend(mocker: Any) -> tuple[ElasticSearchBackend, Any]:
    backend = ElasticSearchBackend(ElasticSearchSettings())
    client = mocker.MagicMock()
    client.options.return_value = client
    client.delete.side_effect = lambda **kwargs: _delete_response(kwargs["id"])
    client.indices.refresh.return_value = {"_shards": _MUTATION_SHARDS}
    backend._client = client
    backend._connection_snapshot = backend._capture_connection_snapshot()
    return backend, client


@pytest.mark.parametrize(
    "source",
    [
        pytest.param(_MISSING, id="missing-source"),
        pytest.param([], id="source-not-mapping"),
        pytest.param({}, id="missing-item"),
        pytest.param({"item": None}, id="null-item"),
        pytest.param({"item": 7}, id="non-string-item"),
        pytest.param({"item": b"aXRlbQ=="}, id="bytes-item"),
        pytest.param({"item": "not base64!"}, id="invalid-base64"),
        pytest.param({"item": "\N{SNOWMAN}"}, id="non-ascii-item"),
    ],
)
def test_elasticsearch_pop_quarantines_corrupt_payload_and_pops_next(
    mocker: Any, caplog: pytest.LogCaptureFixture, source: object
) -> None:
    backend, client = _es_backend(mocker)
    poison = _hit("poison", 7, 2, source)
    valid = _hit("valid", 8, 2, {"item": "b2s="})
    client.search.side_effect = [
        _search_response([poison]),
        _search_response([valid]),
    ]

    with caplog.at_level(
        logging.DEBUG, logger="scrapy_extension.backends.elasticsearch"
    ):
        assert backend.pop("jobs") == b"ok"

    assert client.delete.call_args_list == [
        mocker.call(index="scrapy_queue", id="poison", if_seq_no=7, if_primary_term=2),
        mocker.call(index="scrapy_queue", id="valid", if_seq_no=8, if_primary_term=2),
    ]
    assert client.search.call_count == 2
    assert any(
        record.getMessage() == "Quarantined malformed ElasticSearch queue record."
        for record in caplog.records
    )


def test_elasticsearch_pop_quarantines_corrupt_head_then_returns_empty(
    mocker: Any,
) -> None:
    backend, client = _es_backend(mocker)
    poison = _hit("poison", 7, 2, {"item": "not base64!"})
    client.search.side_effect = [_search_response([poison]), _search_response([])]

    assert backend.pop("jobs") is None

    client.delete.assert_called_once_with(
        index="scrapy_queue",
        id="poison",
        if_seq_no=7,
        if_primary_term=2,
    )
    assert client.search.call_count == 2


@pytest.mark.parametrize("race", ["conflict", "not-found-result"])
def test_elasticsearch_pop_quarantine_race_retries_next_record(
    mocker: Any, race: str
) -> None:
    backend, client = _es_backend(mocker)
    poison = _hit("poison", 7, 2, {"item": "not base64!"})
    valid = _hit("valid", 8, 2, {"item": "b2s="})
    client.search.side_effect = [
        _search_response([poison]),
        _search_response([valid]),
    ]
    if race == "conflict":
        first_delete: Any = ConflictError("conflict", 409, body={})
    else:
        first_delete = _delete_response("poison", result="not_found")
    client.delete.side_effect = [first_delete, _delete_response("valid")]

    assert backend.pop("jobs") == b"ok"

    assert client.search.call_count == 2
    assert client.delete.call_count == 2


def test_elasticsearch_pop_quarantine_transport_loss_is_indeterminate_and_redacted(
    mocker: Any,
) -> None:
    marker = "elasticsearch-quarantine-private-marker"
    backend, client = _es_backend(mocker)
    client.search.return_value = _search_response(
        [_hit("poison", 7, 2, {"item": marker})]
    )
    client.delete.side_effect = TransportError(marker)

    with pytest.raises(QueueOutcomeIndeterminateError) as exc_info:
        backend.pop("jobs")

    error = exc_info.value
    assert type(error) is QueueOutcomeIndeterminateError
    assert str(error) == "ElasticSearch queue pop failed."
    assert error.operation == "pop"
    assert error.queue_name is None
    assert error.__cause__ is None
    assert error.__context__ is None
    assert marker not in "".join(traceback.format_exception(error))
    assert marker not in repr(error.__dict__)
    client.delete.assert_called_once_with(
        index="scrapy_queue",
        id="poison",
        if_seq_no=7,
        if_primary_term=2,
    )
    client.search.assert_called_once()


def test_elasticsearch_pop_quarantine_malformed_delete_ack_is_indeterminate(
    mocker: Any,
) -> None:
    backend, client = _es_backend(mocker)
    client.search.return_value = _search_response(
        [_hit("poison", 7, 2, {"item": "not base64!"})]
    )
    client.delete.side_effect = None
    client.delete.return_value = {"_id": "poison"}

    with pytest.raises(QueueOutcomeIndeterminateError):
        backend.pop("jobs")

    client.delete.assert_called_once()
    client.search.assert_called_once()


def test_elasticsearch_pop_quarantine_budget_bounds_repeated_corrupt_head(
    mocker: Any,
) -> None:
    backend, client = _es_backend(mocker)
    poison = _hit("poison", 7, 2, {"item": "not base64!"})
    client.search.return_value = _search_response([poison])

    assert backend.pop("jobs") is None

    assert client.search.call_count == _ELASTICSEARCH_QUEUE_POISON_QUARANTINE_LIMIT
    assert client.delete.call_count == _ELASTICSEARCH_QUEUE_POISON_QUARANTINE_LIMIT


def test_elasticsearch_pop_quarantine_survives_logging_failure(mocker: Any) -> None:
    backend, client = _es_backend(mocker)
    client.search.side_effect = [
        _search_response([_hit("poison", 7, 2, {"item": "not base64!"})]),
        _search_response([_hit("valid", 8, 2, {"item": "b2s="})]),
    ]
    mocker.patch(
        "scrapy_extension.backends.elasticsearch.logger.debug",
        side_effect=KeyboardInterrupt("logger interrupted"),
    )

    assert backend.pop("jobs") == b"ok"


def _mongo_backend(mocker: Any) -> tuple[MongoDBBackend, Any]:
    backend = MongoDBBackend(MongoDBSettings())
    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()
    collection = mocker.MagicMock()
    backend._storage_collection = collection
    return backend, collection


@pytest.mark.parametrize("bad_expiry", ["not-a-date", 123, ["x"], {"at": 1}, True])
@pytest.mark.parametrize(
    ("method_name", "expected_message"),
    [
        ("retrieve", _MONGODB_STORAGE_RETRIEVE_ERROR),
        ("exists", _MONGODB_STORAGE_EXISTS_ERROR),
        ("ttl", _MONGODB_STORAGE_TTL_ERROR),
    ],
)
def test_mongodb_corrupt_storage_expiry_raises_redacted_storage_error(
    mocker: Any,
    bad_expiry: object,
    method_name: str,
    expected_message: str,
) -> None:
    key = "mongodb-corrupt-expiry-marker"
    backend, collection = _mongo_backend(mocker)
    collection.find_one.return_value = {
        "key": key,
        "data": b"value",
        "expireAt": bad_expiry,
    }

    operation = getattr(backend, method_name)
    with pytest.raises(StorageError) as exc_info:
        operation(key)

    error = exc_info.value
    assert str(error) == expected_message
    assert error.operation == method_name
    assert error.key is None
    assert error.__cause__ is None
    assert error.__context__ is None
    assert key not in "".join(traceback.format_exception(error))
    collection.delete_one.assert_not_called()


@pytest.mark.parametrize(
    "document",
    [
        pytest.param({"key": "mongodb-corrupt-data-marker"}, id="missing-data"),
        pytest.param(
            {"key": "mongodb-corrupt-data-marker", "data": None}, id="null-data"
        ),
        pytest.param(
            {"key": "mongodb-corrupt-data-marker", "data": "text"}, id="text-data"
        ),
        pytest.param(
            {"key": "mongodb-corrupt-data-marker", "data": 123}, id="int-data"
        ),
    ],
)
def test_mongodb_retrieve_rejects_corrupt_payload_before_returning(
    mocker: Any, document: dict[str, Any]
) -> None:
    key = "mongodb-corrupt-data-marker"
    backend, collection = _mongo_backend(mocker)
    collection.find_one.return_value = document

    with pytest.raises(StorageError) as exc_info:
        backend.retrieve(key)

    error = exc_info.value
    assert str(error) == _MONGODB_STORAGE_RETRIEVE_ERROR
    assert error.operation == "retrieve"
    assert error.key is None
    assert error.__cause__ is None
    assert error.__context__ is None
    assert key not in "".join(traceback.format_exception(error))
    collection.delete_one.assert_not_called()


def test_mongodb_retrieve_accepts_bson_binary_storage_payload(mocker: Any) -> None:
    backend, collection = _mongo_backend(mocker)
    collection.find_one.return_value = {
        "key": "binary-key",
        "data": Binary(b"payload", subtype=128),
    }

    assert backend.retrieve("binary-key") == b"payload"
