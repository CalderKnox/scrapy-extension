"""Regression contracts for ElasticSearch mapping limits and MongoDB set errors."""

from __future__ import annotations

import traceback
from collections.abc import Callable
from typing import Any

import pytest
from bson.errors import BSONError
from pymongo.errors import DocumentTooLarge

from scrapy_extension.backends.elasticsearch import (
    _ELASTICSEARCH_MAX_LOGICAL_NAME_BYTES,
    ElasticSearchBackend,
)
from scrapy_extension.backends.mongodb import MongoDBBackend
from scrapy_extension.exceptions import BackendConnectionError
from scrapy_extension.settings import ElasticSearchSettings, MongoDBSettings

_OVERSIZE_LENGTH = _ELASTICSEARCH_MAX_LOGICAL_NAME_BYTES + 1


def _es_backend(mocker: Any) -> tuple[ElasticSearchBackend, Any]:
    backend = ElasticSearchBackend(ElasticSearchSettings())
    client = mocker.MagicMock(name="es-client")
    client.options.return_value = client
    client.ping.return_value = True
    client.index.side_effect = lambda **kwargs: {
        "_index": kwargs["index"],
        "_id": kwargs["id"],
        "result": "created",
        "_shards": {"total": 2, "successful": 1, "failed": 0},
    }
    backend._client = client
    backend._connection_snapshot = backend._capture_connection_snapshot()
    return backend, client


@pytest.mark.parametrize(
    ("field_name", "operation"),
    [
        pytest.param(
            "queue_name",
            lambda b, name: b.push(name, b"payload"),
            id="queue-push",
        ),
        pytest.param("queue_name", lambda b, name: b.pop(name), id="queue-pop"),
        pytest.param("queue_name", lambda b, name: b.queue_len(name), id="queue-len"),
        pytest.param(
            "queue_name", lambda b, name: b.clear_queue(name), id="queue-clear"
        ),
        pytest.param("set_name", lambda b, name: b.add(name, b"payload"), id="set-add"),
        pytest.param(
            "set_name", lambda b, name: b.remove(name, b"payload"), id="set-remove"
        ),
        pytest.param(
            "set_name", lambda b, name: b.contains(name, b"payload"), id="set-contains"
        ),
        pytest.param("set_name", lambda b, name: b.set_len(name), id="set-len"),
        pytest.param("set_name", lambda b, name: b.clear_set(name), id="set-clear"),
        pytest.param(
            "key", lambda b, name: b.store(name, b"payload"), id="storage-store"
        ),
        pytest.param("key", lambda b, name: b.retrieve(name), id="storage-retrieve"),
        pytest.param("key", lambda b, name: b.delete(name), id="storage-delete"),
        pytest.param("key", lambda b, name: b.exists(name), id="storage-exists"),
        pytest.param("key", lambda b, name: b.ttl(name), id="storage-ttl"),
        pytest.param(
            "prefix", lambda b, name: b.clear_storage(name), id="storage-clear-prefix"
        ),
    ],
)
def test_elasticsearch_rejects_oversize_logical_names_before_io(
    field_name: str,
    operation: Callable[[ElasticSearchBackend, str], object],
) -> None:
    backend = ElasticSearchBackend(ElasticSearchSettings())
    long_name = "x" * _OVERSIZE_LENGTH

    with pytest.raises(ValueError) as exc_info:
        operation(backend, long_name)

    error = exc_info.value
    message = str(error)
    assert field_name in message
    assert str(_ELASTICSEARCH_MAX_LOGICAL_NAME_BYTES) in message
    assert "bytes" in message
    assert long_name not in message
    assert long_name not in "".join(traceback.format_exception(error))
    assert error.__cause__ is None
    assert error.__context__ is None


def test_elasticsearch_accepts_max_length_logical_names_and_keeps_ids_bounded(
    mocker: Any,
) -> None:
    backend, client = _es_backend(mocker)
    max_length = _ELASTICSEARCH_MAX_LOGICAL_NAME_BYTES
    queue_name = "q" * max_length
    set_name = "s" * max_length
    key = "k" * max_length

    backend.push(queue_name, b"payload")
    assert client.index.call_args.kwargs["document"]["queue_name"] == queue_name

    assert backend.add(set_name, b"payload") is True
    set_call = client.index.call_args.kwargs
    assert len(set_call["id"].encode("utf-8")) <= 512
    assert set_call["id"].startswith(set_name + ":")

    backend.store(key, b"payload")
    assert client.index.call_args.kwargs["id"] == key
    assert len(key.encode("utf-8")) <= 512


def test_elasticsearch_push_serializes_integer_priority_as_float(mocker: Any) -> None:
    backend, client = _es_backend(mocker)

    backend.push("jobs", b"payload", priority=1)

    priority = client.index.call_args.kwargs["document"]["priority"]
    assert type(priority) is float
    assert priority == -1.0


def test_elasticsearch_ensure_indices_creates_explicit_logical_name_mappings(
    mocker: Any,
) -> None:
    client = mocker.MagicMock(name="es-client")
    client.options.return_value = client
    client.ping.return_value = True
    created: list[dict[str, Any]] = []

    def create(**kwargs: Any) -> dict[str, Any]:
        created.append(kwargs)
        return {
            "acknowledged": True,
            "shards_acknowledged": True,
            "index": kwargs["index"],
        }

    client.indices.create.side_effect = create
    mocker.patch(
        "scrapy_extension.backends.elasticsearch.Elasticsearch",
        return_value=client,
    )
    backend = ElasticSearchBackend(ElasticSearchSettings())
    backend.connect()

    mappings = {call["index"]: call["mappings"] for call in created}
    snapshot = backend._connection_snapshot
    assert snapshot is not None

    queue_props = mappings[snapshot.queue_index]["properties"]
    assert queue_props["queue_name"]["type"] == "text"
    keyword = queue_props["queue_name"]["fields"]["keyword"]
    assert keyword == {
        "type": "keyword",
        "ignore_above": _ELASTICSEARCH_MAX_LOGICAL_NAME_BYTES,
    }
    assert queue_props["priority"] == {"type": "double"}
    assert queue_props["created_at"] == {"type": "date"}

    set_props = mappings[snapshot.set_index]["properties"]
    assert set_props["set_name"]["fields"]["keyword"]["type"] == "keyword"
    assert set_props["created_at"] == {"type": "date"}

    storage_props = mappings[snapshot.storage_index]["properties"]
    assert storage_props["key"]["fields"]["keyword"]["type"] == "keyword"
    assert storage_props["expireAt"] == {"type": "date"}


@pytest.mark.parametrize("error_type", [BSONError, DocumentTooLarge])
def test_mongodb_set_add_wraps_bson_encoding_errors(
    mocker: Any, error_type: type[Exception]
) -> None:
    marker = "refine5-mongodb-private-marker"
    backend = MongoDBBackend(MongoDBSettings())
    set_collection = mocker.MagicMock(name="set-collection")
    backend._queue_collection = mocker.MagicMock(name="queue-collection")
    backend._set_collection = set_collection
    backend._storage_collection = mocker.MagicMock(name="storage-collection")
    set_collection.insert_one.side_effect = error_type(marker)

    with pytest.raises(BackendConnectionError) as exc_info:
        backend.add(marker, b"payload")

    error = exc_info.value
    assert type(error) is BackendConnectionError
    assert str(error) == "MongoDB set add failed."
    assert error.backend_type == "mongodb"
    assert error.__cause__ is None
    assert error.__context__ is None
    assert marker not in repr(error.__dict__)
    assert marker not in "".join(traceback.format_exception(error))
    set_collection.insert_one.assert_called_once()
