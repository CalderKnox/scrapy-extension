"""Regression contracts for datastore TTL overflow and Redis length replies."""

from __future__ import annotations

import traceback
from typing import Any

import boto3
import pytest
from bson.errors import BSONError
from redis.connection import Encoder

from scrapy_extension.backends.dynamodb import DynamoDBBackend
from scrapy_extension.backends.elasticsearch import ElasticSearchBackend
from scrapy_extension.backends.mongodb import MongoDBBackend
from scrapy_extension.backends.redis import RedisBackend
from scrapy_extension.exceptions import (
    BackendConnectionError,
    QueueError,
    StorageError,
)
from scrapy_extension.settings import (
    DynamoDBSettings,
    ElasticSearchSettings,
    MongoDBSettings,
    RedisSettings,
)

_MARKER = "round3-datastore-private-marker"
_DDB_MESSAGE = "DynamoDB storage store failed."
_ES_MESSAGE = "ElasticSearch storage store failed."
_MONGO_MESSAGE = "MongoDB storage store failed."


def _assert_redacted_storage_error(
    error: StorageError, message: str, operation: str
) -> None:
    assert type(error) is StorageError
    assert str(error) == message
    assert error.operation == operation
    assert error.key is None
    assert error.__cause__ is None
    assert error.__context__ is None
    assert _MARKER not in "".join(traceback.format_exception(error))


def _mongodb_backend(mocker: Any) -> tuple[MongoDBBackend, Any]:
    backend = MongoDBBackend(MongoDBSettings())
    storage_collection = mocker.MagicMock(name="storage-collection")
    backend._queue_collection = mocker.MagicMock(name="queue-collection")
    backend._set_collection = mocker.MagicMock(name="set-collection")
    backend._storage_collection = storage_collection
    return backend, storage_collection


def _elasticsearch_backend(mocker: Any) -> tuple[ElasticSearchBackend, Any]:
    backend = ElasticSearchBackend(ElasticSearchSettings())
    client = mocker.MagicMock(name="es-client")
    client.options.return_value = client
    backend._client = client
    backend._connection_snapshot = backend._capture_connection_snapshot()
    return backend, client


def _dynamodb_backend(mocker: Any) -> tuple[DynamoDBBackend, Any]:
    backend = DynamoDBBackend(DynamoDBSettings())
    session = mocker.MagicMock(name="ddb-session")
    resource = mocker.MagicMock(name="ddb-resource")
    table = mocker.MagicMock(name="ddb-table")
    table.load.return_value = None
    table.table_status = "ACTIVE"
    resource.Table.return_value = table
    session.resource.return_value = resource
    mocker.patch.object(boto3.session, "Session", return_value=session)
    backend.connect()
    return backend, resource.meta.client


def _redis_backend(mocker: Any) -> tuple[RedisBackend, Any]:
    client = mocker.MagicMock(name="redis-client")
    client.ping.return_value = True
    mocker.patch("scrapy_extension.backends.redis.Redis", return_value=client)
    backend = RedisBackend(RedisSettings())
    backend.connect()
    return backend, client


@pytest.mark.parametrize("ttl", [10**12, 10**14, 10**100])
def test_mongodb_store_unrepresentable_ttl_is_redacted_storage_error(
    mocker: Any, ttl: int
) -> None:
    backend, storage_collection = _mongodb_backend(mocker)

    with pytest.raises(StorageError) as exc_info:
        backend.store(_MARKER, b"value", ttl=ttl)

    _assert_redacted_storage_error(exc_info.value, _MONGO_MESSAGE, "store")
    storage_collection.replace_one.assert_not_called()


def test_mongodb_store_int_digit_limit_ttl_is_redacted_storage_error(
    mocker: Any,
) -> None:
    backend, storage_collection = _mongodb_backend(mocker)

    with pytest.raises(StorageError) as exc_info:
        backend.store(_MARKER, b"value", ttl=10**5000)

    _assert_redacted_storage_error(exc_info.value, _MONGO_MESSAGE, "store")
    storage_collection.replace_one.assert_not_called()


def test_mongodb_store_bson_error_is_redacted_storage_error(mocker: Any) -> None:
    backend, storage_collection = _mongodb_backend(mocker)
    storage_collection.replace_one.side_effect = BSONError(_MARKER)

    with pytest.raises(StorageError) as exc_info:
        backend.store(_MARKER, b"value")

    _assert_redacted_storage_error(exc_info.value, _MONGO_MESSAGE, "store")


@pytest.mark.parametrize("ttl", [10**12, 10**14, 10**100])
def test_elasticsearch_store_unrepresentable_ttl_is_redacted_storage_error(
    mocker: Any, ttl: int
) -> None:
    backend, client = _elasticsearch_backend(mocker)

    with pytest.raises(StorageError) as exc_info:
        backend.store(_MARKER, b"value", ttl=ttl)

    _assert_redacted_storage_error(exc_info.value, _ES_MESSAGE, "store")
    client.index.assert_not_called()


def test_elasticsearch_store_int_digit_limit_ttl_is_redacted_storage_error(
    mocker: Any,
) -> None:
    backend, client = _elasticsearch_backend(mocker)

    with pytest.raises(StorageError) as exc_info:
        backend.store(_MARKER, b"value", ttl=10**5000)

    _assert_redacted_storage_error(exc_info.value, _ES_MESSAGE, "store")
    client.index.assert_not_called()


@pytest.mark.parametrize("ttl", [10**400])
def test_dynamodb_store_unrepresentable_ttl_is_redacted_storage_error(
    mocker: Any, ttl: int
) -> None:
    backend, client = _dynamodb_backend(mocker)

    with pytest.raises(StorageError) as exc_info:
        backend.store(_MARKER, b"value", ttl=ttl)

    _assert_redacted_storage_error(exc_info.value, _DDB_MESSAGE, "store")
    client.put_item.assert_not_called()


def test_dynamodb_store_int_digit_limit_ttl_is_redacted_storage_error(
    mocker: Any,
) -> None:
    backend, client = _dynamodb_backend(mocker)

    with pytest.raises(StorageError) as exc_info:
        backend.store(_MARKER, b"value", ttl=10**5000)

    _assert_redacted_storage_error(exc_info.value, _DDB_MESSAGE, "store")
    client.put_item.assert_not_called()


@pytest.mark.parametrize(
    "response",
    [True, False, 3.0, "3", None, [], object(), -1],
    ids=["true", "false", "float", "str", "none", "list", "object", "negative"],
)
def test_redis_queue_len_rejects_malformed_driver_reply(
    mocker: Any, response: object
) -> None:
    backend, client = _redis_backend(mocker)
    client.zcard.return_value = response

    with pytest.raises(QueueError) as exc_info:
        backend.queue_len(_MARKER)

    error = exc_info.value
    assert str(error) == "Redis queue length read failed."
    assert error.operation == "queue_len"
    assert error.queue_name is None
    assert error.__cause__ is None
    assert error.__context__ is None


@pytest.mark.parametrize("response", [0, 7])
def test_redis_queue_len_preserves_exact_integer_replies(
    mocker: Any, response: int
) -> None:
    backend, client = _redis_backend(mocker)
    client.zcard.return_value = response

    assert backend.queue_len("jobs") == response


@pytest.mark.parametrize(
    "response",
    [True, False, 3.0, "3", None, [], object(), -1],
    ids=["true", "false", "float", "str", "none", "list", "object", "negative"],
)
def test_redis_set_len_rejects_malformed_driver_reply(
    mocker: Any, response: object
) -> None:
    backend, client = _redis_backend(mocker)
    client.scard.return_value = response

    with pytest.raises(BackendConnectionError) as exc_info:
        backend.set_len(_MARKER)

    error = exc_info.value
    assert str(error) == "Redis set length read failed."
    assert error.backend_type == "redis"
    assert error.__cause__ is None
    assert error.__context__ is None


@pytest.mark.parametrize("response", [0, 5])
def test_redis_set_len_preserves_exact_integer_replies(
    mocker: Any, response: int
) -> None:
    backend, client = _redis_backend(mocker)
    client.scard.return_value = response

    assert backend.set_len("seen") == response


def test_redis_store_client_encoding_value_error_is_redacted_storage_error(
    mocker: Any,
) -> None:
    backend, client = _redis_backend(mocker)
    client.setex.side_effect = lambda _key, ttl, _data: Encoder(
        "utf-8", "strict", False
    ).encode(ttl)

    with pytest.raises(StorageError) as exc_info:
        backend.store(_MARKER, b"value", ttl=10**5000)

    _assert_redacted_storage_error(
        exc_info.value, "Redis storage write failed.", "store"
    )
    client.setex.assert_called_once()


@pytest.mark.parametrize(
    "failure",
    [ValueError(_MARKER), OverflowError(_MARKER)],
    ids=["value-error", "overflow-error"],
)
def test_redis_store_client_encoding_failure_is_redacted_storage_error(
    mocker: Any, failure: Exception
) -> None:
    backend, client = _redis_backend(mocker)
    client.setex.side_effect = failure

    with pytest.raises(StorageError) as exc_info:
        backend.store(_MARKER, b"value", ttl=3600)

    _assert_redacted_storage_error(
        exc_info.value, "Redis storage write failed.", "store"
    )
