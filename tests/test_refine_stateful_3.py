"""Stateful Hypothesis tests for backend, broker, and queue lifecycle invariants.

These machines complement ``test_refine_stateful.py`` and
``test_refine_stateful_2.py`` with small, deterministic models for:

* datastore backend connect/disconnect/reconnect generations, close-once
  client ownership, and lazy/missing-connection operation semantics
  (Redis, Memcached, DynamoDB, ElasticSearch);
* RabbitMQ channel-generation lifecycle and per-delivery ack/nack token
  settlement;
* an in-process queue strategy integrated with ``BackendQueue`` across
  push/pop/close-snapshot/restore sequences and operation lease accounting.

Every rule drives the real implementation against a shared fake SDK factory
and asserts only the documented invariant it exercises.
"""

from __future__ import annotations

import base64
from collections import deque
from types import SimpleNamespace
from typing import Any

import pika.exceptions
import pytest
from elasticsearch import NotFoundError
from hypothesis import HealthCheck, settings
from hypothesis import strategies as st
from hypothesis.stateful import (
    RuleBasedStateMachine,
    invariant,
    precondition,
    rule,
    run_state_machine_as_test,
)
from pymongo.results import DeleteResult
from scrapy.http import Request

import scrapy_extension.backends.dynamodb as dynamodb_module
import scrapy_extension.backends.elasticsearch as elasticsearch_module
import scrapy_extension.backends.memcached as memcached_module
import scrapy_extension.backends.mongodb as mongodb_module
import scrapy_extension.backends.rabbitmq as rabbitmq_module
import scrapy_extension.backends.redis as redis_module
import scrapy_extension.backends.sqs as sqs_module
from scrapy_extension.backends.dynamodb import DynamoDBBackend
from scrapy_extension.backends.elasticsearch import ElasticSearchBackend
from scrapy_extension.backends.memcached import MemcachedBackend
from scrapy_extension.backends.mongodb import MongoDBBackend
from scrapy_extension.backends.rabbitmq import RabbitMQBackend
from scrapy_extension.backends.redis import RedisBackend
from scrapy_extension.backends.sqs import SqsBackend
from scrapy_extension.exceptions import (
    BackendConnectionError,
    QueueError,
    StorageError,
)
from scrapy_extension.queue.queue import BackendQueue
from scrapy_extension.queue.strategies.ring_buffer import RingBufferQueueStrategy
from scrapy_extension.settings import (
    DynamoDBSettings,
    MemcachedSettings,
    MongoDBSettings,
    RabbitMQSettings,
    RedisSettings,
    SqsSettings,
)
from scrapy_extension.settings.elasticsearch import ElasticSearchSettings

_STATE_SETTINGS = settings(
    max_examples=40,
    stateful_step_count=10,
    deadline=None,
    derandomize=True,
    suppress_health_check=list(HealthCheck),
)

_KEYS = st.sampled_from(["alpha", "beta", "gamma"])
_BYTES = st.sampled_from([b"", b"one", b"two", b"payload"])


def _assert_all_clients_settled(
    clients: list[Any],
    live: Any | None,
) -> None:
    """Every fake client is either the live one or closed exactly once."""
    for client in clients:
        assert client.close_count in (0, 1)
        if client is live:
            assert client.close_count == 0
            assert not client.closed
        else:
            assert client.close_count == 1
            assert client.closed


# ---------------------------------------------------------------------------
# Redis backend lifecycle
# ---------------------------------------------------------------------------


class _FakeRedisClient:
    def __init__(self, factory: _FakeRedisFactory) -> None:
        self.factory = factory
        self.ping_ok = not factory.fail_next_ping
        factory.fail_next_ping = False
        self.close_count = 0
        self.closed = False

    def _ensure_open(self) -> None:
        assert not self.closed, "operation used a closed fake Redis client"

    def ping(self) -> bool:
        self._ensure_open()
        return self.ping_ok

    def close(self) -> None:
        self.close_count += 1
        self.closed = True

    def set(self, key: str, data: bytes, **_kwargs: Any) -> bool:
        self._ensure_open()
        self.factory.data[key] = data
        return True

    def get(self, key: str) -> bytes | None:
        self._ensure_open()
        return self.factory.data.get(key)

    def delete(self, key: str) -> int:
        self._ensure_open()
        return 1 if self.factory.data.pop(key, None) is not None else 0


class _FakeRedisFactory:
    def __init__(self) -> None:
        self.reset()

    def reset(self) -> None:
        self.clients: list[_FakeRedisClient] = []
        self.data: dict[str, bytes] = {}
        self.fail_next_ping = False
        self.constructor_calls = 0

    def __call__(self, *_args: Any, **_kwargs: Any) -> _FakeRedisClient:
        self.constructor_calls += 1
        client = _FakeRedisClient(self)
        self.clients.append(client)
        return client


class _RedisLifecycleMachine(RuleBasedStateMachine):
    def __init__(self, factory: _FakeRedisFactory) -> None:
        super().__init__()
        factory.reset()
        self.factory = factory
        self.backend = RedisBackend(RedisSettings())
        self.storage: dict[str, bytes] = {}
        self.epoch = 0

    def _live_client(self) -> Any | None:
        generation = self.backend._generation
        return None if generation is None else generation.client

    @rule()
    def connect(self) -> None:
        before_calls = self.factory.constructor_calls
        was_connected = self.backend._generation is not None
        self.backend.connect()
        if was_connected:
            assert self.factory.constructor_calls == before_calls
        else:
            assert self.factory.constructor_calls == before_calls + 1
        assert self.backend._generation is not None
        assert self.backend._client is self.backend._generation.client
        assert self.backend._master_client is self.backend._generation.master_client
        assert self.backend.is_connected() is True

    @rule()
    def disconnect(self) -> None:
        self.backend.disconnect()
        self.epoch += 1
        assert self.backend._generation is None
        assert self.backend._client is None
        assert self.backend._master_client is None
        assert self.backend._sentinel is None
        assert self.backend._lifecycle_epoch == self.epoch
        assert self.backend.is_connected() is False

    @precondition(lambda self: self.backend._generation is None)
    @rule()
    def connect_failure(self) -> None:
        before_calls = self.factory.constructor_calls
        self.factory.fail_next_ping = True
        with pytest.raises(BackendConnectionError):
            self.backend.connect()
        assert self.factory.constructor_calls == before_calls + 1
        assert self.backend._generation is None
        assert self.backend._client is None
        assert self.backend._lifecycle_epoch == self.epoch
        assert self.backend.is_connected() is False

    @rule(key=_KEYS, data=_BYTES)
    def store(self, key: str, data: bytes) -> None:
        before_calls = self.factory.constructor_calls
        was_connected = self.backend._generation is not None
        self.backend.store(key, data)
        assert self.factory.constructor_calls == before_calls + (
            0 if was_connected else 1
        )
        self.storage[key] = data
        assert self.backend._generation is not None

    @rule(key=_KEYS)
    def retrieve(self, key: str) -> None:
        before_calls = self.factory.constructor_calls
        was_connected = self.backend._generation is not None
        assert self.backend.retrieve(key) == self.storage.get(key)
        assert self.factory.constructor_calls == before_calls + (
            0 if was_connected else 1
        )

    @rule()
    def ping(self) -> None:
        before_calls = self.factory.constructor_calls
        connected = self.backend._generation is not None
        assert self.backend.ping() is connected
        assert self.factory.constructor_calls == before_calls

    @invariant()
    def matches_reference_model(self) -> None:
        backend = self.backend
        assert backend._lifecycle_epoch == self.epoch
        assert backend._disconnecting is False
        assert backend._disconnect_owner is None
        live = self._live_client()
        _assert_all_clients_settled(self.factory.clients, live)
        generation = backend._generation
        if generation is None:
            assert backend._client is None
            assert backend._master_client is None
            assert backend._sentinel is None
        else:
            assert backend._client is generation.client
            assert backend._master_client is generation.master_client
            assert generation.accepting is True
            assert generation.active_leases == 0
            assert not generation._active_lease_tokens
        assert len(self.factory.data) == len(self.storage)
        assert sum(1 for c in self.factory.clients if not c.closed) == (
            0 if live is None else 1
        )


def test_redis_lifecycle_state_machine(monkeypatch: pytest.MonkeyPatch) -> None:
    factory = _FakeRedisFactory()
    monkeypatch.setattr(redis_module, "Redis", factory)
    run_state_machine_as_test(
        lambda: _RedisLifecycleMachine(factory),
        settings=_STATE_SETTINGS,
    )


# ---------------------------------------------------------------------------
# Memcached backend lifecycle
# ---------------------------------------------------------------------------


class _FakeMemcachedClient:
    def __init__(self, factory: _FakeMemcachedFactory) -> None:
        self.factory = factory
        self.fail_stats = factory.fail_next_stats
        factory.fail_next_stats = False
        self.close_count = 0
        self.closed = False

    def _ensure_open(self) -> None:
        assert not self.closed, "operation used a closed fake Memcached client"

    def stats(self) -> dict[str, str]:
        self._ensure_open()
        if self.fail_stats:
            raise RuntimeError("stats probe failed")
        return {}

    def close(self) -> None:
        self.close_count += 1
        self.closed = True

    def set(self, key: str, data: bytes, expire: int = 0) -> bool:
        del expire
        self._ensure_open()
        self.factory.data[key] = data
        return True

    def get(self, key: str) -> bytes | None:
        self._ensure_open()
        return self.factory.data.get(key)

    def delete(self, key: str) -> bool:
        self._ensure_open()
        return self.factory.data.pop(key, None) is not None


class _FakeMemcachedFactory:
    def __init__(self) -> None:
        self.reset()

    def reset(self) -> None:
        self.clients: list[_FakeMemcachedClient] = []
        self.data: dict[str, bytes] = {}
        self.fail_next_stats = False
        self.constructor_calls = 0

    def __call__(self, *_args: Any, **_kwargs: Any) -> _FakeMemcachedClient:
        self.constructor_calls += 1
        client = _FakeMemcachedClient(self)
        self.clients.append(client)
        return client


class _MemcachedLifecycleMachine(RuleBasedStateMachine):
    def __init__(self, factory: _FakeMemcachedFactory) -> None:
        super().__init__()
        factory.reset()
        self.factory = factory
        self.backend = MemcachedBackend(MemcachedSettings())
        self.storage: dict[str, bytes] = {}
        self.generation = 0

    def _live_client(self) -> Any | None:
        return self.backend._client

    @rule()
    def connect(self) -> None:
        before_calls = self.factory.constructor_calls
        was_connected = self.backend._client is not None
        self.backend.connect()
        if was_connected:
            assert self.factory.constructor_calls == before_calls
        else:
            assert self.factory.constructor_calls == before_calls + 1
        assert self.backend.is_connected() is True

    @rule()
    def disconnect(self) -> None:
        self.backend.disconnect()
        self.generation += 1
        assert self.backend._client is None
        assert self.backend._lifecycle_generation == self.generation
        assert self.backend.is_connected() is False

    @precondition(lambda self: self.backend._client is None)
    @rule()
    def connect_failure(self) -> None:
        before_calls = self.factory.constructor_calls
        self.factory.fail_next_stats = True
        with pytest.raises(BackendConnectionError):
            self.backend.connect()
        assert self.factory.constructor_calls == before_calls + 1
        assert self.backend._client is None
        assert self.backend._lifecycle_generation == self.generation
        assert self.backend.is_connected() is False

    @rule(key=_KEYS, data=_BYTES)
    def store(self, key: str, data: bytes) -> None:
        before_calls = self.factory.constructor_calls
        if not self.backend.is_connected():
            with pytest.raises(StorageError):
                self.backend.store(key, data)
            assert self.factory.constructor_calls == before_calls
            return
        self.backend.store(key, data)
        self.storage[key] = data

    @rule(key=_KEYS)
    def retrieve(self, key: str) -> None:
        before_calls = self.factory.constructor_calls
        if not self.backend.is_connected():
            with pytest.raises(StorageError):
                self.backend.retrieve(key)
            assert self.factory.constructor_calls == before_calls
            return
        assert self.backend.retrieve(key) == self.storage.get(key)

    @rule(key=_KEYS)
    def delete(self, key: str) -> None:
        if not self.backend.is_connected():
            with pytest.raises(StorageError):
                self.backend.delete(key)
            return
        expected = key in self.storage
        assert self.backend.delete(key) is expected
        self.storage.pop(key, None)

    @rule()
    def ping(self) -> None:
        before_calls = self.factory.constructor_calls
        assert self.backend.ping() is self.backend.is_connected()
        assert self.factory.constructor_calls == before_calls

    @invariant()
    def matches_reference_model(self) -> None:
        backend = self.backend
        assert backend._lifecycle_generation == self.generation
        assert backend._operations_in_flight == 0
        assert backend._operation_tokens == set()
        assert backend._disconnecting is False
        live = self._live_client()
        _assert_all_clients_settled(self.factory.clients, live)
        assert sum(1 for c in self.factory.clients if not c.closed) == (
            0 if live is None else 1
        )
        if live is None:
            assert backend._connection_snapshot is None
            assert backend._thread_clients == {}
        else:
            assert backend._connection_snapshot is not None
            assert set(backend._thread_clients.values()) == {live}
        assert len(self.factory.data) == len(self.storage)


def test_memcached_lifecycle_state_machine(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    factory = _FakeMemcachedFactory()
    monkeypatch.setattr(memcached_module, "MemcachedClient", factory)
    run_state_machine_as_test(
        lambda: _MemcachedLifecycleMachine(factory),
        settings=_STATE_SETTINGS,
    )


# ---------------------------------------------------------------------------
# DynamoDB backend lifecycle
# ---------------------------------------------------------------------------


class _FakeDdbClient:
    def __init__(self, factory: _FakeDdbFactory) -> None:
        self.factory = factory
        self.close_count = 0
        self.closed = False

    def _ensure_open(self) -> None:
        assert not self.closed, "operation used a closed fake DynamoDB client"

    def close(self) -> None:
        self.close_count += 1
        self.closed = True

    def describe_table(self, *, TableName: str) -> dict[str, Any]:  # noqa: N803
        del TableName
        self._ensure_open()
        return {"Table": {"TableStatus": "ACTIVE"}}

    def put_item(self, *, TableName: str, Item: dict[str, Any]) -> dict[str, Any]:  # noqa: N803
        del TableName
        self._ensure_open()
        self.factory.data[Item["pk"]] = dict(Item)
        return {}

    def get_item(
        self, *, TableName: str, Key: dict[str, Any], ConsistentRead: bool
    ) -> dict[str, Any]:  # noqa: N803
        del TableName, ConsistentRead
        self._ensure_open()
        item = self.factory.data.get(Key["pk"])
        return {} if item is None else {"Item": dict(item)}

    def delete_item(
        self, *, TableName: str, Key: dict[str, Any], ReturnValues: str
    ) -> dict[str, Any]:  # noqa: N803
        del TableName, ReturnValues
        self._ensure_open()
        item = self.factory.data.pop(Key["pk"], None)
        return {} if item is None else {"Attributes": dict(item)}


class _FakeDdbTable:
    def __init__(self, factory: _FakeDdbFactory, client: _FakeDdbClient) -> None:
        self.factory = factory
        self.client = client
        self.table_status = "ACTIVE"

    def load(self) -> None:
        if self.factory.fail_next_load:
            self.factory.fail_next_load = False
            self.client._ensure_open()
            raise RuntimeError("table load failed")

    def wait_until_exists(self) -> None:
        self.table_status = "ACTIVE"


class _FakeDdbResource:
    def __init__(self, factory: _FakeDdbFactory) -> None:
        self.factory = factory
        self.client = _FakeDdbClient(factory)
        factory.clients.append(self.client)
        self.meta = SimpleNamespace(client=self.client)

    def Table(self, _name: str) -> _FakeDdbTable:  # noqa: N802
        return _FakeDdbTable(self.factory, self.client)


class _FakeDdbSession:
    def __init__(self, factory: _FakeDdbFactory) -> None:
        self.factory = factory

    def resource(self, _service: str, **_kwargs: Any) -> _FakeDdbResource:
        self.factory.resource_calls += 1
        return _FakeDdbResource(self.factory)


class _FakeDdbFactory:
    def __init__(self) -> None:
        self.reset()

    def reset(self) -> None:
        self.clients: list[_FakeDdbClient] = []
        self.data: dict[str, dict[str, Any]] = {}
        self.fail_next_load = False
        self.resource_calls = 0

    def session(self) -> _FakeDdbSession:
        return _FakeDdbSession(self)


class _DynamoDBLifecycleMachine(RuleBasedStateMachine):
    def __init__(self, factory: _FakeDdbFactory) -> None:
        super().__init__()
        factory.reset()
        self.factory = factory
        self.backend = DynamoDBBackend(DynamoDBSettings())
        self.storage: dict[str, bytes] = {}
        self.epoch = 0

    def _live_client(self) -> Any | None:
        generation = self.backend._generation
        return None if generation is None else generation.client

    @rule()
    def connect(self) -> None:
        before = self.factory.resource_calls
        was_connected = self.backend._generation is not None
        self.backend.connect()
        if was_connected:
            assert self.factory.resource_calls == before
        else:
            assert self.factory.resource_calls == before + 1
        assert self.backend._generation is not None
        assert self.backend._resource is self.backend._generation.resource
        assert self.backend._table is self.backend._generation.table
        assert self.backend.is_connected() is True

    @rule()
    def disconnect(self) -> None:
        self.backend.disconnect()
        self.epoch += 1
        assert self.backend._generation is None
        assert self.backend._resource is None
        assert self.backend._table is None
        assert self.backend._lifecycle_epoch == self.epoch
        assert self.backend.is_connected() is False

    @precondition(lambda self: self.backend._generation is None)
    @rule()
    def connect_failure(self) -> None:
        before = self.factory.resource_calls
        self.factory.fail_next_load = True
        with pytest.raises(BackendConnectionError):
            self.backend.connect()
        assert self.factory.resource_calls == before + 1
        assert self.backend._generation is None
        assert self.backend._lifecycle_epoch == self.epoch
        assert self.backend.is_connected() is False

    @rule(key=_KEYS, data=_BYTES)
    def store(self, key: str, data: bytes) -> None:
        before = self.factory.resource_calls
        if self.backend._generation is None:
            with pytest.raises(StorageError):
                self.backend.store(key, data)
            assert self.factory.resource_calls == before
            return
        self.backend.store(key, data)
        self.storage[key] = data

    @rule(key=_KEYS)
    def retrieve(self, key: str) -> None:
        if self.backend._generation is None:
            with pytest.raises(StorageError):
                self.backend.retrieve(key)
            return
        assert self.backend.retrieve(key) == self.storage.get(key)

    @rule(key=_KEYS)
    def delete(self, key: str) -> None:
        if self.backend._generation is None:
            with pytest.raises(StorageError):
                self.backend.delete(key)
            return
        expected = key in self.storage
        assert self.backend.delete(key) is expected
        self.storage.pop(key, None)

    @rule()
    def ping(self) -> None:
        before = self.factory.resource_calls
        assert self.backend.ping() is (self.backend._generation is not None)
        assert self.factory.resource_calls == before

    @invariant()
    def matches_reference_model(self) -> None:
        backend = self.backend
        assert backend._lifecycle_epoch == self.epoch
        assert backend._disconnecting is False
        assert backend._disconnect_owner is None
        live = self._live_client()
        _assert_all_clients_settled(self.factory.clients, live)
        assert sum(1 for c in self.factory.clients if not c.closed) == (
            0 if live is None else 1
        )
        if live is not None:
            generation = backend._generation
            assert generation is not None
            assert backend._resource is generation.resource
            assert backend._table is generation.table
        assert len(self.factory.data) == len(self.storage)


def test_dynamodb_lifecycle_state_machine(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    factory = _FakeDdbFactory()
    monkeypatch.setattr(dynamodb_module.boto3.session, "Session", factory.session)
    run_state_machine_as_test(
        lambda: _DynamoDBLifecycleMachine(factory),
        settings=_STATE_SETTINGS,
    )


# ---------------------------------------------------------------------------
# MongoDB backend lifecycle
# ---------------------------------------------------------------------------


class _FakeMongoCursor:
    def __init__(self, documents: list[dict[str, Any]]) -> None:
        self._documents = documents

    def limit(self, count: int) -> Any:
        return iter(self._documents[:count])


class _FakeMongoCollection:
    def __init__(self) -> None:
        self.documents: list[dict[str, Any]] = []

    def with_options(self, **_kwargs: Any) -> _FakeMongoCollection:
        return self

    def find(
        self,
        filter_spec: dict[str, Any],
        _projection: Any = None,
    ) -> _FakeMongoCursor:
        return _FakeMongoCursor(
            [
                dict(document)
                for document in self.documents
                if all(document.get(key) == value for key, value in filter_spec.items())
            ]
        )

    def insert_one(self, document: dict[str, Any]) -> Any:
        self.documents.append(dict(document))
        return SimpleNamespace(inserted_id=document.get("_id"))

    def create_index(self, *_args: Any, **_kwargs: Any) -> str:
        return "index"

    @staticmethod
    def _matches(
        document: dict[str, Any], query: dict[str, Any], collation: Any
    ) -> bool:
        assert collation == mongodb_module.Collation(locale="simple")
        return all(
            document.get(field) == predicate["$eq"]
            for field, predicate in query.items()
        )

    def replace_one(
        self,
        filter_spec: dict[str, Any],
        document: dict[str, Any],
        *,
        upsert: bool = False,
        collation: Any,
    ) -> Any:
        for index, existing in enumerate(self.documents):
            if self._matches(existing, filter_spec, collation):
                self.documents[index] = dict(document)
                return SimpleNamespace(modified_count=1, upserted_id=None)
        if upsert:
            self.documents.append(dict(document))
        return SimpleNamespace(modified_count=0, upserted_id=None)

    def find_one(
        self,
        filter_spec: dict[str, Any],
        projection: dict[str, int] | None = None,
        *,
        collation: Any,
    ) -> dict[str, Any] | None:
        for document in self.documents:
            if self._matches(document, filter_spec, collation):
                if projection is None:
                    return dict(document)
                return {
                    key: value for key, value in document.items() if projection.get(key)
                }
        return None

    def delete_one(
        self, filter_spec: dict[str, Any], *, collation: Any
    ) -> DeleteResult:
        for index, document in enumerate(self.documents):
            if self._matches(document, filter_spec, collation):
                self.documents.pop(index)
                return DeleteResult({"n": 1}, acknowledged=True)
        return DeleteResult({"n": 0}, acknowledged=True)


class _FakeMongoDatabase:
    def __init__(self, factory: _FakeMongoFactory, name: str) -> None:
        self.factory = factory
        self.name = name

    def __getitem__(self, collection_name: str) -> _FakeMongoCollection:
        key = (self.name, collection_name)
        collection = self.factory.collections.get(key)
        if collection is None:
            collection = _FakeMongoCollection()
            self.factory.collections[key] = collection
        return collection


class _FakeMongoClient:
    def __init__(self, factory: _FakeMongoFactory) -> None:
        self.factory = factory
        self.close_count = 0
        self.closed = False
        self.admin = SimpleNamespace(command=self._admin_command)

    def _ensure_open(self) -> None:
        assert not self.closed, "operation used a closed fake MongoDB client"

    def _admin_command(self, command: str) -> dict[str, Any]:
        self._ensure_open()
        assert command == "ping"
        if self.factory.fail_next_ping:
            self.factory.fail_next_ping = False
            raise RuntimeError("ping failed")
        return {"ok": 1}

    def __getitem__(self, database_name: str) -> _FakeMongoDatabase:
        self._ensure_open()
        return _FakeMongoDatabase(self.factory, database_name)

    def close(self) -> None:
        self.close_count += 1
        self.closed = True


class _FakeMongoFactory:
    def __init__(self) -> None:
        self.reset()

    def reset(self) -> None:
        self.clients: list[_FakeMongoClient] = []
        self.collections: dict[tuple[str, str], _FakeMongoCollection] = {}
        self.fail_next_ping = False
        self.constructor_calls = 0

    def __call__(self, *_args: Any, **_kwargs: Any) -> _FakeMongoClient:
        self.constructor_calls += 1
        client = _FakeMongoClient(self)
        self.clients.append(client)
        return client


class _MongoDBLifecycleMachine(RuleBasedStateMachine):
    def __init__(self, factory: _FakeMongoFactory) -> None:
        super().__init__()
        factory.reset()
        self.factory = factory
        self.backend = MongoDBBackend(MongoDBSettings())
        self.storage: dict[str, bytes] = {}

    def _live_client(self) -> Any | None:
        return self.backend._client

    @rule()
    def connect(self) -> None:
        before = self.factory.constructor_calls
        was_connected = self.backend._client is not None
        self.backend.connect()
        if was_connected:
            assert self.factory.constructor_calls == before
        else:
            assert self.factory.constructor_calls == before + 1
        assert self.backend._client is not None
        assert self.backend._generation is not None
        assert self.backend.is_connected() is True

    @rule()
    def disconnect(self) -> None:
        self.backend.disconnect()
        assert self.backend._client is None
        assert self.backend._generation is None
        assert self.backend._db is None
        assert self.backend._queue_collection is None
        assert self.backend._set_collection is None
        assert self.backend._storage_collection is None
        assert self.backend.is_connected() is False

    @precondition(lambda self: self.backend._client is None)
    @rule()
    def connect_failure(self) -> None:
        before = self.factory.constructor_calls
        self.factory.fail_next_ping = True
        with pytest.raises(BackendConnectionError):
            self.backend.connect()
        assert self.factory.constructor_calls == before + 1
        assert self.backend._client is None
        assert self.backend._generation is None
        assert self.backend.is_connected() is False

    @rule(key=_KEYS, data=_BYTES)
    def store(self, key: str, data: bytes) -> None:
        if self.backend._client is None:
            with pytest.raises(BackendConnectionError):
                self.backend.store(key, data)
            return
        self.backend.store(key, data)
        self.storage[key] = data

    @rule(key=_KEYS)
    def retrieve(self, key: str) -> None:
        if self.backend._client is None:
            with pytest.raises(BackendConnectionError):
                self.backend.retrieve(key)
            return
        assert self.backend.retrieve(key) == self.storage.get(key)

    @rule(key=_KEYS)
    def delete(self, key: str) -> None:
        if self.backend._client is None:
            with pytest.raises(BackendConnectionError):
                self.backend.delete(key)
            return
        expected = key in self.storage
        assert self.backend.delete(key) is expected
        self.storage.pop(key, None)

    @invariant()
    def matches_reference_model(self) -> None:
        backend = self.backend
        assert backend._active_leases == 0
        assert backend._lease_tokens == set()
        assert backend._disconnecting is False
        live = self._live_client()
        _assert_all_clients_settled(self.factory.clients, live)
        assert sum(1 for c in self.factory.clients if not c.closed) == (
            0 if live is None else 1
        )
        if live is None:
            assert backend._generation is None
            assert backend._db is None
            assert backend._queue_collection is None
            assert backend._set_collection is None
            assert backend._storage_collection is None
        else:
            generation = backend._generation
            assert generation is not None
            assert generation.client is live
            assert generation.database is backend._db
            assert generation.queue_collection is backend._queue_collection
            assert generation.set_collection is backend._set_collection
            assert generation.storage_collection is backend._storage_collection


def test_mongodb_lifecycle_state_machine(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    factory = _FakeMongoFactory()
    monkeypatch.setattr(mongodb_module, "MongoClient", factory)
    run_state_machine_as_test(
        lambda: _MongoDBLifecycleMachine(factory),
        settings=_STATE_SETTINGS,
    )


# ---------------------------------------------------------------------------
# ElasticSearch backend lifecycle
# ---------------------------------------------------------------------------


class _FakeEsIndices:
    def __init__(self, factory: _FakeEsFactory) -> None:
        self.factory = factory

    def create(self, *, index: str, mappings: Any) -> dict[str, Any]:
        del mappings
        self.factory.index_creates += 1
        return {
            "acknowledged": True,
            "shards_acknowledged": True,
            "index": index,
        }

    def get_mapping(self, *, index: str) -> dict[str, Any]:
        return {index: {"mappings": {"properties": {}}}}


class _FakeEsClient:
    def __init__(self, factory: _FakeEsFactory) -> None:
        self.factory = factory
        self.transport = object()
        self.indices = _FakeEsIndices(factory)
        self.close_count = 0
        self.closed = False
        self.ping_ok = not factory.fail_next_ping
        factory.fail_next_ping = False

    def _ensure_open(self) -> None:
        assert not self.closed, "operation used a closed fake ElasticSearch client"

    def close(self) -> None:
        self.close_count += 1
        self.closed = True

    def ping(self) -> bool:
        self._ensure_open()
        return self.ping_ok

    def options(self, **_kwargs: Any) -> _FakeEsClient:
        self._ensure_open()
        return self

    def index(self, *, index: str, id: str, document: dict[str, Any]) -> dict[str, Any]:
        self._ensure_open()
        key = (index, id)
        result = "updated" if key in self.factory.docs else "created"
        self.factory.docs[key] = dict(document)
        return {
            "_index": index,
            "_id": id,
            "result": result,
            "_shards": {"total": 2, "successful": 1, "failed": 0},
        }

    def get(self, *, index: str, id: str) -> dict[str, Any]:
        self._ensure_open()
        key = (index, id)
        if key not in self.factory.docs:
            raise NotFoundError("not found", 404, {})
        return {
            "_source": dict(self.factory.docs[key]),
            "_seq_no": 0,
            "_primary_term": 1,
        }


class _FakeEsFactory:
    def __init__(self) -> None:
        self.reset()

    def reset(self) -> None:
        self.clients: list[_FakeEsClient] = []
        self.docs: dict[tuple[str, str], dict[str, Any]] = {}
        self.fail_next_ping = False
        self.constructor_calls = 0
        self.index_creates = 0

    def __call__(self, *_args: Any, **_kwargs: Any) -> _FakeEsClient:
        self.constructor_calls += 1
        client = _FakeEsClient(self)
        self.clients.append(client)
        return client


class _ElasticSearchLifecycleMachine(RuleBasedStateMachine):
    def __init__(self, factory: _FakeEsFactory) -> None:
        super().__init__()
        factory.reset()
        self.factory = factory
        self.backend = ElasticSearchBackend(ElasticSearchSettings())
        self.storage: dict[str, bytes] = {}
        self.epoch = 0

    def _live_client(self) -> Any | None:
        generation = self.backend._generation
        return None if generation is None else generation.client

    @rule()
    def connect(self) -> None:
        before = self.factory.constructor_calls
        before_indices = self.factory.index_creates
        was_connected = self.backend._generation is not None
        self.backend.connect()
        if was_connected:
            assert self.factory.constructor_calls == before
            assert self.factory.index_creates == before_indices
        else:
            assert self.factory.constructor_calls == before + 1
            assert self.factory.index_creates == before_indices + 3
        assert self.backend._generation is not None
        assert self.backend._client is self.backend._generation.client
        assert self.backend.is_connected() is True

    @rule()
    def disconnect(self) -> None:
        self.backend.disconnect()
        self.epoch += 1
        assert self.backend._generation is None
        assert self.backend._client is None
        assert self.backend._connection_snapshot is None
        assert self.backend._lifecycle_epoch == self.epoch
        assert self.backend.is_connected() is False

    @precondition(lambda self: self.backend._generation is None)
    @rule()
    def connect_failure(self) -> None:
        before = self.factory.constructor_calls
        self.factory.fail_next_ping = True
        with pytest.raises(BackendConnectionError):
            self.backend.connect()
        assert self.factory.constructor_calls == before + 1
        assert self.backend._generation is None
        assert self.backend._client is None
        assert self.backend._lifecycle_epoch == self.epoch
        assert self.backend.is_connected() is False

    @rule(key=_KEYS, data=_BYTES)
    def store(self, key: str, data: bytes) -> None:
        before = self.factory.constructor_calls
        was_connected = self.backend._generation is not None
        self.backend.store(key, data)
        assert self.factory.constructor_calls == before + (0 if was_connected else 1)
        self.storage[key] = data

    @rule(key=_KEYS)
    def retrieve(self, key: str) -> None:
        before = self.factory.constructor_calls
        was_connected = self.backend._generation is not None
        assert self.backend.retrieve(key) == self.storage.get(key)
        assert self.factory.constructor_calls == before + (0 if was_connected else 1)

    @rule()
    def ping(self) -> None:
        before = self.factory.constructor_calls
        assert self.backend.ping() is (self.backend._generation is not None)
        assert self.factory.constructor_calls == before

    @invariant()
    def matches_reference_model(self) -> None:
        backend = self.backend
        assert backend._lifecycle_epoch == self.epoch
        assert backend._active_leases == 0
        assert backend._lease_tokens == set()
        assert backend._disconnecting is False
        live = self._live_client()
        _assert_all_clients_settled(self.factory.clients, live)
        assert sum(1 for c in self.factory.clients if not c.closed) == (
            0 if live is None else 1
        )
        if live is None:
            assert backend._client is None
            assert backend._connection_snapshot is None
        else:
            generation = backend._generation
            assert generation is not None
            assert backend._client is generation.client


def test_elasticsearch_lifecycle_state_machine(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    factory = _FakeEsFactory()
    monkeypatch.setattr(elasticsearch_module, "Elasticsearch", factory)
    run_state_machine_as_test(
        lambda: _ElasticSearchLifecycleMachine(factory),
        settings=_STATE_SETTINGS,
    )


# ---------------------------------------------------------------------------
# RabbitMQ channel generation and ack/nack token settlement
# ---------------------------------------------------------------------------


class _FakeRabbitChannel:
    def __init__(self, factory: _FakeRabbitFactory) -> None:
        self.factory = factory
        self.is_open = True
        self.close_count = 0
        self.next_delivery_tag = 0
        self.ack_calls: list[int] = []
        self.nack_calls: list[int] = []
        self.publish_calls: list[bytes] = []

    @property
    def messages(self) -> deque[bytes]:
        return self.factory.broker_messages

    def _ensure_open(self) -> None:
        assert self.is_open, "operation used a closed fake RabbitMQ channel"

    def close(self) -> None:
        self.close_count += 1
        self.is_open = False

    def confirm_delivery(self) -> None:
        self._ensure_open()

    def basic_qos(self, **_kwargs: Any) -> None:
        self._ensure_open()

    def queue_declare(self, *, queue: str, **_kwargs: Any) -> Any:
        self._ensure_open()
        return SimpleNamespace(method=SimpleNamespace(message_count=len(self.messages)))

    def basic_publish(
        self,
        *,
        exchange: str,
        routing_key: str,
        body: bytes,
        properties: Any,
        mandatory: bool,
    ) -> None:
        del exchange, routing_key, properties, mandatory
        self._ensure_open()
        self.factory.broker_messages.append(body)
        self.publish_calls.append(body)
        return None

    def basic_get(self, *, queue: str, auto_ack: bool) -> tuple[Any, Any, Any]:
        del queue, auto_ack
        self._ensure_open()
        if not self.factory.broker_messages:
            return (None, None, None)
        body = self.factory.broker_messages.popleft()
        self.next_delivery_tag += 1
        return (SimpleNamespace(delivery_tag=self.next_delivery_tag), None, body)

    def basic_ack(self, *, delivery_tag: int, multiple: bool = False) -> None:
        del multiple
        self._ensure_open()
        self.ack_calls.append(delivery_tag)

    def basic_nack(self, *, delivery_tag: int, requeue: bool = True) -> None:
        del requeue
        self._ensure_open()
        self.nack_calls.append(delivery_tag)


class _FakeRabbitConnection:
    def __init__(self, factory: _FakeRabbitFactory) -> None:
        self.factory = factory
        self.is_open = True
        self.close_count = 0
        self.channels: list[_FakeRabbitChannel] = []

    def _ensure_open(self) -> None:
        assert self.is_open, "operation used a closed fake RabbitMQ connection"

    def close(self) -> None:
        self.close_count += 1
        self.is_open = False

    def channel(self) -> _FakeRabbitChannel:
        self._ensure_open()
        if self.factory.fail_next_channel:
            self.factory.fail_next_channel = False
            raise pika.exceptions.AMQPError("channel open failed")
        channel = _FakeRabbitChannel(self.factory)
        self.channels.append(channel)
        self.factory.channels.append(channel)
        return channel

    def process_data_events(self, *, time_limit: float) -> None:
        del time_limit
        self._ensure_open()


class _FakeRabbitFactory:
    def __init__(self) -> None:
        self.reset()

    def reset(self) -> None:
        self.connections: list[_FakeRabbitConnection] = []
        self.channels: list[_FakeRabbitChannel] = []
        self.broker_messages: deque[bytes] = deque()
        self.fail_next_connect = False
        self.fail_next_channel = False

    def __call__(self, _parameters: Any) -> _FakeRabbitConnection:
        if self.fail_next_connect:
            self.fail_next_connect = False
            raise pika.exceptions.AMQPError("connect failed")
        connection = _FakeRabbitConnection(self)
        self.connections.append(connection)
        return connection


class _RabbitMQLifecycleMachine(RuleBasedStateMachine):
    def __init__(self, factory: _FakeRabbitFactory) -> None:
        super().__init__()
        factory.reset()
        self.factory = factory
        self.backend = RabbitMQBackend(RabbitMQSettings())
        self.epoch = 0
        self.queue_messages: deque[bytes] = deque()
        self.tokens: list[dict[str, Any]] = []

    def _connected(self) -> bool:
        return self.backend._connection is not None

    def _live_channel(self) -> _FakeRabbitChannel | None:
        return self.backend._channel

    def _active_token_entries(self) -> list[dict[str, Any]]:
        return [
            entry
            for entry in self.tokens
            if not entry["completed"] and entry["channel"] is self._live_channel()
        ]

    @rule()
    def connect(self) -> None:
        before_connections = len(self.factory.connections)
        before_channels = len(self.factory.channels)
        was_connected = self._connected()
        self.backend.connect()
        if was_connected:
            assert len(self.factory.connections) == before_connections
        else:
            assert len(self.factory.connections) == before_connections + 1
            assert len(self.factory.channels) == before_channels + 1
        assert self._connected() is True
        assert self.backend.is_connected() is True

    @rule()
    def disconnect(self) -> None:
        self.backend.disconnect()
        self.epoch += 1
        assert self.backend._connection is None
        assert self.backend._channel is None
        assert self.backend._channel_session is None
        assert self.backend._lifecycle_epoch == self.epoch
        assert self.backend.is_connected() is False
        assert self.backend._pending_deliveries == {}

    @precondition(lambda self: not self._connected())
    @rule(stage=st.sampled_from(["connect", "channel"]))
    def connect_failure(self, stage: str) -> None:
        before_connections = len(self.factory.connections)
        if stage == "connect":
            self.factory.fail_next_connect = True
        else:
            self.factory.fail_next_channel = True
        with pytest.raises(BackendConnectionError):
            self.backend.connect()
        if stage == "connect":
            assert len(self.factory.connections) == before_connections
        else:
            assert len(self.factory.connections) == before_connections + 1
        assert not self._connected()
        assert self.backend._lifecycle_epoch == self.epoch
        assert self.backend.is_connected() is False

    @precondition(lambda self: self._connected())
    @rule(data=_BYTES)
    def push(self, data: bytes) -> None:
        self.backend.push("jobs", data)
        self.queue_messages.append(data)
        channel = self._live_channel()
        assert channel is not None
        assert list(channel.messages) == list(self.queue_messages)

    @precondition(lambda self: not self._connected())
    @rule()
    def push_disconnected_rejected(self) -> None:
        with pytest.raises(QueueError):
            self.backend.push("jobs", b"closed")

    @precondition(lambda self: self._connected())
    @rule()
    def pop_with_ack(self) -> None:
        body, token = self.backend.pop_with_ack("jobs")
        if not self.queue_messages:
            assert body is None
            assert token is None
            return
        expected = self.queue_messages.popleft()
        assert body == expected
        assert token is not None
        channel = self._live_channel()
        assert channel is not None
        self.tokens.append(
            {
                "token": token,
                "channel": channel,
                "completed": False,
                "delivery_tag": token.delivery_tag,
                "state": "pending",
            }
        )

    @precondition(lambda self: bool(self.tokens))
    @rule(
        index=st.integers(0, 20),
        action=st.sampled_from(["ack", "nack"]),
    )
    def settle(self, index: int, action: str) -> None:
        entry = self.tokens[index % len(self.tokens)]
        token = entry["token"]
        channel = entry["channel"]
        before_ack = list(channel.ack_calls)
        before_nack = list(channel.nack_calls)
        eligible = (
            not entry["completed"]
            and channel is self._live_channel()
            and self._connected()
        )
        if action == "ack":
            self.backend.ack("jobs", token=token)
        else:
            self.backend.nack("jobs", token=token)
        if eligible:
            assert not entry["completed"]
            entry["completed"] = True
            entry["state"] = "acked" if action == "ack" else "nacked"
            if action == "ack":
                assert channel.ack_calls == [*before_ack, entry["delivery_tag"]]
                assert channel.nack_calls == before_nack
            else:
                assert channel.nack_calls == [*before_nack, entry["delivery_tag"]]
                assert channel.ack_calls == before_ack
        else:
            assert channel.ack_calls == before_ack
            assert channel.nack_calls == before_nack

    @invariant()
    def matches_reference_model(self) -> None:
        backend = self.backend
        assert backend._lifecycle_epoch == self.epoch
        assert not self._connected() or self._live_channel() is not None
        for connection in self.factory.connections:
            assert connection.close_count in (0, 1)
            if self._connected() and backend._connection is connection:
                assert connection.close_count == 0
                assert connection.is_open
            else:
                assert connection.close_count == 1
                assert not connection.is_open
        live_channel = self._live_channel()
        for channel in self.factory.channels:
            assert channel.close_count in (0, 1)
            if channel is live_channel:
                assert channel.close_count == 0
                assert channel.is_open
            else:
                assert channel.close_count == 1
                assert not channel.is_open
        assert sum(1 for c in self.factory.connections if c.is_open) == (
            1 if self._connected() else 0
        )
        assert sum(1 for c in self.factory.channels if c.is_open) == (
            1 if self._connected() else 0
        )
        for entry in self.tokens:
            token = entry["token"]
            assert token._completed is entry["completed"]
        active = self._active_token_entries()
        assert len(active) == len(backend._in_flight_tags)
        assert sum(backend._pending_deliveries.values()) == len(active)
        assert list(self.factory.broker_messages) == list(self.queue_messages)


def test_rabbitmq_lifecycle_state_machine(monkeypatch: pytest.MonkeyPatch) -> None:
    factory = _FakeRabbitFactory()
    monkeypatch.setattr(rabbitmq_module.pika, "BlockingConnection", factory)
    run_state_machine_as_test(
        lambda: _RabbitMQLifecycleMachine(factory),
        settings=_STATE_SETTINGS,
    )


# ---------------------------------------------------------------------------
# SQS client generation and per-receipt token settlement
# ---------------------------------------------------------------------------

_SQS_QUEUE_URL = "https://sqs.test/queues/jobs"


class _FakeSqsBroker:
    def __init__(self) -> None:
        self.available: deque[str] = deque()
        self.in_flight: dict[str, str] = {}
        self.next_receipt = 0

    def send(self, body: str) -> None:
        self.available.append(body)

    def receive(self) -> dict[str, Any]:
        if not self.available:
            return {}
        body = self.available.popleft()
        self.next_receipt += 1
        receipt = f"receipt-{self.next_receipt}"
        self.in_flight[receipt] = body
        return {"Messages": [{"Body": body, "ReceiptHandle": receipt}]}

    def delete(self, receipt: str) -> None:
        self.in_flight.pop(receipt, None)

    def make_visible(self, receipt: str) -> None:
        body = self.in_flight.pop(receipt, None)
        if body is not None:
            self.available.append(body)


class _FakeSqsClient:
    def __init__(self, factory: _FakeSqsFactory, broker: _FakeSqsBroker) -> None:
        self.factory = factory
        self.broker = broker
        self.close_count = 0
        self.closed = False
        self.ack_calls: list[str] = []
        self.nack_calls: list[str] = []
        self.send_calls: list[str] = []

    def _ensure_open(self) -> None:
        assert not self.closed, "operation used a closed fake SQS client"

    def close(self) -> None:
        self.close_count += 1
        self.closed = True

    def get_queue_url(self, *, QueueName: str) -> dict[str, str]:  # noqa: N803
        del QueueName
        self._ensure_open()
        return {"QueueUrl": _SQS_QUEUE_URL}

    def list_queue_tags(self, *, QueueUrl: str) -> dict[str, Any]:  # noqa: N803
        del QueueUrl
        self._ensure_open()
        return {
            "Tags": {
                sqs_module._V2_QUEUE_OWNER_TAG_KEY: sqs_module._v2_queue_owner(
                    "scrapy-", "jobs"
                )
            }
        }

    def send_message(self, *, QueueUrl: str, MessageBody: str) -> dict[str, Any]:  # noqa: N803
        del QueueUrl
        self._ensure_open()
        self.broker.send(MessageBody)
        self.send_calls.append(MessageBody)
        return {"MessageId": f"msg-{len(self.send_calls)}"}

    def receive_message(
        self,
        *,
        QueueUrl: str,  # noqa: N803
        MaxNumberOfMessages: int,  # noqa: N803
        WaitTimeSeconds: int,  # noqa: N803
        VisibilityTimeout: int,  # noqa: N803
    ) -> dict[str, Any]:
        del QueueUrl, MaxNumberOfMessages, WaitTimeSeconds, VisibilityTimeout
        self._ensure_open()
        return self.broker.receive()

    def delete_message(
        self,
        *,
        QueueUrl: str,
        ReceiptHandle: str,  # noqa: N803
    ) -> dict[str, Any]:
        del QueueUrl
        self._ensure_open()
        self.ack_calls.append(ReceiptHandle)
        self.broker.delete(ReceiptHandle)
        return {}

    def change_message_visibility(
        self,
        *,
        QueueUrl: str,  # noqa: N803
        ReceiptHandle: str,  # noqa: N803
        VisibilityTimeout: int,  # noqa: N803
    ) -> dict[str, Any]:
        del QueueUrl
        self._ensure_open()
        assert VisibilityTimeout == 0
        self.nack_calls.append(ReceiptHandle)
        self.broker.make_visible(ReceiptHandle)
        return {}


class _FakeSqsSession:
    def __init__(self, factory: _FakeSqsFactory) -> None:
        self.factory = factory

    def client(self, _service: str, **_kwargs: Any) -> _FakeSqsClient:
        if self.factory.fail_next_client:
            self.factory.fail_next_client = False
            raise RuntimeError("client creation failed")
        client = _FakeSqsClient(self.factory, self.factory.broker)
        self.factory.clients.append(client)
        return client


class _FakeSqsFactory:
    def __init__(self) -> None:
        self.reset()

    def reset(self) -> None:
        self.broker = _FakeSqsBroker()
        self.clients: list[_FakeSqsClient] = []
        self.fail_next_client = False
        self.session_calls = 0

    def session(self) -> _FakeSqsSession:
        self.session_calls += 1
        return _FakeSqsSession(self)


class _SqsLifecycleMachine(RuleBasedStateMachine):
    def __init__(self, factory: _FakeSqsFactory) -> None:
        super().__init__()
        factory.reset()
        self.factory = factory
        self.backend = SqsBackend(SqsSettings())
        self.epoch = 0
        self.messages: deque[bytes] = deque()
        self.tokens: list[dict[str, Any]] = []

    def _live_client(self) -> Any | None:
        return self.backend._client

    def _current_generation_key(self) -> object | None:
        generation = self.backend._generation
        return None if generation is None else generation.key

    @rule()
    def connect(self) -> None:
        before = len(self.factory.clients)
        was_connected = self.backend._generation is not None
        self.backend.connect()
        if was_connected:
            assert len(self.factory.clients) == before
        else:
            assert len(self.factory.clients) == before + 1
        assert self.backend._generation is not None
        assert self.backend._client is self.backend._generation.client
        assert self.backend.is_connected() is True

    @rule()
    def disconnect(self) -> None:
        self.backend.disconnect()
        self.epoch += 1
        assert self.backend._generation is None
        assert self.backend._client is None
        assert self.backend._lifecycle_epoch == self.epoch
        assert self.backend._in_flight == set()
        assert self.backend._last_receipt is None
        assert self.backend.is_connected() is False

    @precondition(lambda self: self.backend._generation is None)
    @rule()
    def connect_failure(self) -> None:
        before = len(self.factory.clients)
        self.factory.fail_next_client = True
        with pytest.raises(BackendConnectionError):
            self.backend.connect()
        assert len(self.factory.clients) == before
        assert self.backend._generation is None
        assert self.backend._lifecycle_epoch == self.epoch
        assert self.backend.is_connected() is False

    @rule(data=_BYTES)
    def push(self, data: bytes) -> None:
        if self.backend._generation is None or not data:
            with pytest.raises(QueueError):
                self.backend.push("jobs", data)
            return
        self.backend.push("jobs", data)
        self.messages.append(data)

    @rule()
    def pop_with_ack(self) -> None:
        if self.backend._generation is None:
            with pytest.raises(QueueError):
                self.backend.pop_with_ack("jobs")
            return
        body, token = self.backend.pop_with_ack("jobs")
        if not self.messages:
            assert body is None
            assert token is None
            return
        expected = self.messages.popleft()
        assert body == expected
        assert token is not None
        assert token.receipt_handle in self.factory.broker.in_flight
        self.tokens.append(
            {
                "token": token,
                "receipt": token.receipt_handle,
                "generation_key": token.generation_key,
                "state": "pending",
                "body": expected,
            }
        )

    @precondition(lambda self: bool(self.tokens))
    @rule(
        index=st.integers(0, 20),
        action=st.sampled_from(["ack", "nack"]),
    )
    def settle(self, index: int, action: str) -> None:
        entry = self.tokens[index % len(self.tokens)]
        token = entry["token"]
        client = self._live_client()
        before_ack = [] if client is None else list(client.ack_calls)
        before_nack = [] if client is None else list(client.nack_calls)
        before_messages = list(self.messages)
        if action == "ack":
            self.backend.ack("jobs", token=token)
        else:
            self.backend.nack("jobs", token=token)
        current_key = self._current_generation_key()
        eligible = (
            entry["state"] == "pending" and entry["generation_key"] is current_key
        )
        if eligible:
            assert client is not None
            if action == "ack":
                assert (
                    entry["receipt"] in before_ack
                    or entry["receipt"] in client.ack_calls
                )
                assert client.ack_calls.count(entry["receipt"]) == 1
                assert client.nack_calls == before_nack
                entry["state"] = "acked"
            else:
                assert client.nack_calls.count(entry["receipt"]) == 1
                assert client.ack_calls == before_ack
                self.messages.append(entry["body"])
                entry["state"] = "nacked"
        elif entry["state"] == "pending":
            assert client is None or client.ack_calls == before_ack
            assert client is None or client.nack_calls == before_nack
            assert list(self.messages) == before_messages
            entry["state"] = "stale"
        else:
            assert client is None or client.ack_calls == before_ack
            assert client is None or client.nack_calls == before_nack
            assert list(self.messages) == before_messages

    @invariant()
    def matches_reference_model(self) -> None:
        backend = self.backend
        assert backend._lifecycle_epoch == self.epoch
        live = self._live_client()
        _assert_all_clients_settled(self.factory.clients, live)
        assert sum(1 for c in self.factory.clients if not c.closed) == (
            0 if live is None else 1
        )
        if backend._generation is not None:
            assert backend._generation.active_leases == 0
            assert backend._client is backend._generation.client
        else:
            assert backend._client is None
        for entry in self.tokens:
            assert entry["token"]._settlement_state == entry["state"]
        current_key = self._current_generation_key()
        pending_current = [
            entry
            for entry in self.tokens
            if entry["state"] == "pending"
            and entry["generation_key"] is current_key
            and current_key is not None
        ]
        assert backend._in_flight == {entry["token"] for entry in pending_current}
        assert list(self.factory.broker.available) == [
            base64.b64encode(body).decode("ascii") for body in self.messages
        ]


def test_sqs_lifecycle_state_machine(monkeypatch: pytest.MonkeyPatch) -> None:
    factory = _FakeSqsFactory()
    monkeypatch.setattr(sqs_module.boto3.session, "Session", factory.session)
    run_state_machine_as_test(
        lambda: _SqsLifecycleMachine(factory),
        settings=_STATE_SETTINGS,
    )


# ---------------------------------------------------------------------------
# BackendQueue + ring buffer strategy snapshot/restore integration
# ---------------------------------------------------------------------------


class _FakeSnapshotStorage:
    def __init__(self) -> None:
        self.data: dict[str, bytes] = {}
        self.store_calls = 0
        self.delete_calls = 0

    def store(self, key: str, data: bytes, ttl: int | None = None) -> None:
        del ttl
        self.store_calls += 1
        self.data[key] = data

    def retrieve(self, key: str) -> bytes | None:
        return self.data.get(key)

    def delete(self, key: str) -> bool:
        self.delete_calls += 1
        return self.data.pop(key, None) is not None

    def exists(self, key: str) -> bool:
        return key in self.data

    def ttl(self, key: str) -> int | None:
        del key
        return None

    def clear_storage(self, prefix: str | None = None) -> None:
        del prefix
        self.data.clear()


class _FakeQueueManager:
    def __init__(self, storage: _FakeSnapshotStorage) -> None:
        self.storage = storage

    def get_storage_backend(self) -> _FakeSnapshotStorage:
        return self.storage

    def get_queue_backend(self) -> Any:
        raise NotImplementedError("in-memory strategy only")


class _QueueStrategyIntegrationMachine(RuleBasedStateMachine):
    capacity = 3

    def __init__(self) -> None:
        super().__init__()
        self.storage = _FakeSnapshotStorage()
        self.manager = _FakeQueueManager(self.storage)
        self.items: deque[str] = deque()
        self.old_queues: list[BackendQueue] = []
        self._install_new_queue()

    def _install_new_queue(self) -> None:
        self.strategy = RingBufferQueueStrategy(
            self.manager,
            capacity=self.capacity,
            full_policy="reject",
        )
        self.queue = BackendQueue(
            self.manager,
            "q",
            queue_strategy=self.strategy,
        )
        self.closed = False

    @rule(index=st.integers(0, 4))
    def push(self, index: int) -> None:
        url = f"https://example.test/strategy-{index}"
        if self.closed:
            with pytest.raises(QueueError):
                self.queue.push(Request(url))
            return
        if len(self.items) >= self.capacity:
            with pytest.raises(QueueError):
                self.queue.push(Request(url))
            return
        self.queue.push(Request(url))
        self.items.append(url)

    @rule()
    def pop(self) -> None:
        if self.closed:
            with pytest.raises(QueueError):
                self.queue.pop()
            return
        request = self.queue.pop()
        if not self.items:
            assert request is None
            return
        expected = self.items.popleft()
        assert request is not None
        assert request.url == expected

    @rule()
    def clear(self) -> None:
        if self.closed:
            with pytest.raises(QueueError):
                self.queue.clear()
            return
        self.queue.clear()
        self.items.clear()

    @rule()
    def close(self) -> None:
        self.queue.close()
        if not self.closed:
            assert self.queue._close_complete
            assert self.storage.data
            self.closed = True
        assert self.queue._close_complete

    @precondition(lambda self: self.closed)
    @rule()
    def restore_into_fresh_queue(self) -> None:
        self.old_queues.append(self.queue)
        self._install_new_queue()
        assert list(self.items) == self._decoded_urls()
        assert len(self.queue) == len(self.items)

    def _decoded_urls(self) -> list[str]:
        urls = []
        for payload in list(self.strategy._buffer):
            decoded = self.queue._serializer.deserialize(payload)
            assert isinstance(decoded, dict)
            urls.append(decoded["url"])
        return urls

    @rule()
    def closed_operations_rejected(self) -> None:
        if not self.closed:
            return
        for operation in (
            lambda: self.queue.push(Request("https://example.test/late")),
            lambda: self.queue.pop(),
            lambda: len(self.queue),
            lambda: self.queue.clear(),
            lambda: self.queue.ack(token="late"),
            lambda: self.queue.nack(token="late"),
        ):
            with pytest.raises(QueueError):
                operation()

    @invariant()
    def matches_reference_model(self) -> None:
        queue = self.queue
        for old in self.old_queues:
            assert old._close_complete
            assert old._active_operations == 0
            assert old._active_operation_threads == {}
            assert old._accepting_operations is False
        assert queue._active_operations == 0
        assert queue._active_operation_threads == {}
        assert queue._accepting_operations is (not self.closed)
        assert queue._close_complete is self.closed
        assert self._decoded_urls() == list(self.items)
        assert len(self.strategy._buffer) == len(self.items)


def test_queue_strategy_integration_state_machine() -> None:
    run_state_machine_as_test(
        _QueueStrategyIntegrationMachine,
        settings=_STATE_SETTINGS,
    )
