"""Regression contracts for lease-acquisition and teardown interrupt windows."""

from __future__ import annotations

import threading
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any

import pytest
from elastic_transport import ApiResponseMeta, HttpHeaders, NodeConfig
from elasticsearch import RequestError

import scrapy_extension.backends.dynamodb as dynamodb_mod
import scrapy_extension.backends.memcached as memcached_mod
from scrapy_extension.backends.dynamodb import DynamoDBBackend
from scrapy_extension.backends.elasticsearch import ElasticSearchBackend
from scrapy_extension.backends.memcached import MemcachedBackend
from scrapy_extension.backends.mongodb import MongoDBBackend
from scrapy_extension.backends.redis import RedisBackend
from scrapy_extension.settings import (
    DynamoDBSettings,
    ElasticSearchSettings,
    MemcachedSettings,
    MongoDBSettings,
    RedisSettings,
)


class _InterruptingTokenSet(set[object]):
    """Set whose ``add`` delivers a control exception after an optional insert."""

    def __init__(self, interrupt: BaseException, *, insert: bool) -> None:
        super().__init__()
        self._interrupt = interrupt
        self._insert = insert
        self.add_calls = 0

    def add(self, item: object) -> None:
        self.add_calls += 1
        if self._insert:
            super().add(item)
        raise self._interrupt


class _InterruptingDepth:
    """Thread-local stand-in that interrupts one depth publication."""

    def __init__(self, interrupt: BaseException) -> None:
        object.__setattr__(self, "depth", 0)
        object.__setattr__(self, "interrupt", interrupt)
        object.__setattr__(self, "armed", True)

    def __setattr__(self, name: str, value: Any) -> None:
        object.__setattr__(self, name, value)
        if name == "depth" and value == 1 and self.armed:
            object.__setattr__(self, "armed", False)
            raise self.interrupt


def _run_in_thread(
    target: Callable[[], object],
) -> tuple[threading.Thread, list[BaseException]]:
    errors: list[BaseException] = []

    def run() -> None:
        try:
            target()
        except BaseException as error:
            errors.append(error)

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread, errors


def _join(thread: threading.Thread) -> None:
    thread.join(timeout=2.0)
    assert not thread.is_alive()


def _redis_backend(mocker: Any) -> tuple[RedisBackend, list[Any], Any]:
    clients: list[Any] = []

    def factory(*_args: object, **_kwargs: object) -> Any:
        client = mocker.MagicMock(name=f"redis-client-{len(clients)}")
        client.ping.return_value = True
        client.set.return_value = True
        clients.append(client)
        return client

    mocker.patch("scrapy_extension.backends.redis.Redis", side_effect=factory)
    backend = RedisBackend(RedisSettings())
    backend.connect()
    return backend, clients, factory


@pytest.mark.parametrize("insert", [False, True], ids=["before-insert", "after-insert"])
def test_redis_lease_acquisition_interrupt_releases_token_and_teardown(
    mocker: Any, insert: bool
) -> None:
    backend, clients, _factory = _redis_backend(mocker)
    generation = backend._generation
    assert generation is not None
    interrupt = KeyboardInterrupt("redis lease acquisition interrupted")
    tokens = _InterruptingTokenSet(interrupt, insert=insert)
    generation._active_lease_tokens = tokens

    with pytest.raises(KeyboardInterrupt) as raised:
        backend.store("key", b"value")

    assert raised.value is interrupt
    assert tokens.add_calls == 1
    assert generation.active_leases == 0
    assert int(getattr(backend._lease_local, "depth", 0)) == 0
    clients[0].set.assert_not_called()

    thread, errors = _run_in_thread(backend.disconnect)
    _join(thread)
    assert errors == []
    assert backend._disconnecting is False
    assert backend._disconnect_owner is None
    assert backend._generation is None
    clients[0].close.assert_called_once_with()


@pytest.mark.parametrize("insert", [False, True], ids=["before-insert", "after-insert"])
def test_mongodb_lease_acquisition_interrupt_releases_token_and_teardown(
    mocker: Any, insert: bool
) -> None:
    backend = MongoDBBackend(MongoDBSettings())
    client = mocker.MagicMock(name="mongodb-client")
    backend._client = client
    backend._db = mocker.MagicMock(name="mongodb-db")
    backend._queue_collection = mocker.MagicMock(name="queue-collection")
    set_collection = mocker.MagicMock(name="set-collection")
    backend._set_collection = set_collection
    backend._storage_collection = mocker.MagicMock(name="storage-collection")
    interrupt = KeyboardInterrupt("mongodb lease acquisition interrupted")
    tokens = _InterruptingTokenSet(interrupt, insert=insert)
    backend._lease_tokens = tokens

    with pytest.raises(KeyboardInterrupt) as raised:
        backend.add("seen", b"item")

    assert raised.value is interrupt
    assert tokens.add_calls == 1
    assert backend._active_leases == 0
    assert int(getattr(backend._lease_local, "depth", 0)) == 0
    set_collection.insert_one.assert_not_called()

    thread, errors = _run_in_thread(backend.disconnect)
    _join(thread)
    assert errors == []
    assert backend._disconnecting is False
    assert backend._disconnect_owner is None
    assert backend._active_leases == 0
    client.close.assert_called_once_with()


@pytest.mark.parametrize("insert", [False, True], ids=["before-insert", "after-insert"])
def test_elasticsearch_lease_acquisition_interrupt_releases_token_and_teardown(
    mocker: Any, insert: bool
) -> None:
    backend = ElasticSearchBackend(ElasticSearchSettings())
    client = mocker.MagicMock(name="es-client")
    client.options.return_value = client
    client.ping.return_value = True
    client.transport = object()
    backend._client = client
    backend._connection_snapshot = backend._capture_connection_snapshot()
    backend.connect()
    interrupt = KeyboardInterrupt("elasticsearch lease acquisition interrupted")
    tokens = _InterruptingTokenSet(interrupt, insert=insert)
    backend._lease_tokens = tokens

    with pytest.raises(KeyboardInterrupt) as raised:
        backend.store("key", b"value")

    assert raised.value is interrupt
    assert tokens.add_calls == 1
    assert backend._active_leases == 0
    assert int(getattr(backend._lease_local, "depth", 0)) == 0
    client.index.assert_not_called()

    thread, errors = _run_in_thread(backend.disconnect)
    _join(thread)
    assert errors == []
    assert backend._disconnecting is False
    assert backend._disconnect_owner is None
    assert backend._active_leases == 0
    client.close.assert_called_once_with()


@pytest.mark.parametrize("insert", [False, True], ids=["before-insert", "after-insert"])
def test_memcached_operation_interrupt_releases_token_and_teardown(
    mocker: Any, insert: bool
) -> None:
    clients: list[Any] = []

    def factory(*_args: object, **_kwargs: object) -> Any:
        client = mocker.MagicMock(name="memcached-client")
        client.stats.return_value = {}
        client.set.return_value = True
        clients.append(client)
        return client

    mocker.patch.object(memcached_mod, "MemcachedClient", side_effect=factory)
    backend = MemcachedBackend(MemcachedSettings())
    backend.connect()
    interrupt = KeyboardInterrupt("memcached operation acquisition interrupted")
    tokens = _InterruptingTokenSet(interrupt, insert=insert)
    backend._operation_tokens = tokens

    with pytest.raises(KeyboardInterrupt) as raised:
        backend.store("key", b"value")

    assert raised.value is interrupt
    assert tokens.add_calls == 1
    assert backend._operations_in_flight == 0
    assert int(getattr(backend._operation_local, "depth", 0)) == 0
    clients[0].set.assert_not_called()

    thread, errors = _run_in_thread(backend.disconnect)
    _join(thread)
    assert errors == []
    assert backend._disconnecting is False
    assert backend._disconnect_owner is None
    assert backend._operations_in_flight == 0
    clients[0].close.assert_called_once_with()


@pytest.mark.parametrize(
    "attribute",
    ["_disconnect_owner", "_disconnecting"],
)
def test_memcached_disconnect_barrier_interrupt_clears_barrier(
    mocker: Any, monkeypatch: pytest.MonkeyPatch, attribute: str
) -> None:
    clients: list[Any] = []

    def factory(*_args: object, **_kwargs: object) -> Any:
        client = mocker.MagicMock(name="memcached-client")
        client.stats.return_value = {}
        client.get.return_value = b"value"
        client.close.return_value = None
        clients.append(client)
        return client

    mocker.patch.object(memcached_mod, "MemcachedClient", side_effect=factory)
    backend = MemcachedBackend(MemcachedSettings())
    backend.connect()
    interrupt = KeyboardInterrupt("memcached disconnect barrier interrupted")
    armed = True

    def interrupting_setattr(instance: Any, name: str, value: Any) -> None:
        nonlocal armed
        object.__setattr__(instance, name, value)
        if armed and name == attribute:
            armed = False
            raise interrupt

    with monkeypatch.context() as patch:
        patch.setattr(MemcachedBackend, "__setattr__", interrupting_setattr)
        with pytest.raises(KeyboardInterrupt) as raised:
            backend.disconnect()

    assert raised.value is interrupt
    assert backend._disconnecting is False
    assert backend._disconnect_owner is None
    assert backend.retrieve("key") == b"value"
    backend.disconnect()
    assert backend.is_connected() is False
    assert all(client.close.call_count == 1 for client in clients)


def test_dynamodb_operation_depth_interrupt_restores_depth(mocker: Any) -> None:
    backend = DynamoDBBackend(DynamoDBSettings())
    resource = mocker.MagicMock(name="dynamodb-resource")
    table = mocker.MagicMock(name="dynamodb-table")
    client = resource.meta.client
    backend._generation = type(
        "Generation",
        (),
        {
            "resource": resource,
            "table": table,
            "client": client,
            "snapshot": type(
                "Snapshot",
                (),
                {"table_name": "table", "allow_unfenced_legacy_clear": False},
            )(),
        },
    )()
    backend._resource = resource
    backend._table = table
    interrupt = KeyboardInterrupt("dynamodb operation depth interrupted")
    backend._operation_local = _InterruptingDepth(interrupt)

    with pytest.raises(KeyboardInterrupt) as raised:
        backend.store("key", b"value")

    assert raised.value is interrupt
    assert getattr(backend._operation_local, "depth", -1) == 0

    backend.store("key", b"value")
    client.put_item.assert_called_once()
    backend.disconnect()
    assert backend.is_connected() is False
    client.close.assert_called_once_with()


@pytest.mark.parametrize(
    "attribute",
    ["_disconnect_owner", "_disconnecting"],
)
def test_dynamodb_disconnect_barrier_interrupt_clears_barrier(
    mocker: Any, monkeypatch: pytest.MonkeyPatch, attribute: str
) -> None:
    backend = DynamoDBBackend(DynamoDBSettings())
    resource = mocker.MagicMock(name="dynamodb-resource")
    table = mocker.MagicMock(name="dynamodb-table")
    client = resource.meta.client
    generation = type(
        "Generation",
        (),
        {
            "resource": resource,
            "table": table,
            "client": client,
            "snapshot": type(
                "Snapshot",
                (),
                {"table_name": "table", "allow_unfenced_legacy_clear": False},
            )(),
        },
    )()
    backend._generation = generation
    backend._resource = resource
    backend._table = table
    interrupt = KeyboardInterrupt("dynamodb disconnect barrier interrupted")
    armed = True

    def interrupting_setattr(instance: Any, name: str, value: Any) -> None:
        nonlocal armed
        object.__setattr__(instance, name, value)
        if armed and name == attribute:
            armed = False
            raise interrupt

    with monkeypatch.context() as patch:
        patch.setattr(DynamoDBBackend, "__setattr__", interrupting_setattr)
        with pytest.raises(KeyboardInterrupt) as raised:
            backend.disconnect()

    assert raised.value is interrupt
    assert backend._disconnecting is False
    assert backend._disconnect_owner is None
    assert backend._generation is generation
    assert backend.is_connected() is True
    client.close.assert_not_called()

    backend.disconnect()
    assert backend.is_connected() is False
    client.close.assert_called_once_with()


def test_dynamodb_publication_interrupt_rolls_back_mirrors_and_closes_candidate(
    mocker: Any,
) -> None:
    backend = DynamoDBBackend(DynamoDBSettings())
    resource = mocker.MagicMock(name="dynamodb-resource")
    table = mocker.MagicMock(name="dynamodb-table")
    table.load.return_value = None
    table.table_status = "ACTIVE"
    resource.Table.return_value = table
    table.meta.client = resource.meta.client
    session = mocker.MagicMock()
    session.resource.return_value = resource
    mocker.patch.object(dynamodb_mod.boto3.session, "Session", return_value=session)
    interrupt = KeyboardInterrupt("dynamodb publication interrupted")
    original_setattr = DynamoDBBackend.__setattr__

    def interrupting_setattr(instance: Any, name: str, value: Any) -> None:
        original_setattr(instance, name, value)
        if name == "_table" and value is table:
            raise interrupt

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(DynamoDBBackend, "__setattr__", interrupting_setattr)
        with pytest.raises(KeyboardInterrupt) as raised:
            backend.connect()

    assert raised.value is interrupt
    assert backend._generation is None
    assert backend._resource is None
    assert backend._table is None
    assert backend.is_connected() is False
    resource.meta.client.close.assert_called_once_with()


def test_dynamodb_publication_interrupt_after_commit_preserves_live_generation(
    mocker: Any,
) -> None:
    backend = DynamoDBBackend(DynamoDBSettings())
    resource = mocker.MagicMock(name="dynamodb-resource")
    table = mocker.MagicMock(name="dynamodb-table")
    table.load.return_value = None
    table.table_status = "ACTIVE"
    resource.Table.return_value = table
    table.meta.client = resource.meta.client
    session = mocker.MagicMock()
    session.resource.return_value = resource
    mocker.patch.object(dynamodb_mod.boto3.session, "Session", return_value=session)
    interrupt = KeyboardInterrupt("dynamodb publication committed then interrupted")
    original_setattr = DynamoDBBackend.__setattr__

    def interrupting_setattr(instance: Any, name: str, value: Any) -> None:
        original_setattr(instance, name, value)
        if name == "_generation" and value is not None:
            raise interrupt

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(DynamoDBBackend, "__setattr__", interrupting_setattr)
        with pytest.raises(KeyboardInterrupt) as raised:
            backend.connect()

    assert raised.value is interrupt
    assert backend._generation is not None
    assert backend._resource is resource
    assert backend._table is table
    assert backend.is_connected() is True
    resource.meta.client.close.assert_not_called()

    backend.disconnect()
    assert backend.is_connected() is False
    resource.meta.client.close.assert_called_once_with()


def _request_error(body: object) -> RequestError:
    meta = ApiResponseMeta(
        status=400,
        http_version="1.1",
        headers=HttpHeaders(),
        duration=0.0,
        node=NodeConfig("http", "localhost", 9200),
    )
    return RequestError("static test", meta, body)


def _created(index: str) -> dict[str, Any]:
    return {
        "acknowledged": True,
        "shards_acknowledged": True,
        "index": index,
    }


def _logical_keyword_mapping() -> dict[str, Any]:
    return {
        "type": "text",
        "fields": {"keyword": {"type": "keyword", "ignore_above": 256}},
    }


def _es_mapping_backend(
    mocker: Any,
) -> tuple[ElasticSearchBackend, Any, dict[str, str]]:
    backend = ElasticSearchBackend(ElasticSearchSettings())
    snapshot = backend._capture_connection_snapshot()
    backend._connection_snapshot = snapshot
    client = mocker.MagicMock(name="es-client")
    client.options.return_value = client
    client.ping.return_value = True
    client.transport = object()
    names = {
        snapshot.queue_index: "queue",
        snapshot.set_index: "set",
        snapshot.storage_index: "storage",
    }
    return backend, client, names


def test_elasticsearch_existing_legacy_mapping_emits_non_destructive_warning(
    mocker: Any,
) -> None:
    backend, client, names = _es_mapping_backend(mocker)
    queue_index = next(name for name, kind in names.items() if kind == "queue")
    client.indices.create.side_effect = [
        _request_error({"error": {"type": "resource_already_exists_exception"}}),
        *(_created(name) for name in names if name != queue_index),
    ]
    client.indices.get_mapping.return_value = SimpleNamespace(
        body={
            queue_index: {
                "mappings": {
                    "properties": {
                        "queue_name": {"type": "long"},
                        "priority": {"type": "long"},
                        "created_at": {"type": "date"},
                    }
                }
            }
        }
    )
    warning = mocker.patch(
        "scrapy_extension.backends.elasticsearch.logger.warning",
    )

    backend._ensure_indices(client=client)

    client.indices.create.assert_called()
    assert client.indices.create.call_count == 3
    client.indices.get_mapping.assert_called_once_with(index=queue_index)
    warning.assert_called_once()
    assert "queue_name" in warning.call_args.args[2]
    assert "priority" in warning.call_args.args[2]


def test_elasticsearch_compatible_existing_mappings_emit_no_warning(
    mocker: Any,
) -> None:
    backend, client, names = _es_mapping_backend(mocker)
    client.indices.create.side_effect = [
        _request_error({"error": {"type": "resource_already_exists_exception"}})
        for _ in names
    ]
    properties = {
        "queue_name": _logical_keyword_mapping(),
        "set_name": _logical_keyword_mapping(),
        "key": _logical_keyword_mapping(),
        "priority": {"type": "double"},
        "created_at": {"type": "date"},
        "expireAt": {"type": "date"},
    }

    def get_mapping(*, index: str) -> SimpleNamespace:
        return SimpleNamespace(body={index: {"mappings": {"properties": properties}}})

    client.indices.get_mapping.side_effect = get_mapping
    warning = mocker.patch(
        "scrapy_extension.backends.elasticsearch.logger.warning",
    )

    backend._ensure_indices(client=client)

    assert client.indices.get_mapping.call_count == 3
    warning.assert_not_called()


def test_elasticsearch_mapping_drift_probe_failure_is_ignored(mocker: Any) -> None:
    backend, client, names = _es_mapping_backend(mocker)
    client.indices.create.side_effect = [
        _request_error({"error": {"type": "resource_already_exists_exception"}}),
        *(_created(name) for name in list(names)[1:]),
    ]
    client.indices.get_mapping.side_effect = RuntimeError("mapping endpoint down")
    warning = mocker.patch(
        "scrapy_extension.backends.elasticsearch.logger.warning",
    )

    backend._ensure_indices(client=client)

    assert client.indices.create.call_count == 3
    warning.assert_not_called()


def test_elasticsearch_empty_legacy_index_warns_for_missing_logical_name_fields(
    mocker: Any,
) -> None:
    backend, client, names = _es_mapping_backend(mocker)
    queue_index = next(name for name, kind in names.items() if kind == "queue")
    client.indices.create.side_effect = [
        _request_error({"error": {"type": "resource_already_exists_exception"}}),
        *(_created(name) for name in names if name != queue_index),
    ]
    client.indices.get_mapping.return_value = {queue_index: {"mappings": {}}}
    warning = mocker.patch(
        "scrapy_extension.backends.elasticsearch.logger.warning",
    )

    backend._ensure_indices(client=client)

    warning.assert_called_once()
    assert "queue_name" in warning.call_args.args[2]
