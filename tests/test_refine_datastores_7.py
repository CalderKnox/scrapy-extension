"""Regression contracts for connect-fence and re-entrancy interruption windows."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

import scrapy_extension.backends.dynamodb as dynamodb_mod
import scrapy_extension.backends.memcached as memcached_mod
from scrapy_extension.backends.dynamodb import DynamoDBBackend
from scrapy_extension.backends.elasticsearch import ElasticSearchBackend
from scrapy_extension.backends.memcached import MemcachedBackend
from scrapy_extension.backends.mongodb import MongoDBBackend, _MongoDBGeneration
from scrapy_extension.backends.redis import RedisBackend
from scrapy_extension.settings import (
    DynamoDBSettings,
    ElasticSearchSettings,
    MemcachedSettings,
    MongoDBMode,
    MongoDBSettings,
    RedisSettings,
)


class _InterruptingDepth:
    """Thread-local stand-in that interrupts the initial depth publication."""

    def __init__(self, interrupt: BaseException) -> None:
        object.__setattr__(self, "depth", 0)
        object.__setattr__(self, "interrupt", interrupt)
        object.__setattr__(self, "armed", True)

    def __setattr__(self, name: str, value: Any) -> None:
        object.__setattr__(self, name, value)
        if name == "depth" and value == 1 and self.armed:
            object.__setattr__(self, "armed", False)
            raise self.interrupt


def _mongo_snapshot() -> Any:
    return SimpleNamespace(mode=MongoDBMode.STANDALONE, read_preference="primary")


def _mongo_generation(mocker: Any) -> tuple[_MongoDBGeneration, Any]:
    client = mocker.MagicMock(name="mongodb-client")
    client.admin.command.return_value = {"ok": 1}
    generation = _MongoDBGeneration(
        client,
        mocker.MagicMock(name="mongodb-database"),
        mocker.MagicMock(name="queue-collection"),
        mocker.MagicMock(name="set-collection"),
        mocker.MagicMock(name="storage-collection"),
    )
    return generation, client


def _patch_mongo_connect(
    mocker: Any, backend: MongoDBBackend, generation: _MongoDBGeneration
) -> None:
    mocker.patch.object(
        backend,
        "_connect",
        return_value=(generation, _mongo_snapshot(), {"host": "example"}),
    )


def test_mongodb_connect_cache_refresh_interrupt_does_not_strand_startup_fence(
    mocker: Any,
) -> None:
    backend = MongoDBBackend(MongoDBSettings())
    interrupt = KeyboardInterrupt("mongodb cache refresh interrupted")

    def failing_refresh() -> None:
        raise interrupt

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(backend, "_refresh_connection_cache", failing_refresh)
        with pytest.raises(KeyboardInterrupt) as raised:
            backend.connect()

    assert raised.value is interrupt
    assert backend._connecting is False
    assert backend._connect_owner is None
    assert backend._client is None
    assert backend.is_connected() is False

    generation, client = _mongo_generation(mocker)
    _patch_mongo_connect(mocker, backend, generation)
    backend.connect()
    assert backend._generation is generation
    assert backend._connecting is False
    assert backend._connect_owner is None
    backend.disconnect()
    client.close.assert_called_once_with()


def test_mongodb_connect_fence_claim_interrupt_clears_fence(mocker: Any) -> None:
    backend = MongoDBBackend(MongoDBSettings())
    interrupt = KeyboardInterrupt("mongodb fence claim interrupted")

    def interrupting_setattr(instance: Any, name: str, value: Any) -> None:
        object.__setattr__(instance, name, value)
        if instance is backend and name == "_connecting" and value is True:
            raise interrupt

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(MongoDBBackend, "__setattr__", interrupting_setattr)
        with pytest.raises(KeyboardInterrupt) as raised:
            backend.connect()

    assert raised.value is interrupt
    assert backend._connecting is False
    assert backend._connect_owner is None
    assert backend._client is None

    generation, client = _mongo_generation(mocker)
    _patch_mongo_connect(mocker, backend, generation)
    backend.connect()
    assert backend._generation is generation
    assert backend.is_connected() is True
    backend.disconnect()
    client.close.assert_called_once_with()


def _es_client(mocker: Any) -> Any:
    client = mocker.MagicMock(name="es-client")
    client.options.return_value = client
    client.ping.return_value = True
    client.transport = object()

    def create(**kwargs: Any) -> dict[str, Any]:
        return {
            "acknowledged": True,
            "shards_acknowledged": True,
            "index": kwargs["index"],
        }

    client.indices.create.side_effect = create
    return client


def test_elasticsearch_connect_fence_claim_interrupt_clears_fence(mocker: Any) -> None:
    backend = ElasticSearchBackend(ElasticSearchSettings())
    interrupt = KeyboardInterrupt("elasticsearch fence claim interrupted")

    def interrupting_setattr(instance: Any, name: str, value: Any) -> None:
        object.__setattr__(instance, name, value)
        if instance is backend and name == "_connecting" and value is True:
            raise interrupt

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(ElasticSearchBackend, "__setattr__", interrupting_setattr)
        with pytest.raises(KeyboardInterrupt) as raised:
            backend.connect()

    assert raised.value is interrupt
    assert backend._connecting is False
    assert backend._connect_owner is None
    assert backend._client is None
    assert backend._generation is None

    client = _es_client(mocker)
    mocker.patch(
        "scrapy_extension.backends.elasticsearch.Elasticsearch", return_value=client
    )
    backend.connect()
    assert backend.is_connected() is True
    backend.disconnect()
    client.close.assert_called_once_with()


def test_elasticsearch_connect_cleanup_retries_and_preserves_primary_interrupt(
    mocker: Any,
) -> None:
    backend = ElasticSearchBackend(ElasticSearchSettings())
    primary = KeyboardInterrupt("elasticsearch ping interrupted")
    cleanup_interrupt = KeyboardInterrupt("elasticsearch cleanup interrupted")
    client = _es_client(mocker)
    client.ping.side_effect = primary
    mocker.patch(
        "scrapy_extension.backends.elasticsearch.Elasticsearch", return_value=client
    )
    armed = True

    def interrupting_setattr(instance: Any, name: str, value: Any) -> None:
        nonlocal armed
        if instance is backend and armed and name == "_connect_owner" and value is None:
            armed = False
            raise cleanup_interrupt
        object.__setattr__(instance, name, value)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(ElasticSearchBackend, "__setattr__", interrupting_setattr)
        with pytest.raises(KeyboardInterrupt) as raised:
            backend.connect()

    assert raised.value is primary
    assert backend._connecting is False
    assert backend._connect_owner is None
    assert backend._generation is None
    client.close.assert_called_once_with()


def test_redis_connect_depth_interrupt_does_not_wedge_thread(mocker: Any) -> None:
    client = mocker.MagicMock(name="redis-client")
    client.ping.return_value = True
    mocker.patch("scrapy_extension.backends.redis.Redis", return_value=client)
    backend = RedisBackend(RedisSettings())
    interrupt = KeyboardInterrupt("redis connect depth interrupted")
    backend._connect_local = _InterruptingDepth(interrupt)

    with pytest.raises(KeyboardInterrupt) as raised:
        backend.connect()

    assert raised.value is interrupt
    assert getattr(backend._connect_local, "depth", -1) == 0
    backend.connect()
    assert backend.is_connected() is True
    backend.disconnect()
    client.close.assert_called_once_with()


def test_memcached_connect_depth_interrupt_does_not_wedge_thread(mocker: Any) -> None:
    clients: list[Any] = []

    def factory(*_args: object, **_kwargs: object) -> Any:
        client = mocker.MagicMock(name="memcached-client")
        client.stats.return_value = {}
        clients.append(client)
        return client

    mocker.patch.object(memcached_mod, "MemcachedClient", side_effect=factory)
    backend = MemcachedBackend(MemcachedSettings())
    interrupt = KeyboardInterrupt("memcached connect depth interrupted")
    backend._connect_local = _InterruptingDepth(interrupt)

    with pytest.raises(KeyboardInterrupt) as raised:
        backend.connect()

    assert raised.value is interrupt
    assert getattr(backend._connect_local, "depth", -1) == 0
    backend.connect()
    assert backend.is_connected() is True
    assert len(clients) == 1
    backend.disconnect()
    clients[0].close.assert_called_once_with()


def test_dynamodb_connect_depth_interrupt_does_not_wedge_thread(mocker: Any) -> None:
    resource = mocker.MagicMock(name="dynamodb-resource")
    table = mocker.MagicMock(name="dynamodb-table")
    table.load.return_value = None
    table.table_status = "ACTIVE"
    resource.Table.return_value = table
    table.meta.client = resource.meta.client
    session = mocker.MagicMock(name="dynamodb-session")
    session.resource.return_value = resource
    mocker.patch.object(dynamodb_mod.boto3.session, "Session", return_value=session)
    backend = DynamoDBBackend(DynamoDBSettings())
    interrupt = KeyboardInterrupt("dynamodb connect depth interrupted")
    backend._connect_local = _InterruptingDepth(interrupt)

    with pytest.raises(KeyboardInterrupt) as raised:
        backend.connect()

    assert raised.value is interrupt
    assert getattr(backend._connect_local, "depth", -1) == 0
    backend.connect()
    assert backend.is_connected() is True
    backend.disconnect()
    resource.meta.client.close.assert_called_once_with()
