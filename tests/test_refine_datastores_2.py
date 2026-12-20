"""Regression contracts for datastore lifecycle and response validation gaps."""

from __future__ import annotations

import threading
from types import SimpleNamespace
from typing import Any

import pytest

import scrapy_extension.backends.memcached as memcached_mod
from scrapy_extension.backends.memcached import MemcachedBackend
from scrapy_extension.backends.mongodb import MongoDBBackend, _MongoDBGeneration
from scrapy_extension.backends.redis import RedisBackend
from scrapy_extension.exceptions import StorageError
from scrapy_extension.settings import (
    MemcachedSettings,
    MongoDBMode,
    MongoDBSettings,
    RedisSettings,
)


class _IdentityOnlyMemcachedClient:
    """Driver handle whose equality must never be consulted during teardown."""

    __hash__ = object.__hash__

    def __init__(self) -> None:
        self.closed = 0

    def __eq__(self, other: object) -> bool:
        raise AssertionError("driver equality must not be used during disconnect")

    def __ne__(self, other: object) -> bool:
        raise AssertionError("driver equality must not be used during disconnect")

    def stats(self) -> dict[str, str]:
        return {}

    def get(self, _key: str) -> bytes:
        return b"value"

    def close(self) -> None:
        self.closed += 1


class _InterruptingThreadClients(dict[int, Any]):
    """Mapping that delivers a process-control exception on publication."""

    def __init__(self, interrupt: KeyboardInterrupt) -> None:
        super().__init__()
        self._interrupt = interrupt

    def __setitem__(self, key: int, value: Any) -> None:
        raise self._interrupt


def test_memcached_disconnect_closes_distinct_clients_without_equality(
    mocker: Any,
) -> None:
    clients: list[_IdentityOnlyMemcachedClient] = []

    def factory(*_args: object, **_kwargs: object) -> _IdentityOnlyMemcachedClient:
        client = _IdentityOnlyMemcachedClient()
        clients.append(client)
        return client

    mocker.patch.object(memcached_mod, "MemcachedClient", side_effect=factory)
    backend = MemcachedBackend(MemcachedSettings())
    backend.connect()
    assert len(clients) == 1

    worker_errors: list[BaseException] = []

    def retrieve() -> None:
        try:
            assert backend.retrieve("key") == b"value"
        except BaseException as error:  # pragma: no cover - assertion aid
            worker_errors.append(error)

    worker = threading.Thread(target=retrieve)
    worker.start()
    worker.join(timeout=2.0)

    assert not worker.is_alive()
    assert worker_errors == []
    assert len(clients) == 2

    backend.disconnect()

    assert backend.is_connected() is False
    assert [client.closed for client in clients] == [1, 1]


def test_memcached_publish_interrupt_before_ownership_rolls_back_and_reconnects(
    mocker: Any,
) -> None:
    first = mocker.MagicMock(name="first-client")
    first.stats.return_value = {}
    second = mocker.MagicMock(name="second-client")
    second.stats.return_value = {}
    mocker.patch.object(memcached_mod, "MemcachedClient", side_effect=[first, second])
    backend = MemcachedBackend(MemcachedSettings())
    interrupt = KeyboardInterrupt("memcached publication interrupted")
    backend._thread_clients = _InterruptingThreadClients(interrupt)  # type: ignore[assignment]

    with pytest.raises(KeyboardInterrupt) as raised:
        backend.connect()

    assert raised.value is interrupt
    assert backend._client is None
    assert backend._connection_snapshot is None
    assert backend._thread_clients == {}
    assert backend.is_connected() is False
    first.close.assert_called_once_with()
    second.close.assert_not_called()

    backend._thread_clients = {}
    backend.connect()
    assert backend._client is second
    assert backend.is_connected() is True
    first.close.assert_called_once_with()
    second.close.assert_not_called()
    backend.disconnect()
    second.close.assert_called_once_with()


def test_memcached_publish_interrupt_after_ownership_preserves_live_generation(
    mocker: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    client = mocker.MagicMock(name="client")
    client.stats.return_value = {}
    mocker.patch.object(memcached_mod, "MemcachedClient", return_value=client)
    backend = MemcachedBackend(MemcachedSettings())
    interrupt = KeyboardInterrupt("memcached post-publication interrupt")

    def interrupting_setattr(instance: Any, name: str, value: Any) -> None:
        object.__setattr__(instance, name, value)
        if name == "_client" and value is client:
            raise interrupt

    with monkeypatch.context() as patch:
        patch.setattr(MemcachedBackend, "__setattr__", interrupting_setattr)
        with pytest.raises(KeyboardInterrupt) as raised:
            backend.connect()

    assert raised.value is interrupt
    assert backend._client is client
    assert backend._connection_snapshot is not None
    assert backend.is_connected() is True
    assert client in backend._thread_clients.values()
    client.close.assert_not_called()

    backend.disconnect()
    client.close.assert_called_once_with()


def _mongo_generation(mocker: Any, label: str) -> tuple[Any, Any, Any, Any, Any]:
    client = mocker.MagicMock(name=f"{label}-client")
    client.admin.command.return_value = {"ok": 1}
    database = mocker.MagicMock(name=f"{label}-database")
    queue_collection = mocker.MagicMock(name=f"{label}-queue-collection")
    set_collection = mocker.MagicMock(name=f"{label}-set-collection")
    storage_collection = mocker.MagicMock(name=f"{label}-storage-collection")
    generation = _MongoDBGeneration(
        client,
        database,
        queue_collection,
        set_collection,
        storage_collection,
    )
    return generation, client, queue_collection, set_collection, storage_collection


def _mongo_snapshot() -> Any:
    return SimpleNamespace(
        mode=MongoDBMode.STANDALONE,
        read_preference="primary",
    )


def test_mongodb_connect_publish_interrupt_before_ownership_rolls_back_and_reconnects(
    mocker: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    backend = MongoDBBackend(MongoDBSettings())
    generation, client, queue_collection, _set_kind, _storage = _mongo_generation(
        mocker, "first"
    )
    snapshot = _mongo_snapshot()
    mocker.patch.object(
        backend,
        "_connect",
        return_value=(generation, snapshot, {"host": "example"}),
    )
    interrupt = KeyboardInterrupt("mongodb publication interrupted")

    def interrupting_setattr(instance: Any, name: str, value: Any) -> None:
        object.__setattr__(instance, name, value)
        if name == "_queue_collection" and value is queue_collection:
            raise interrupt

    with monkeypatch.context() as patch:
        patch.setattr(MongoDBBackend, "__setattr__", interrupting_setattr)
        with pytest.raises(KeyboardInterrupt) as raised:
            backend.connect()

    assert raised.value is interrupt
    assert backend._generation is None
    assert backend._client is None
    assert backend._db is None
    assert backend._queue_collection is None
    assert backend._set_collection is None
    assert backend._storage_collection is None
    assert backend._client_kwargs is None
    assert backend._read_preference is None
    assert backend._connecting is False
    assert backend._connect_owner is None
    assert backend._active_leases == 0
    client.close.assert_called_once_with()
    assert backend.is_connected() is False

    second_generation, second_client, second_queue, _, _ = _mongo_generation(
        mocker, "second"
    )
    mocker.patch.object(
        backend,
        "_connect",
        return_value=(second_generation, _mongo_snapshot(), {"host": "example"}),
    )
    backend.connect()

    assert backend._generation is second_generation
    assert backend._client is second_client
    assert backend._queue_collection is second_queue
    assert backend._read_preference == "primary"
    assert backend._connecting is False
    assert backend._connect_owner is None
    assert backend.is_connected() is True
    client.close.assert_called_once_with()
    second_client.close.assert_not_called()
    backend.disconnect()
    second_client.close.assert_called_once_with()


def test_mongodb_connect_publish_interrupt_after_ownership_preserves_live_generation(
    mocker: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    backend = MongoDBBackend(MongoDBSettings())
    generation, client, queue_collection, set_collection, storage_collection = (
        _mongo_generation(mocker, "live")
    )
    mocker.patch.object(
        backend,
        "_connect",
        return_value=(generation, _mongo_snapshot(), {"host": "example"}),
    )
    interrupt = KeyboardInterrupt("mongodb post-publication interrupt")

    def interrupting_setattr(instance: Any, name: str, value: Any) -> None:
        object.__setattr__(instance, name, value)
        if name == "_client" and value is client:
            raise interrupt

    with monkeypatch.context() as patch:
        patch.setattr(MongoDBBackend, "__setattr__", interrupting_setattr)
        with pytest.raises(KeyboardInterrupt) as raised:
            backend.connect()

    assert raised.value is interrupt
    assert backend._generation is generation
    assert backend._client is client
    assert backend._queue_collection is queue_collection
    assert backend._set_collection is set_collection
    assert backend._storage_collection is storage_collection
    assert backend._client_kwargs == {"host": "example"}
    assert backend._read_preference == "primary"
    assert backend._connecting is False
    assert backend._connect_owner is None
    assert backend._active_leases == 0
    client.close.assert_not_called()
    assert backend.is_connected() is True

    backend.disconnect()
    client.close.assert_called_once_with()


@pytest.mark.parametrize("response", [True, 30.0, "30", None, [], object()])
def test_redis_ttl_rejects_malformed_driver_response(
    mocker: Any, response: object
) -> None:
    client = mocker.MagicMock(name="redis-client")
    client.ping.return_value = True
    mocker.patch("scrapy_extension.backends.redis.Redis", return_value=client)
    backend = RedisBackend(RedisSettings())
    backend.connect()
    client.ttl.return_value = response

    with pytest.raises(StorageError) as exc_info:
        backend.ttl("item")

    error = exc_info.value
    assert str(error) == "Redis storage TTL read failed."
    assert error.operation == "ttl"
    assert error.key is None
    assert error.__cause__ is None
    assert error.__context__ is None
    client.ttl.assert_called_once_with("scrapy-extension:storage:item")


@pytest.mark.parametrize(
    ("response", "expected"),
    [(-2, None), (-1, None), (0, 0), (17, 17)],
)
def test_redis_ttl_preserves_integer_reply_semantics(
    mocker: Any, response: int, expected: int | None
) -> None:
    client = mocker.MagicMock(name="redis-client")
    client.ping.return_value = True
    mocker.patch("scrapy_extension.backends.redis.Redis", return_value=client)
    backend = RedisBackend(RedisSettings())
    backend.connect()
    client.ttl.return_value = response

    assert backend.ttl("item") == expected
