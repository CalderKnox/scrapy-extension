"""Regression contracts for datastore push validation and Memcached teardown."""

from __future__ import annotations

import threading
import traceback
from collections.abc import Callable
from contextlib import contextmanager
from typing import Any

import pytest

import scrapy_extension.backends.memcached as memcached_mod
from scrapy_extension.backends.elasticsearch import ElasticSearchBackend
from scrapy_extension.backends.memcached import MemcachedBackend
from scrapy_extension.backends.mongodb import MongoDBBackend
from scrapy_extension.backends.redis import RedisBackend
from scrapy_extension.exceptions import StorageError
from scrapy_extension.settings import (
    ElasticSearchSettings,
    MemcachedSettings,
    MongoDBSettings,
    RedisSettings,
)

_INVALID_PRIORITIES = [
    pytest.param(True, id="true"),
    pytest.param(False, id="false"),
    pytest.param("1", id="text"),
    pytest.param(float("nan"), id="nan"),
    pytest.param(float("inf"), id="positive-infinity"),
    pytest.param(float("-inf"), id="negative-infinity"),
    pytest.param(10**400, id="overflowing-int"),
]
_PRIORITY_MESSAGE = "priority must be a finite non-boolean number"


def _run_in_thread(
    target: Callable[[], object],
) -> tuple[threading.Thread, list[BaseException]]:
    errors: list[BaseException] = []

    def run() -> None:
        try:
            target()
        except BaseException as error:
            errors.append(error)

    thread = threading.Thread(target=run)
    thread.start()
    return thread, errors


def _redis_backend(mocker: Any) -> tuple[RedisBackend, Any, Any]:
    client = mocker.MagicMock(name="redis-client")
    client.ping.return_value = True
    constructor = mocker.patch(
        "scrapy_extension.backends.redis.Redis", return_value=client
    )
    return RedisBackend(RedisSettings()), client, constructor


def _elasticsearch_backend(mocker: Any) -> tuple[ElasticSearchBackend, Any]:
    backend = ElasticSearchBackend(ElasticSearchSettings())
    client = mocker.MagicMock(name="elasticsearch-client")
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


def _memcached_backend(
    mocker: Any, *, get_side_effect: Callable[[str], bytes] | None = None
) -> tuple[MemcachedBackend, list[Any]]:
    backend = MemcachedBackend(MemcachedSettings(allow_flush_all=True))
    clients: list[Any] = []

    def factory(*_args: object, **_kwargs: object) -> Any:
        client = mocker.MagicMock(name="memcached-client")
        client.stats.return_value = {}
        client.set.return_value = True
        client.flush_all.return_value = True
        client.get.return_value = b"value"
        if get_side_effect is not None:
            client.get.side_effect = get_side_effect
        clients.append(client)
        return client

    mocker.patch.object(memcached_mod, "MemcachedClient", side_effect=factory)
    backend.connect()
    return backend, clients


@pytest.mark.parametrize("priority", _INVALID_PRIORITIES)
def test_redis_push_rejects_invalid_priority_before_io(
    mocker: Any, priority: object
) -> None:
    backend, client, constructor = _redis_backend(mocker)

    with pytest.raises(ValueError, match=_PRIORITY_MESSAGE):
        backend.push("jobs", b"payload", priority=priority)  # type: ignore[arg-type]

    constructor.assert_not_called()
    client.register_script.assert_not_called()


def test_redis_push_accepts_keyword_item_and_finite_priority(mocker: Any) -> None:
    backend, client, _constructor = _redis_backend(mocker)
    script = mocker.MagicMock()
    client.register_script.return_value = script

    backend.push("jobs", item=b"payload", priority=1.5)

    assert script.call_args.kwargs["args"][1] == -1.5


@pytest.mark.parametrize("priority", _INVALID_PRIORITIES)
def test_elasticsearch_push_rejects_invalid_priority_before_io(
    mocker: Any, priority: object
) -> None:
    backend, client = _elasticsearch_backend(mocker)

    with pytest.raises(ValueError, match=_PRIORITY_MESSAGE):
        backend.push("jobs", b"payload", priority=priority)  # type: ignore[arg-type]

    client.index.assert_not_called()


def test_elasticsearch_push_accepts_keyword_item_and_finite_priority(
    mocker: Any,
) -> None:
    backend, client = _elasticsearch_backend(mocker)

    backend.push("jobs", item=b"payload", priority=1.5)

    assert client.index.call_args.kwargs["document"]["priority"] == -1.5


def test_mongodb_push_accepts_public_keyword_item(mocker: Any) -> None:
    backend = MongoDBBackend(MongoDBSettings())
    queue_collection = mocker.MagicMock(name="queue-collection")
    backend._queue_collection = queue_collection
    backend._set_collection = mocker.MagicMock(name="set-collection")
    backend._storage_collection = mocker.MagicMock(name="storage-collection")

    backend.push("jobs", item=b"payload", priority=2.0)

    document = queue_collection.insert_one.call_args.args[0]
    assert document["item"] == b"payload"
    assert document["priority"] == -2.0


def test_memcached_clear_storage_admitted_before_disconnect_completes(
    mocker: Any,
) -> None:
    backend, clients = _memcached_backend(mocker)
    clear_entered = threading.Event()
    release_clear = threading.Event()
    original_operation = backend._operation
    original_wait = backend._operation_condition.wait

    @contextmanager
    def gated_operation(operation: str) -> Any:
        if operation != "clear_storage":
            with original_operation(operation) as value:
                yield value
            return
        with original_operation(operation) as value:
            clear_entered.set()
            assert release_clear.wait(timeout=2)
            yield value

    backend._operation = gated_operation  # type: ignore[method-assign]

    def disconnect_wait(timeout: float | None = None) -> bool:
        # Surface that teardown has entered its drain wait before allowing the
        # admitted clear_storage to proceed.
        release_clear.set()
        return original_wait(timeout)

    backend._operation_condition.wait = disconnect_wait  # type: ignore[method-assign]
    clear_thread, clear_errors = _run_in_thread(backend.clear_storage)
    assert clear_entered.wait(timeout=2)
    disconnect_thread, disconnect_errors = _run_in_thread(backend.disconnect)
    disconnect_thread.join(timeout=2)
    clear_thread.join(timeout=2)

    assert not disconnect_thread.is_alive()
    assert not clear_thread.is_alive()
    assert disconnect_errors == []
    assert clear_errors == []
    flushed = [client for client in clients if client.flush_all.called]
    assert len(flushed) == 1
    flushed[0].flush_all.assert_called_once_with()
    for client in clients:
        client.close.assert_called_once_with()
    assert backend.is_connected() is False
    assert backend._connection_snapshot is None


def test_memcached_disconnect_survives_interrupt_while_draining(
    mocker: Any,
) -> None:
    get_entered = threading.Event()
    release_get = threading.Event()

    def blocking_get(_key: str) -> bytes:
        get_entered.set()
        assert release_get.wait(timeout=2)
        return b"value"

    backend, clients = _memcached_backend(mocker, get_side_effect=blocking_get)
    read_thread, read_errors = _run_in_thread(lambda: backend.retrieve("key"))
    assert get_entered.wait(timeout=2)
    assert len(clients) == 2

    original_wait = backend._operation_condition.wait
    interrupt = KeyboardInterrupt("drain interrupted")
    wait_calls = 0

    def interrupting_wait(timeout: float | None = None) -> bool:
        nonlocal wait_calls
        wait_calls += 1
        if wait_calls == 1:
            raise interrupt
        release_get.set()
        return original_wait(timeout)

    backend._operation_condition.wait = interrupting_wait  # type: ignore[method-assign]
    disconnect_thread, disconnect_errors = _run_in_thread(backend.disconnect)
    disconnect_thread.join(timeout=2)
    release_get.set()
    read_thread.join(timeout=2)

    assert not disconnect_thread.is_alive()
    assert not read_thread.is_alive()
    assert read_errors == []
    assert disconnect_errors == [interrupt]
    for client in clients:
        client.close.assert_called_once_with()
    assert backend.is_connected() is False
    assert backend._connection_snapshot is None
    assert backend._thread_clients == {}


@pytest.mark.parametrize(
    "ttl",
    [
        pytest.param(10**12, id="trillion"),
        pytest.param(10**100, id="huge"),
        pytest.param(10**5000, id="digit-limit"),
    ],
)
def test_memcached_store_rejects_unrepresentable_absolute_expiry(
    mocker: Any, ttl: int
) -> None:
    marker = "round4-memcached-private-marker"
    backend, clients = _memcached_backend(mocker)
    client = clients[0]

    with pytest.raises(StorageError) as exc_info:
        backend.store(marker, b"value", ttl=ttl)

    error = exc_info.value
    assert str(error) == "Memcached storage store failed."
    assert error.operation == "store"
    assert error.key is None
    assert error.__cause__ is None
    assert error.__context__ is None
    assert marker not in "".join(traceback.format_exception(error))
    client.set.assert_not_called()
