"""Parametrized cross-backend conformance suite for all ten bundled backends.

Every scenario uses mocks or small in-memory fakes only: no sockets, no
optional-service processes. Per-backend deep behaviour lives in the dedicated
``test_*_backend*.py`` modules; this file asserts the shared interface
contracts (capabilities, input validation, lifecycle idempotence, failure
redaction, queue/set/storage return and error shapes, TTL semantics).
"""

from __future__ import annotations

import base64
import fnmatch
import importlib
import math
import sys
import time
import traceback
from dataclasses import dataclass
from types import ModuleType, SimpleNamespace
from typing import Any

import boto3
import pulsar
import pytest
from elasticsearch import NotFoundError, TransportError
from kafka import TopicPartition
from kafka.errors import KafkaError
from pymongo.collation import Collation
from pymongo.errors import DuplicateKeyError, PyMongoError
from pymongo.results import DeleteResult
from redis.exceptions import RedisError

import scrapy_extension.backends.memcached as memcached_mod
import scrapy_extension.backends.sqs as sqs_mod
from scrapy_extension.backends.base import (
    BackendType,
    QueueBackend,
    SetBackend,
    StorageBackend,
    _hash_item,
)
from scrapy_extension.backends.connectors import (
    QUEUE_CAPABLE_BACKENDS,
    SET_CAPABLE_BACKENDS,
    STORAGE_CAPABLE_BACKENDS,
    capable_backends,
    resolve_backend_config,
)
from scrapy_extension.backends.dynamodb import DynamoDBBackend
from scrapy_extension.backends.elasticsearch import ElasticSearchBackend
from scrapy_extension.backends.kafka import KafkaBackend
from scrapy_extension.backends.memcached import MemcachedBackend
from scrapy_extension.backends.mongodb import MongoDBBackend
from scrapy_extension.backends.pulsar import PulsarBackend
from scrapy_extension.backends.rabbitmq import RabbitMQBackend
from scrapy_extension.backends.redis import RedisBackend
from scrapy_extension.backends.registry import _BUNDLED_DESCRIPTORS, get_descriptor
from scrapy_extension.backends.rocketmq import (
    RocketMQBackend,
    RocketMQSetBackend,
    RocketMQStorageBackend,
)
from scrapy_extension.backends.sqs import SqsBackend
from scrapy_extension.exceptions import (
    BackendConnectionError,
    ConfigurationError,
    QueueError,
)
from scrapy_extension.settings import (
    DynamoDBSettings,
    ElasticSearchSettings,
    KafkaSettings,
    MemcachedSettings,
    MongoDBSettings,
    PulsarSettings,
    RabbitMQSettings,
    RedisSettings,
    RocketMQSettings,
    SqsSettings,
)
from tests._binary_payload import HookedBytes
from tests._package_frames import is_package_frame

_BACKENDS: dict[str, tuple[type[Any], type[Any]]] = {
    "redis": (RedisBackend, RedisSettings),
    "mongodb": (MongoDBBackend, MongoDBSettings),
    "elasticsearch": (ElasticSearchBackend, ElasticSearchSettings),
    "memcached": (MemcachedBackend, MemcachedSettings),
    "dynamodb": (DynamoDBBackend, DynamoDBSettings),
    "kafka": (KafkaBackend, KafkaSettings),
    "rabbitmq": (RabbitMQBackend, RabbitMQSettings),
    "rocketmq": (RocketMQBackend, RocketMQSettings),
    "pulsar": (PulsarBackend, PulsarSettings),
    "sqs": (SqsBackend, SqsSettings),
}

_CAPABILITIES: dict[str, frozenset[str]] = {
    "redis": frozenset({"queue", "set", "storage"}),
    "mongodb": frozenset({"queue", "set", "storage"}),
    "elasticsearch": frozenset({"queue", "set", "storage"}),
    "memcached": frozenset({"storage"}),
    "dynamodb": frozenset({"storage"}),
    "kafka": frozenset({"queue"}),
    "rabbitmq": frozenset({"queue"}),
    "rocketmq": frozenset({"queue"}),
    "pulsar": frozenset({"queue"}),
    "sqs": frozenset({"queue"}),
}

_BACKEND_NAMES = sorted(_BACKENDS)
_QUEUE_BACKENDS = sorted(k for k, v in _CAPABILITIES.items() if "queue" in v)
_SET_BACKENDS = sorted(k for k, v in _CAPABILITIES.items() if "set" in v)
_STORAGE_BACKENDS = sorted(k for k, v in _CAPABILITIES.items() if "storage" in v)
_ATOMIC_QUEUE_BACKENDS = {"redis", "mongodb", "elasticsearch"}
_DEFERRED_ACK_BACKENDS = {
    "kafka",
    "rabbitmq",
    "rocketmq",
    "pulsar",
    "sqs",
}

all_backends = pytest.mark.parametrize("backend_name", _BACKEND_NAMES)
queue_backends = pytest.mark.parametrize("backend_name", _QUEUE_BACKENDS)
set_backends = pytest.mark.parametrize("backend_name", _SET_BACKENDS)
storage_backends = pytest.mark.parametrize("backend_name", _STORAGE_BACKENDS)

_KEY_ERROR = "Only alphanumeric, dots, underscores, hyphens, and colons allowed."
_QUEUE_NAME_MESSAGE = f"Invalid queue_name. {_KEY_ERROR}"
_SET_NAME_MESSAGE = f"Invalid set_name. {_KEY_ERROR}"
_STORAGE_KEY_MESSAGE = f"Invalid key. {_KEY_ERROR}"
_PREFIX_MESSAGE = f"Invalid prefix. {_KEY_ERROR}"
_KAFKA_QUEUE_NAME_MESSAGE = (
    "Invalid topic/queue name: logical queue identity is invalid."
)
_PRIORITY_MESSAGE = "priority must be a finite non-boolean number"
_TIMEOUT_MESSAGE = "timeout must be a finite non-negative number"
_TTL_MESSAGE = "ttl must be a positive integer or None"

_BAD_NAMES = [
    pytest.param(None, id="none"),
    pytest.param(123, id="int"),
    pytest.param(b"queue", id="bytes"),
    pytest.param("", id="empty"),
    pytest.param("bad name secret-marker", id="whitespace"),
    pytest.param("bad\nsecret-marker", id="newline"),
]

_BAD_TIMEOUTS = [
    pytest.param(True, id="true"),
    pytest.param(False, id="false"),
    pytest.param(-1, id="negative"),
    pytest.param(float("nan"), id="nan"),
    pytest.param(float("inf"), id="inf"),
    pytest.param(float("-inf"), id="neg-inf"),
    pytest.param("1", id="text"),
    pytest.param(None, id="none"),
]

_BAD_TTLS = [
    pytest.param(0, id="zero"),
    pytest.param(-1, id="negative"),
    pytest.param(1.5, id="float"),
    pytest.param(True, id="true"),
    pytest.param(False, id="false"),
    pytest.param("10", id="text"),
]

_BAD_PRIORITIES = [
    pytest.param(True, id="true"),
    pytest.param(False, id="false"),
    pytest.param("1", id="text"),
    pytest.param(float("nan"), id="nan"),
    pytest.param(float("inf"), id="inf"),
    pytest.param(float("-inf"), id="neg-inf"),
    pytest.param(10**400, id="overflow-int"),
    pytest.param(None, id="none"),
]


def _make_backend(backend_name: str) -> Any:
    cls, settings_cls = _BACKENDS[backend_name]
    return cls(settings_cls())


def _assert_static_value_error(
    error: ValueError, expected_message: str, marker: str = "secret-marker"
) -> None:
    assert type(error) is ValueError
    assert str(error) == expected_message
    rendered = "".join(traceback.format_exception(error))
    assert marker not in str(error)
    assert marker not in rendered
    assert error.__cause__ is None
    assert error.__context__ is None


def _assert_redacted_terminal_error(error: BaseException, marker: str) -> None:
    """Assert public metadata and package frames omit caller/driver secrets."""
    assert marker not in str(error)
    assert marker not in repr(error.args)
    assert marker not in repr(error.__dict__)
    assert error.__cause__ is None
    assert error.__context__ is None
    rendered = "".join(traceback.format_exception(error))
    assert marker not in rendered
    trace = error.__traceback__
    while trace is not None:
        frame = trace.tb_frame
        if is_package_frame(frame.f_code.co_filename):
            assert marker not in repr(frame.f_locals)
        trace = trace.tb_next


def _disconnect_quietly(backend: Any) -> None:
    try:
        backend.disconnect()
    except BaseException:
        pass


# ---------------------------------------------------------------------------
# Mocked connection harness for all ten backends
# ---------------------------------------------------------------------------


@dataclass
class _Connected:
    backend: Any
    client: Any
    handles: dict[str, Any]
    factories: list[Any]
    close_targets: list[tuple[Any, str]]


def _configure_sqs_owner_tags(client: Any) -> None:
    def tags(*, QueueUrl: str) -> dict[str, Any]:  # noqa: N803 - boto3 kwarg
        del QueueUrl
        physical = client.get_queue_url.call_args.kwargs["QueueName"]
        digest = physical.removeprefix(sqs_mod._V2_QUEUE_NAME_PREFIX)
        return {
            "Tags": {
                sqs_mod._V2_QUEUE_OWNER_TAG_KEY: (
                    f"{sqs_mod._V2_QUEUE_OWNER_PREFIX}{digest}"
                )
            }
        }

    client.list_queue_tags.side_effect = tags


def _connect_with_mocks(mocker: Any, backend_name: str) -> _Connected:
    if backend_name == "redis":
        client = mocker.MagicMock(name="redis-client")
        client.ping.return_value = True
        client.zcard.return_value = 0
        script = mocker.MagicMock(name="redis-pop-script", return_value=[0, False])
        client.register_script.return_value = script
        factory = mocker.patch(
            "scrapy_extension.backends.redis.Redis", return_value=client
        )
        backend = RedisBackend(RedisSettings())
        backend.connect()
        return _Connected(
            backend,
            client,
            {"client": client, "script": script},
            [factory],
            [(client, "close")],
        )

    if backend_name == "mongodb":
        client = mocker.MagicMock(name="mongo-client")
        client.admin.command.return_value = {"ok": 1}
        factory = mocker.patch(
            "scrapy_extension.backends.mongodb.MongoClient", return_value=client
        )
        backend = MongoDBBackend(MongoDBSettings())
        backend.connect()
        return _Connected(
            backend,
            client,
            {
                "client": client,
                "queue_collection": backend._queue_collection,
                "set_collection": backend._set_collection,
                "storage_collection": backend._storage_collection,
            },
            [factory],
            [(client, "close")],
        )

    if backend_name == "elasticsearch":
        client = mocker.MagicMock(name="es-client")
        client.ping.return_value = True
        client.options.return_value = client
        client.indices.create.side_effect = lambda **kwargs: {
            "acknowledged": True,
            "shards_acknowledged": True,
            "index": kwargs["index"],
        }
        client.indices.refresh.return_value = {
            "_shards": {"total": 1, "successful": 1, "failed": 0}
        }
        factory = mocker.patch(
            "scrapy_extension.backends.elasticsearch.Elasticsearch",
            return_value=client,
        )
        backend = ElasticSearchBackend(ElasticSearchSettings())
        backend.connect()
        return _Connected(
            backend, client, {"client": client}, [factory], [(client, "close")]
        )

    if backend_name == "memcached":
        client = mocker.MagicMock(name="memcached-client")
        client.stats.return_value = {}
        client.set.return_value = True
        client.get.return_value = None
        client.delete.return_value = True
        client.flush_all.return_value = True
        factory = mocker.patch.object(
            memcached_mod, "MemcachedClient", return_value=client
        )
        backend = MemcachedBackend(MemcachedSettings())
        backend.connect()
        return _Connected(
            backend, client, {"client": client}, [factory], [(client, "close")]
        )

    if backend_name == "dynamodb":
        client = mocker.MagicMock(name="dynamo-client")
        client.describe_table.return_value = {"Table": {"TableStatus": "ACTIVE"}}
        table = mocker.MagicMock(name="dynamo-table")
        table.load.return_value = None
        table.table_status = "ACTIVE"
        table.meta.client = client
        resource = mocker.MagicMock(name="dynamo-resource")
        resource.Table.return_value = table
        resource.meta.client = client
        session = mocker.MagicMock(name="dynamo-session")
        session.resource.return_value = resource
        factory = mocker.patch.object(boto3.session, "Session", return_value=session)
        backend = DynamoDBBackend(DynamoDBSettings())
        backend.connect()
        return _Connected(
            backend,
            client,
            {"client": client, "resource": resource, "table": table},
            [factory],
            [(client, "close")],
        )

    if backend_name == "kafka":
        producer = mocker.MagicMock(name="kafka-producer")
        admin = mocker.MagicMock(name="kafka-admin")
        admin.list_topics.return_value = set()
        producer_factory = mocker.patch(
            "scrapy_extension.backends.kafka.KafkaProducer", return_value=producer
        )
        admin_factory = mocker.patch(
            "scrapy_extension.backends.kafka.KafkaAdminClient", return_value=admin
        )
        backend = KafkaBackend(KafkaSettings())
        backend.connect()
        return _Connected(
            backend,
            producer,
            {"producer": producer, "admin": admin},
            [producer_factory, admin_factory],
            [(producer, "close"), (admin, "close")],
        )

    if backend_name == "rabbitmq":
        connection = mocker.MagicMock(name="rabbit-connection")
        connection.is_open = True
        channel = mocker.MagicMock(name="rabbit-channel")
        channel.is_open = True
        connection.channel.return_value = channel
        factory = mocker.patch("pika.BlockingConnection", return_value=connection)
        backend = RabbitMQBackend(RabbitMQSettings())
        backend.connect()
        return _Connected(
            backend,
            connection,
            {"connection": connection, "channel": channel},
            [factory],
            [(connection, "close"), (channel, "close")],
        )

    if backend_name == "rocketmq":
        stub = ModuleType("rocketmq")
        producer = mocker.MagicMock(name="rocketmq-producer")
        consumer = mocker.MagicMock(name="rocketmq-consumer")
        producer.is_running = True
        consumer.is_running = True
        producer_cls = mocker.MagicMock(name="Producer", return_value=producer)
        consumer_cls = mocker.MagicMock(name="SimpleConsumer", return_value=consumer)
        stub.Producer = producer_cls
        stub.SimpleConsumer = consumer_cls
        stub.Message = mocker.MagicMock(name="Message")
        stub.ClientConfiguration = mocker.MagicMock(name="ClientConfiguration")
        stub.Credentials = mocker.MagicMock(name="Credentials")
        mocker.patch.dict(sys.modules, {"rocketmq": stub})
        backend = RocketMQBackend(RocketMQSettings())
        backend.connect()
        return _Connected(
            backend,
            producer,
            {"producer": producer, "consumer": consumer},
            [producer_cls, consumer_cls],
            [(producer, "shutdown"), (consumer, "shutdown")],
        )

    if backend_name == "pulsar":
        client = mocker.MagicMock(name="pulsar-client")
        factory = mocker.patch.object(pulsar, "Client", return_value=client)
        backend = PulsarBackend(PulsarSettings())
        backend.connect()
        return _Connected(
            backend, client, {"client": client}, [factory], [(client, "close")]
        )

    if backend_name == "sqs":
        client = mocker.MagicMock(name="sqs-client")
        client.get_queue_url.return_value = {"QueueUrl": "https://sqs/test"}
        _configure_sqs_owner_tags(client)
        session = mocker.MagicMock(name="sqs-session")
        session.client.return_value = client
        factory = mocker.patch.object(boto3.session, "Session", return_value=session)
        mocker.patch.object(
            boto3,
            "client",
            side_effect=AssertionError("shared default Session must not be used"),
        )
        backend = SqsBackend(SqsSettings())
        backend.connect()
        return _Connected(
            backend, client, {"client": client}, [factory], [(client, "close")]
        )

    raise AssertionError(f"unhandled backend {backend_name}")


# ---------------------------------------------------------------------------
# Capability declarations, registry metadata, and role enforcement
# ---------------------------------------------------------------------------


@all_backends
def test_backend_metadata_and_interface_matrix(backend_name: str) -> None:
    descriptor = get_descriptor(backend_name)
    cls, settings_cls = _BACKENDS[backend_name]
    backend = cls(settings_cls())

    assert descriptor.backend_type == backend_name
    assert descriptor.capabilities == _CAPABILITIES[backend_name]

    def resolve(path: str) -> Any:
        module_path, _, attribute = path.rpartition(".")
        return getattr(importlib.import_module(module_path), attribute)

    assert resolve(descriptor.backend_cls_path) is cls
    assert resolve(descriptor.settings_cls_path) is settings_cls
    assert backend.backend_type is BackendType(backend_name)
    assert isinstance(backend.config, settings_cls)

    expected_caps = _CAPABILITIES[backend_name]
    assert isinstance(backend, QueueBackend) is ("queue" in expected_caps)
    assert isinstance(backend, SetBackend) is ("set" in expected_caps)
    assert isinstance(backend, StorageBackend) is ("storage" in expected_caps)
    assert ("queue" in expected_caps) is (backend_name in QUEUE_CAPABLE_BACKENDS)
    assert ("set" in expected_caps) is (backend_name in SET_CAPABLE_BACKENDS)
    assert ("storage" in expected_caps) is (backend_name in STORAGE_CAPABLE_BACKENDS)

    if "queue" in expected_caps:
        assert backend.requires_ack is (backend_name in _DEFERRED_ACK_BACKENDS)
        assert backend.supports_concurrent_ack is True


def test_capability_snapshots_match_registry_and_ignore_invalid_inputs() -> None:
    assert set(_BUNDLED_DESCRIPTORS) == set(_BACKENDS)
    for capability, expected in (
        ("queue", _QUEUE_BACKENDS),
        ("set", _SET_BACKENDS),
        ("storage", _STORAGE_BACKENDS),
    ):
        snapshot = {
            "queue": QUEUE_CAPABLE_BACKENDS,
            "set": SET_CAPABLE_BACKENDS,
            "storage": STORAGE_CAPABLE_BACKENDS,
        }[capability]
        assert snapshot == frozenset(expected)
        assert frozenset(expected) <= capable_backends(capability)

    for invalid in (None, 123, b"queue", object()):
        assert capable_backends(invalid) == frozenset()  # type: ignore[arg-type]
    assert capable_backends("unknown-capability") == frozenset()


class _ComponentSettings:
    def __init__(self, type_key: str, value: str) -> None:
        self._type_key = type_key
        self._value = value

    def get(self, key: str, default: Any = None) -> Any:
        if key == self._type_key:
            return self._value
        return default

    def getdict(self, key: str, default: Any = None) -> Any:
        del key
        return {} if default is None else default


@all_backends
@pytest.mark.parametrize("capability", ["queue", "set", "storage"])
def test_resolve_backend_config_enforces_capability_roles(
    backend_name: str, capability: str
) -> None:
    type_key = f"SCRAPY_{capability.upper()}_BACKEND_TYPE"
    settings_key = f"SCRAPY_{capability.upper()}_BACKEND_SETTINGS"
    settings = _ComponentSettings(type_key, backend_name)

    if capability in _CAPABILITIES[backend_name]:
        resolved_type, resolved_settings = resolve_backend_config(
            settings,
            type_key=type_key,
            settings_key=settings_key,
            required_capabilities={capability},
            component_name=capability,
        )
        assert resolved_type == backend_name
        assert isinstance(resolved_settings, dict)
        return

    with pytest.raises(ConfigurationError) as exc_info:
        resolve_backend_config(
            settings,
            type_key=type_key,
            settings_key=settings_key,
            required_capabilities={capability},
            component_name=capability,
        )

    capable = sorted(name for name, caps in _CAPABILITIES.items() if capability in caps)
    assert str(exc_info.value) == (
        f"Selected {backend_name} does not support the {capability} "
        "interface and is missing capabilities. Capable bundled backends: "
        f"{capable}."
    )
    assert exc_info.value.setting_name == type_key


@pytest.mark.parametrize(
    ("guard_cls", "component", "setting_name"),
    [
        (RocketMQSetBackend, "set", "SCRAPY_SET_BACKEND_TYPE"),
        (RocketMQStorageBackend, "storage", "SCRAPY_STORAGE_BACKEND_TYPE"),
    ],
)
def test_rocketmq_guard_classes_reject_unsupported_roles(
    guard_cls: type[Any], component: str, setting_name: str
) -> None:
    marker = "secret-marker"
    config = RocketMQSettings(tls_enabled=True, access_key=marker, secret_key=marker)

    with pytest.raises(ConfigurationError) as exc_info:
        guard_cls(config)

    error = exc_info.value
    assert error.setting_name == setting_name
    assert "RocketMQ" in str(error)
    assert component in str(error)
    _assert_redacted_terminal_error(error, marker)


# ---------------------------------------------------------------------------
# Shared input validation and static redacted error shapes
# ---------------------------------------------------------------------------


@queue_backends
@pytest.mark.parametrize("method_name", ["push", "pop", "queue_len", "clear_queue"])
@pytest.mark.parametrize("bad_name", _BAD_NAMES)
def test_queue_methods_reject_invalid_names(
    backend_name: str, method_name: str, bad_name: object
) -> None:
    backend = _make_backend(backend_name)
    if method_name == "push":
        operation = lambda: backend.push(bad_name, b"payload")  # type: ignore[arg-type]
    elif method_name == "pop":
        operation = lambda: backend.pop(bad_name)  # type: ignore[arg-type]
    elif method_name == "queue_len":
        operation = lambda: backend.queue_len(bad_name)  # type: ignore[arg-type]
    else:
        operation = lambda: backend.clear_queue(bad_name)  # type: ignore[arg-type]

    expected = (
        _KAFKA_QUEUE_NAME_MESSAGE if backend_name == "kafka" else _QUEUE_NAME_MESSAGE
    )
    with pytest.raises(ValueError) as exc_info:
        operation()
    _assert_static_value_error(exc_info.value, expected)


@set_backends
@pytest.mark.parametrize(
    "method_name", ["add", "remove", "contains", "set_len", "clear_set"]
)
@pytest.mark.parametrize("bad_name", _BAD_NAMES)
def test_set_methods_reject_invalid_names(
    backend_name: str, method_name: str, bad_name: object
) -> None:
    backend = _make_backend(backend_name)
    if method_name in {"add", "remove", "contains"}:
        operation = lambda: getattr(backend, method_name)(bad_name, b"payload")
    else:
        operation = lambda: getattr(backend, method_name)(bad_name)

    with pytest.raises(ValueError) as exc_info:
        operation()
    _assert_static_value_error(exc_info.value, _SET_NAME_MESSAGE)


@storage_backends
@pytest.mark.parametrize(
    "method_name", ["store", "retrieve", "delete", "exists", "ttl"]
)
@pytest.mark.parametrize("bad_key", _BAD_NAMES)
def test_storage_methods_reject_invalid_keys(
    backend_name: str, method_name: str, bad_key: object
) -> None:
    backend = _make_backend(backend_name)
    if method_name == "store":
        operation = lambda: backend.store(bad_key, b"payload")  # type: ignore[arg-type]
    else:
        operation = lambda: getattr(backend, method_name)(bad_key)

    with pytest.raises(ValueError) as exc_info:
        operation()
    _assert_static_value_error(exc_info.value, _STORAGE_KEY_MESSAGE)


_BAD_PREFIXES = [param for param in _BAD_NAMES if param.id != "none"]


@storage_backends
@pytest.mark.parametrize("bad_prefix", _BAD_PREFIXES)
def test_clear_storage_rejects_invalid_prefix(
    backend_name: str, bad_prefix: object
) -> None:
    backend = _make_backend(backend_name)
    with pytest.raises(ValueError) as exc_info:
        backend.clear_storage(bad_prefix)  # type: ignore[arg-type]
    _assert_static_value_error(exc_info.value, _PREFIX_MESSAGE)


@storage_backends
@pytest.mark.parametrize("ttl", _BAD_TTLS)
def test_store_rejects_invalid_ttl(backend_name: str, ttl: object) -> None:
    backend = _make_backend(backend_name)
    with pytest.raises(ValueError) as exc_info:
        backend.store("valid-key", b"payload", ttl=ttl)  # type: ignore[arg-type]
    _assert_static_value_error(exc_info.value, _TTL_MESSAGE)


@queue_backends
@pytest.mark.parametrize(
    "item",
    ["secret-marker", 1, False, None, bytearray(b"item"), memoryview(b"item")],
    ids=["text", "integer", "bool", "none", "bytearray", "memoryview"],
)
def test_push_rejects_nonbytes_before_backend_work(
    mocker: Any, backend_name: str, item: object
) -> None:
    backend = _make_backend(backend_name)
    lease = mocker.patch.object(backend, "_lease_generation")

    with pytest.raises(TypeError, match="^item must be bytes$"):
        backend.push("valid-queue", item=item)

    lease.assert_not_called()


def test_redis_uses_the_same_binary_value_across_commands(mocker: Any) -> None:
    connected = _connect_with_mocks(mocker, "redis")
    backend, client = connected.backend, connected.client
    client.sadd.return_value = client.srem.return_value = 1
    client.sismember.return_value = True
    client.set.return_value = client.setex.return_value = True
    payload = HookedBytes(b"\x00member\xff")
    try:
        backend.push("jobs", item=payload)
        assert backend.add("seen", payload)
        assert backend.contains("seen", payload)
        assert backend.remove("seen", payload)
        backend.store("permanent", data=payload)
        backend.store("temporary", data=payload, ttl=30)

        for sent in (
            connected.handles["script"].call_args.kwargs["args"][-1],
            client.sadd.call_args.args[-1],
            client.sismember.call_args.args[-1],
            client.srem.call_args.args[-1],
            client.set.call_args.args[-1],
            client.setex.call_args.args[-1],
        ):
            assert type(sent) is bytes
            assert sent == b"\x00member\xff"
    finally:
        _disconnect_quietly(backend)


def test_mongo_only_preserves_real_bson_binary_values(mocker: Any) -> None:
    from bson import BSON
    from bson.binary import Binary

    class PretendBinary(HookedBytes):
        @property
        def __class__(self):
            return Binary

    class CustomBinary(Binary):
        @property
        def _type_marker(self):
            raise AssertionError("BSON inspected a subclass marker")

        @property
        def subtype(self):
            return 0

        def __bytes__(self):
            return b"alias"

        def __buffer__(self, flags):
            return memoryview(b"alias")

    class Subtype(int):
        def __int__(self):
            return 0

    value = b"\x00document\xff"
    altered = Binary(value, subtype=128)
    altered._type_marker = 0  # Even an exact Binary has mutable encoder metadata.
    connected = _connect_with_mocks(mocker, "mongodb")
    backend = connected.backend
    queue = connected.handles["queue_collection"]
    storage = connected.handles["storage_collection"]
    try:
        for payload, expected in (
            (PretendBinary(value), value),
            (CustomBinary(value, subtype=128), Binary(value, subtype=128)),
            (Binary(value, subtype=Subtype(128)), Binary(value, subtype=128)),
            (altered, Binary(value, subtype=128)),
        ):
            backend.push("jobs", item=payload)
            backend.store("key", data=payload)
            for sent in (
                queue.insert_one.call_args.args[0]["item"],
                storage.replace_one.call_args.args[1]["data"],
            ):
                assert type(sent) is type(expected)
                assert BSON.encode({"data": sent}).decode()["data"] == expected
                if type(sent) is Binary:
                    assert type(sent.subtype) is int
    finally:
        _disconnect_quietly(backend)


@pytest.mark.parametrize("backend_name", sorted(_DEFERRED_ACK_BACKENDS))
def test_broker_receives_underlying_bytes(mocker: Any, backend_name: str) -> None:
    connected = _connect_with_mocks(mocker, backend_name)
    backend, client = connected.backend, connected.client
    payload = HookedBytes(b"\x00message\xff")
    try:
        if backend_name == "kafka":
            connected.handles["admin"].create_topics.return_value.topic_errors = [
                (backend._topic_name("jobs"), 0)
            ]
        backend.push("jobs", item=payload)

        if backend_name == "kafka":
            sent = client.send.call_args.kwargs["value"]
        elif backend_name == "rabbitmq":
            publish = connected.handles["channel"].basic_publish
            sent = publish.call_args.kwargs["body"]
            # The connection manager also publishes through the receipt path
            # without calling the public push method.
            receipt = backend._push_with_durability(
                "jobs", payload, require_durable=True
            )
            assert receipt.worker_crash_durable is True
            assert publish.call_count == 2
            confirmed = publish.call_args.kwargs["body"]
            assert type(confirmed) is bytes
            assert confirmed == b"\x00message\xff"
        elif backend_name == "pulsar":
            sent = client.create_producer.return_value.send.call_args.args[0]
        elif backend_name == "rocketmq":
            sent = client.send.call_args.args[0].body
        elif backend_name == "sqs":
            body = client.send_message.call_args.kwargs["MessageBody"]
            sent = base64.b64decode(body, validate=True)
        else:
            pytest.fail(f"Missing broker assertion for {backend_name}")
        assert type(sent) is bytes
        assert sent == b"\x00message\xff"
    finally:
        _disconnect_quietly(backend)


@queue_backends
@pytest.mark.parametrize("timeout", _BAD_TIMEOUTS)
def test_pop_rejects_invalid_timeout(backend_name: str, timeout: object) -> None:
    backend = _make_backend(backend_name)
    with pytest.raises(ValueError) as exc_info:
        backend.pop("valid-queue", timeout=timeout)  # type: ignore[arg-type]
    _assert_static_value_error(exc_info.value, _TIMEOUT_MESSAGE)


@pytest.mark.parametrize("backend_name", sorted(_ATOMIC_QUEUE_BACKENDS))
@pytest.mark.parametrize("priority", _BAD_PRIORITIES)
def test_priority_supporting_backends_reject_invalid_priority(
    backend_name: str, priority: object
) -> None:
    backend = _make_backend(backend_name)
    with pytest.raises(ValueError) as exc_info:
        backend.push("valid-queue", b"payload", priority=priority)  # type: ignore[arg-type]
    _assert_static_value_error(exc_info.value, _PRIORITY_MESSAGE)


def test_backend_specific_key_length_bounds() -> None:
    memcached = _make_backend("memcached")
    long_ascii = "a" * 251
    with pytest.raises(ValueError) as exc_info:
        memcached.store(long_ascii, b"payload")
    _assert_static_value_error(exc_info.value, _STORAGE_KEY_MESSAGE, marker=long_ascii)
    with pytest.raises(ValueError) as exc_info:
        memcached.clear_storage(prefix=long_ascii)
    _assert_static_value_error(exc_info.value, _PREFIX_MESSAGE, marker=long_ascii)

    dynamodb = _make_backend("dynamodb")
    long_dynamo = "a" * 2049
    with pytest.raises(ValueError) as exc_info:
        dynamodb.store(long_dynamo, b"payload")
    error = exc_info.value
    assert str(error) == (
        "DynamoDB partition key exceeds 2,048 UTF-8 bytes (2049 bytes)."
    )
    assert long_dynamo not in str(error)
    assert error.__cause__ is None
    assert error.__context__ is None


# ---------------------------------------------------------------------------
# Lifecycle: initial state, connect/disconnect idempotence, cleanup, redaction
# ---------------------------------------------------------------------------


@all_backends
def test_fresh_backend_is_disconnected_and_disconnect_is_safe(
    backend_name: str,
) -> None:
    backend = _make_backend(backend_name)
    assert backend.is_connected() is False
    assert backend.ping() is False

    backend.disconnect()
    backend.disconnect()
    assert backend.is_connected() is False
    assert backend.ping() is False


@all_backends
def test_connect_disconnect_are_idempotent_with_mocked_clients(
    mocker: Any, backend_name: str
) -> None:
    connected = _connect_with_mocks(mocker, backend_name)
    backend = connected.backend
    try:
        assert backend.is_connected() is True
        assert backend.ping() is True
        for factory in connected.factories:
            assert factory.call_count == 1

        backend.connect()
        assert backend.is_connected() is True
        for factory in connected.factories:
            assert factory.call_count == 1

        backend.disconnect()
        assert backend.is_connected() is False
        assert backend.ping() is False
        for target, method_name in connected.close_targets:
            assert getattr(target, method_name).call_count == 1

        backend.disconnect()
        assert backend.is_connected() is False
        for factory in connected.factories:
            assert factory.call_count == 1
        for target, method_name in connected.close_targets:
            assert getattr(target, method_name).call_count == 1
    finally:
        _disconnect_quietly(backend)


class _FailOnIncrement:
    def __init__(self, marker: str) -> None:
        self._marker = marker

    def __iadd__(self, other: object) -> object:
        del other
        raise RuntimeError(f"lifecycle failure {self._marker}")


def _marker_settings(backend_name: str, marker: str) -> Any:
    if backend_name == "redis":
        return RedisSettings(host=f"{marker}.example", allow_remote_plaintext=True)
    if backend_name == "mongodb":
        return MongoDBSettings(
            uri=f"mongodb://{marker}.example:27017",
            allow_remote_plaintext=True,
        )
    if backend_name == "elasticsearch":
        return ElasticSearchSettings(
            hosts=[f"http://{marker}.example:9200"],
            allow_remote_plaintext=True,
        )
    if backend_name == "memcached":
        return MemcachedSettings(host=f"{marker}.example", allow_remote_plaintext=True)
    if backend_name == "dynamodb":
        return DynamoDBSettings(
            endpoint_url=f"http://{marker}.example:4566",
            allow_remote_http=True,
        )
    if backend_name == "kafka":
        return KafkaSettings(
            bootstrap_servers=f"{marker}.example:9092",
            allow_remote_plaintext=True,
        )
    if backend_name == "rabbitmq":
        return RabbitMQSettings(password=marker)
    if backend_name == "rocketmq":
        return RocketMQSettings(
            namesrv_address=f"{marker}.example:8081",
            allow_remote_plaintext=True,
        )
    if backend_name == "pulsar":
        return PulsarSettings(
            service_url=f"pulsar://{marker}.example:6650",
            allow_remote_plaintext=True,
        )
    if backend_name == "sqs":
        return SqsSettings(
            endpoint_url=f"http://{marker}.example:4566",
            allow_remote_http=True,
        )
    raise AssertionError(backend_name)


_FAILED_CONNECT_MESSAGES = {
    "redis": "Failed to connect to Redis (standalone)",
    "mongodb": "Failed to connect to MongoDB.",
    "elasticsearch": "Failed to connect to Elasticsearch.",
    "memcached": "Failed to connect to Memcached.",
    "dynamodb": "Failed to connect to DynamoDB.",
    "kafka": "Failed to connect to Kafka (standalone).",
    "rabbitmq": "Failed to connect to RabbitMQ (standalone)",
    "rocketmq": "Failed to connect to RocketMQ.",
    "pulsar": "Failed to connect to Pulsar.",
    "sqs": "Failed to create SQS client.",
}


@all_backends
def test_failed_connect_is_redacted_and_cleans_candidates(
    mocker: Any, backend_name: str
) -> None:
    marker = "secret-marker"
    cls, _ = _BACKENDS[backend_name]
    backend = cls(_marker_settings(backend_name, marker))
    close_targets: list[tuple[Any, str]] = []

    if backend_name == "redis":
        client = mocker.MagicMock(name="redis-client")
        client.ping.side_effect = RuntimeError(f"driver failure {marker}")
        mocker.patch("scrapy_extension.backends.redis.Redis", return_value=client)
        close_targets.append((client, "close"))
    elif backend_name == "mongodb":
        client = mocker.MagicMock(name="mongo-client")
        client.admin.command.side_effect = RuntimeError(f"driver failure {marker}")
        mocker.patch(
            "scrapy_extension.backends.mongodb.MongoClient", return_value=client
        )
        close_targets.append((client, "close"))
    elif backend_name == "elasticsearch":
        client = mocker.MagicMock(name="es-client")
        client.options.return_value = client
        client.ping.side_effect = RuntimeError(f"driver failure {marker}")
        mocker.patch(
            "scrapy_extension.backends.elasticsearch.Elasticsearch",
            return_value=client,
        )
        close_targets.append((client, "close"))
    elif backend_name == "memcached":
        client = mocker.MagicMock(name="memcached-client")
        client.stats.side_effect = RuntimeError(f"driver failure {marker}")
        mocker.patch.object(memcached_mod, "MemcachedClient", return_value=client)
        close_targets.append((client, "close"))
    elif backend_name == "dynamodb":
        client = mocker.MagicMock(name="dynamo-client")
        table = mocker.MagicMock(name="dynamo-table")
        table.load.side_effect = RuntimeError(f"driver failure {marker}")
        resource = mocker.MagicMock(name="dynamo-resource")
        resource.Table.return_value = table
        resource.meta.client = client
        session = mocker.MagicMock(name="dynamo-session")
        session.resource.return_value = resource
        mocker.patch.object(boto3.session, "Session", return_value=session)
        close_targets.append((client, "close"))
    elif backend_name == "kafka":
        producer = mocker.MagicMock(name="kafka-producer")
        mocker.patch(
            "scrapy_extension.backends.kafka.KafkaProducer",
            return_value=producer,
        )
        mocker.patch(
            "scrapy_extension.backends.kafka.KafkaAdminClient",
            side_effect=RuntimeError(f"driver failure {marker}"),
        )
        close_targets.append((producer, "close"))
    elif backend_name == "rabbitmq":
        connection = mocker.MagicMock(name="rabbit-connection")
        connection.is_open = True
        connection.channel.side_effect = RuntimeError(f"driver failure {marker}")
        mocker.patch("pika.BlockingConnection", return_value=connection)
        close_targets.append((connection, "close"))
    elif backend_name == "rocketmq":
        stub = ModuleType("rocketmq")
        producer = mocker.MagicMock(name="rocketmq-producer")
        producer.is_running = True
        stub.Producer = mocker.MagicMock(name="Producer", return_value=producer)
        stub.SimpleConsumer = mocker.MagicMock(
            name="SimpleConsumer",
            side_effect=RuntimeError(f"driver failure {marker}"),
        )
        stub.Message = mocker.MagicMock(name="Message")
        stub.ClientConfiguration = mocker.MagicMock(name="ClientConfiguration")
        stub.Credentials = mocker.MagicMock(name="Credentials")
        mocker.patch.dict(sys.modules, {"rocketmq": stub})
        close_targets.append((producer, "shutdown"))
    elif backend_name == "pulsar":
        client = mocker.MagicMock(name="pulsar-client")
        mocker.patch.object(pulsar, "Client", return_value=client)
        backend._lifecycle_generation = _FailOnIncrement(marker)
        close_targets.append((client, "close"))
    elif backend_name == "sqs":
        candidate = mocker.MagicMock(name="sqs-candidate")
        session = mocker.MagicMock(name="sqs-session")
        session.client.return_value = candidate
        mocker.patch.object(boto3.session, "Session", return_value=session)
        mocker.patch.object(
            boto3,
            "client",
            side_effect=AssertionError("shared default Session must not be used"),
        )
        mocker.patch.object(
            sqs_mod,
            "_SqsClientGeneration",
            side_effect=RuntimeError(f"driver failure {marker}"),
        )
        close_targets.append((candidate, "close"))
    else:
        raise AssertionError(backend_name)

    with pytest.raises(BackendConnectionError) as exc_info:
        backend.connect()

    error = exc_info.value
    assert type(error) is BackendConnectionError
    assert str(error) == _FAILED_CONNECT_MESSAGES[backend_name]
    assert error.backend_type == backend_name
    assert backend.is_connected() is False
    for target, method_name in close_targets:
        assert getattr(target, method_name).call_count == 1
    _assert_redacted_terminal_error(error, marker)


# ---------------------------------------------------------------------------
# Queue length / empty pop / clear_queue contracts
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "backend_name",
    ["redis", "mongodb", "elasticsearch", "kafka", "rabbitmq", "sqs"],
)
def test_queue_len_returns_exact_int(mocker: Any, backend_name: str) -> None:
    if backend_name == "kafka":
        backend = KafkaBackend(KafkaSettings())
        topic = backend._topic_name("jobs")
        partition = TopicPartition(topic, 0)
        consumer = mocker.MagicMock(name="kafka-consumer")
        consumer.partitions_for_topic.return_value = {0}
        consumer.end_offsets.return_value = {partition: 9}
        consumer.beginning_offsets.return_value = {partition: 0}
        consumer.committed.return_value = 4
        mocker.patch(
            "scrapy_extension.backends.kafka.KafkaConsumer",
            return_value=consumer,
        )
        result = backend.queue_len("jobs")
        assert type(result) is int
        assert result == 5
        return

    connected = _connect_with_mocks(mocker, backend_name)
    backend = connected.backend
    try:
        if backend_name == "redis":
            connected.client.zcard.return_value = 5
        elif backend_name == "mongodb":
            connected.handles["queue_collection"].count_documents.return_value = 5
        elif backend_name == "elasticsearch":
            connected.client.count.return_value = {
                "count": 5,
                "_shards": {"total": 1, "successful": 1, "failed": 0},
            }
        elif backend_name == "rabbitmq":
            connected.handles["channel"].queue_declare.side_effect = [
                mocker.MagicMock(),
                SimpleNamespace(method=SimpleNamespace(message_count=5)),
            ]
        elif backend_name == "sqs":
            connected.client.get_queue_attributes.return_value = {
                "Attributes": {
                    "ApproximateNumberOfMessages": "1",
                    "ApproximateNumberOfMessagesNotVisible": "2",
                    "ApproximateNumberOfMessagesDelayed": "2",
                }
            }
        result = backend.queue_len("jobs")
        assert type(result) is int
        assert result == 5
    finally:
        _disconnect_quietly(backend)


@pytest.mark.parametrize(
    ("backend_name", "expected_message"),
    [
        ("redis", "Redis queue length read failed."),
        ("mongodb", "MongoDB queue length read failed."),
        ("elasticsearch", "ElasticSearch queue length read failed."),
        ("kafka", "Failed to inspect Kafka queue."),
        ("rabbitmq", "Failed to get queue length."),
        ("sqs", "Failed to inspect SQS queue."),
    ],
)
def test_queue_len_failure_is_a_redacted_queue_error(
    mocker: Any, backend_name: str, expected_message: str
) -> None:
    marker = "secret-marker"
    if backend_name == "kafka":
        backend = KafkaBackend(KafkaSettings())
        consumer = mocker.MagicMock(name="kafka-consumer")
        consumer.partitions_for_topic.side_effect = KafkaError(
            f"driver failure {marker}"
        )
        mocker.patch(
            "scrapy_extension.backends.kafka.KafkaConsumer",
            return_value=consumer,
        )
        operation = lambda: backend.queue_len("jobs")
    else:
        connected = _connect_with_mocks(mocker, backend_name)
        backend = connected.backend
        try:
            if backend_name == "redis":
                connected.client.zcard.side_effect = RedisError(
                    f"driver failure {marker}"
                )
            elif backend_name == "mongodb":
                connected.handles[
                    "queue_collection"
                ].count_documents.side_effect = PyMongoError(f"driver failure {marker}")
            elif backend_name == "elasticsearch":
                connected.client.count.side_effect = TransportError(
                    f"driver failure {marker}"
                )
            elif backend_name == "rabbitmq":
                from pika.exceptions import AMQPError

                connected.handles["channel"].queue_declare.side_effect = AMQPError(
                    f"driver failure {marker}"
                )
            elif backend_name == "sqs":
                connected.client.get_queue_attributes.side_effect = RuntimeError(
                    f"driver failure {marker}"
                )
            with pytest.raises(QueueError) as exc_info:
                backend.queue_len("jobs")
        finally:
            _disconnect_quietly(backend)
        error = exc_info.value
        assert type(error) is QueueError
        assert str(error) == expected_message
        assert error.operation == "queue_len"
        assert error.queue_name is None
        _assert_redacted_terminal_error(error, marker)
        return

    with pytest.raises(QueueError) as exc_info:
        operation()
    error = exc_info.value
    assert type(error) is QueueError
    assert str(error) == expected_message
    assert error.operation == "queue_len"
    assert error.queue_name is None
    _assert_redacted_terminal_error(error, marker)


@pytest.mark.parametrize(
    ("backend_name", "expected_message"),
    [
        (
            "pulsar",
            "Pulsar queue depth requires the admin API, which is not configured",
        ),
        (
            "rocketmq",
            "RocketMQ queue depth is unsupported: no broker-side depth RPC",
        ),
    ],
)
def test_queue_len_unsupported_raises_static_not_implemented(
    backend_name: str, expected_message: str
) -> None:
    marker = "secret-marker"
    backend = _make_backend(backend_name)
    with pytest.raises(NotImplementedError) as exc_info:
        backend.queue_len(marker)
    error = exc_info.value
    assert type(error) is NotImplementedError
    assert str(error) == expected_message
    _assert_redacted_terminal_error(error, marker)


@pytest.mark.parametrize(
    "backend_name",
    ["redis", "mongodb", "elasticsearch", "kafka", "rabbitmq", "sqs"],
)
def test_empty_pop_returns_none(mocker: Any, backend_name: str) -> None:
    if backend_name == "kafka":
        connected = _connect_with_mocks(mocker, backend_name)
        consumer = mocker.MagicMock(name="kafka-consumer")
        consumer.poll.return_value = {}
        connected.backend._consumer = consumer
    else:
        connected = _connect_with_mocks(mocker, backend_name)
    backend = connected.backend
    try:
        if backend_name == "redis":
            connected.client.register_script.return_value = mocker.MagicMock(
                return_value=[0, False]
            )
        elif backend_name == "mongodb":
            connected.handles[
                "queue_collection"
            ].find_one_and_delete.return_value = None
        elif backend_name == "elasticsearch":
            connected.client.search.return_value = {
                "timed_out": False,
                "_shards": {"total": 1, "successful": 1, "failed": 0},
                "hits": {
                    "total": {"value": 0, "relation": "eq"},
                    "hits": [],
                },
            }
        elif backend_name == "rabbitmq":
            connected.handles["channel"].basic_get.return_value = (None, None, None)
        elif backend_name == "sqs":
            connected.client.receive_message.return_value = {}

        assert backend.pop("jobs", timeout=0) is None
    finally:
        _disconnect_quietly(backend)


@pytest.mark.parametrize(
    "backend_name",
    ["redis", "mongodb", "elasticsearch", "rabbitmq", "sqs"],
)
def test_supported_clear_queue_returns_none(mocker: Any, backend_name: str) -> None:
    connected = _connect_with_mocks(mocker, backend_name)
    backend = connected.backend
    try:
        if backend_name == "redis":
            connected.client.delete.return_value = 3
        elif backend_name == "mongodb":
            connected.handles[
                "queue_collection"
            ].delete_many.return_value = DeleteResult({"n": 2}, acknowledged=True)
        elif backend_name == "elasticsearch":
            connected.client.delete_by_query.return_value = {
                "timed_out": False,
                "took": 1,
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
        elif backend_name == "sqs":
            mocker.patch("scrapy_extension.backends.sqs.time.sleep")

        assert backend.clear_queue("jobs") is None

        if backend_name == "redis":
            connected.client.delete.assert_called_once()
        elif backend_name == "mongodb":
            connected.handles["queue_collection"].delete_many.assert_called_once()
        elif backend_name == "elasticsearch":
            connected.client.delete_by_query.assert_called_once()
        elif backend_name == "rabbitmq":
            connected.handles["channel"].queue_purge.assert_called_once()
        elif backend_name == "sqs":
            connected.client.purge_queue.assert_called_once()
    finally:
        _disconnect_quietly(backend)


@pytest.mark.parametrize(
    ("backend_name", "expected_message"),
    [
        (
            "kafka",
            "Kafka clear_queue is unsupported: asynchronous topic delete/recreate "
            "cannot preserve active consumer-group offsets or protect messages "
            "accepted after clear returns. Stop and drain the queue with an "
            "operator-controlled Kafka maintenance workflow instead.",
        ),
        (
            "pulsar",
            "clear_queue is not supported without the Pulsar admin API",
        ),
    ],
)
def test_unsupported_clear_queue_raises_static_queue_error(
    backend_name: str, expected_message: str
) -> None:
    marker = "secret-marker"
    backend = _make_backend(backend_name)
    with pytest.raises(QueueError) as exc_info:
        backend.clear_queue(marker)
    error = exc_info.value
    assert type(error) is QueueError
    assert str(error) == expected_message
    assert error.operation == "clear_queue"
    assert error.queue_name is None
    _assert_redacted_terminal_error(error, marker)


def test_rocketmq_clear_queue_unsupported_when_connected(mocker: Any) -> None:
    marker = "secret-marker"
    connected = _connect_with_mocks(mocker, "rocketmq")
    backend = connected.backend
    try:
        with pytest.raises(QueueError) as exc_info:
            backend.clear_queue(marker)
    finally:
        _disconnect_quietly(backend)

    error = exc_info.value
    assert str(error) == "clear_queue is not supported by the RocketMQ client"
    assert error.operation == "clear_queue"
    assert error.queue_name is None
    assert marker not in str(error)
    _assert_redacted_terminal_error(error, marker)


def test_rocketmq_clear_queue_disconnected_is_explicit_queue_error() -> None:
    backend = _make_backend("rocketmq")
    with pytest.raises(QueueError) as exc_info:
        backend.clear_queue("jobs")
    error = exc_info.value
    assert str(error) == "Not connected to RocketMQ"
    assert error.operation == "clear_queue"
    assert error.queue_name is None


# ---------------------------------------------------------------------------
# Set operation return contracts
# ---------------------------------------------------------------------------


@set_backends
def test_set_operation_return_contracts(mocker: Any, backend_name: str) -> None:
    connected = _connect_with_mocks(mocker, backend_name)
    backend = connected.backend
    try:
        if backend_name == "redis":
            client = connected.client
            client.sadd.side_effect = [1, 0]
            client.srem.side_effect = [1, 0]
            client.sismember.side_effect = [True, False]
            client.scard.return_value = 3
            client.delete.return_value = 0
            assert backend.add("seen", b"item") is True
            assert backend.add("seen", b"item") is False
            assert backend.remove("seen", b"item") is True
            assert backend.remove("seen", b"item") is False
            assert backend.contains("seen", b"item") is True
            assert backend.contains("seen", b"item") is False
            assert backend.set_len("seen") == 3
            assert type(backend.set_len("seen")) is int
            assert backend.clear_set("seen") is None
            client.delete.assert_called_once()
        elif backend_name == "mongodb":
            collection = connected.handles["set_collection"]
            collection.insert_one.side_effect = [None, DuplicateKeyError("dup")]
            collection.delete_one.side_effect = [
                DeleteResult({"n": 1}, acknowledged=True),
                DeleteResult({"n": 0}, acknowledged=True),
            ]
            member = {"set_name": "seen", "item_hash": _hash_item(b"item")}
            collection.with_options.return_value.find_one.return_value = member
            collection.find_one.side_effect = [member, None]
            collection.count_documents.return_value = 3
            collection.delete_many.return_value = DeleteResult(
                {"n": 3}, acknowledged=True
            )
            assert backend.add("seen", b"item") is True
            assert backend.add("seen", b"item") is False
            assert backend.remove("seen", b"item") is True
            assert backend.remove("seen", b"item") is False
            assert backend.contains("seen", b"item") is True
            assert backend.contains("seen", b"item") is False
            assert backend.set_len("seen") == 3
            assert type(backend.set_len("seen")) is int
            assert backend.clear_set("seen") is None
            collection.delete_many.assert_called_once()
        elif backend_name == "elasticsearch":
            client = connected.client
            set_index = backend.config.set_index
            client.index.side_effect = lambda **kwargs: {
                "_index": kwargs["index"],
                "_id": kwargs["id"],
                "result": "created",
                "_shards": {"total": 2, "successful": 1, "failed": 0},
            }
            delete_results = iter(["deleted", "not_found"])

            def delete_response(**kwargs: Any) -> dict[str, Any]:
                return {
                    "_index": kwargs["index"],
                    "_id": kwargs["id"],
                    "result": next(delete_results),
                    "_shards": {
                        "total": 2,
                        "successful": 1,
                        "failed": 0,
                    },
                }

            client.delete.side_effect = delete_response
            client.exists.side_effect = [True, False]
            client.count.return_value = {
                "count": 3,
                "_shards": {"total": 1, "successful": 1, "failed": 0},
            }
            client.delete_by_query.return_value = {
                "timed_out": False,
                "took": 1,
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
            assert backend.add("seen", b"item") is True
            assert backend.remove("seen", b"item") is True
            assert backend.remove("seen", b"item") is False
            assert backend.contains("seen", b"item") is True
            assert backend.contains("seen", b"item") is False
            assert backend.set_len("seen") == 3
            assert type(backend.set_len("seen")) is int
            assert backend.clear_set("seen") is None
            client.delete_by_query.assert_called_once()
    finally:
        _disconnect_quietly(backend)


# ---------------------------------------------------------------------------
# Storage fakes: round-trip, TTL, scoped clear, and list_storage_keys
# ---------------------------------------------------------------------------


class _FakeRedis:
    def __init__(self) -> None:
        self.values: dict[str, tuple[bytes, float | None]] = {}
        self.closed = 0

    def ping(self) -> bool:
        return True

    def close(self) -> None:
        self.closed += 1

    def set(self, key: str, data: bytes) -> bool:
        self.values[key] = (bytes(data), None)
        return True

    def setex(self, key: str, ttl: int, data: bytes) -> bool:
        self.values[key] = (bytes(data), time.time() + ttl)
        return True

    def get(self, key: str) -> bytes | None:
        self._expire(key)
        item = self.values.get(key)
        return item[0] if item is not None else None

    def delete(self, *keys: str) -> int:
        deleted = 0
        for key in keys:
            self._expire(key)
            if self.values.pop(key, None) is not None:
                deleted += 1
        return deleted

    def exists(self, key: str) -> int:
        self._expire(key)
        return 1 if key in self.values else 0

    def ttl(self, key: str) -> int:
        self._expire(key)
        item = self.values.get(key)
        if item is None:
            return -2
        expiry = item[1]
        if expiry is None:
            return -1
        return max(0, math.ceil(expiry - time.time()))

    def scan_iter(self, match: str = "*") -> list[str]:
        for key in list(self.values):
            self._expire(key)
        return [key for key in self.values if fnmatch.fnmatchcase(key, match)]

    def _expire(self, key: str) -> None:
        item = self.values.get(key)
        if item is not None and item[1] is not None and item[1] <= time.time():
            self.values.pop(key, None)


class _FakeMemcachedClient:
    def __init__(self) -> None:
        self.values: dict[str, tuple[bytes, float | None]] = {}
        self.closed = 0
        self.flush_calls = 0

    def stats(self) -> dict[str, str]:
        return {}

    def close(self) -> None:
        self.closed += 1

    def set(self, key: str, data: bytes, expire: int = 0) -> bool:
        expiry = None
        if expire:
            expiry = expire if expire < 2_592_000 else float(expire)
            if expiry < 1_000_000_000:
                expiry = time.time() + expiry
        self.values[key] = (bytes(data), expiry)
        return True

    def get(self, key: str) -> bytes | None:
        self._expire(key)
        item = self.values.get(key)
        return item[0] if item is not None else None

    def delete(self, key: str) -> bool:
        self._expire(key)
        return self.values.pop(key, None) is not None

    def flush_all(self) -> bool:
        self.flush_calls += 1
        self.values.clear()
        return True

    def _expire(self, key: str) -> None:
        item = self.values.get(key)
        if item is not None and item[1] is not None and item[1] <= time.time():
            self.values.pop(key, None)


class _FakeDynamoClient:
    def __init__(self) -> None:
        self.items: dict[str, dict[str, Any]] = {}
        self.closed = 0

    def describe_table(self, TableName: str) -> dict[str, Any]:  # noqa: N803
        del TableName
        return {"Table": {"TableStatus": "ACTIVE"}}

    def put_item(self, TableName: str, Item: dict[str, Any]) -> dict[str, Any]:  # noqa: N803
        del TableName
        self.items[Item["pk"]] = dict(Item)
        return {}

    def get_item(
        self,
        TableName: str,  # noqa: N803
        Key: dict[str, Any],  # noqa: N803
        ConsistentRead: bool = False,  # noqa: N803
    ) -> dict[str, Any]:
        del TableName, ConsistentRead
        item = self.items.get(Key["pk"])
        return {"Item": dict(item)} if item is not None else {}

    def delete_item(
        self,
        TableName: str,  # noqa: N803
        Key: dict[str, Any],  # noqa: N803
        **kwargs: Any,
    ) -> dict[str, Any]:
        del TableName, kwargs
        old = self.items.pop(Key["pk"], None)
        return {"Attributes": dict(old)} if old is not None else {}

    def scan(self, TableName: str, **kwargs: Any) -> dict[str, Any]:  # noqa: N803
        del TableName
        prefix = kwargs.get("ExpressionAttributeValues", {}).get(":p")
        items = [
            dict(item)
            for pk, item in self.items.items()
            if prefix is None or pk.startswith(prefix)
        ]
        return {"Items": items}

    def close(self) -> None:
        self.closed += 1


class _FakeDynamoTable:
    def __init__(self, client: _FakeDynamoClient) -> None:
        self.table_status = "ACTIVE"
        self.meta = SimpleNamespace(client=client)

    def load(self) -> None:
        return None

    def wait_until_exists(self) -> None:
        return None


class _FakeDynamoResource:
    def __init__(self, client: _FakeDynamoClient) -> None:
        self.meta = SimpleNamespace(client=client)
        self._table = _FakeDynamoTable(client)

    def Table(self, name: str) -> _FakeDynamoTable:  # noqa: N802 - boto3 API
        del name
        return self._table

    def close(self) -> None:
        return None


class _FakeDynamoSession:
    def __init__(self, client: _FakeDynamoClient) -> None:
        self._resource = _FakeDynamoResource(client)

    def resource(self, service: str, **kwargs: Any) -> _FakeDynamoResource:
        del service, kwargs
        return self._resource


class _FakeMongoCollection:
    def __init__(self) -> None:
        self.docs: dict[str, dict[str, Any]] = {}

    def replace_one(
        self,
        filter_dict: dict[str, Any],
        doc: dict[str, Any],
        *,
        upsert: bool,
        collation: Collation,
    ) -> SimpleNamespace:
        assert upsert
        assert collation == Collation(locale="simple")
        key = filter_dict["key"]["$eq"]
        assert key == doc["key"]
        self.docs[key] = dict(doc)
        return SimpleNamespace(matched_count=1, modified_count=1)

    def find_one(
        self,
        filter_dict: dict[str, Any],
        projection: dict[str, Any] | None = None,
        *,
        collation: Collation,
    ) -> dict[str, Any] | None:
        assert collation == Collation(locale="simple")
        doc = self.docs.get(filter_dict["key"]["$eq"])
        if doc is None:
            return None
        if projection is None:
            return dict(doc)
        return {key: value for key, value in doc.items() if projection.get(key)}

    def delete_one(
        self, filter_dict: dict[str, Any], *, collation: Collation
    ) -> DeleteResult:
        assert collation == Collation(locale="simple")
        key = filter_dict["key"]["$eq"]
        doc = self.docs.get(key)
        if doc is None:
            return DeleteResult({"n": 0}, acknowledged=True)
        if (
            "expireAt" in filter_dict
            and doc.get("expireAt") != filter_dict["expireAt"]["$eq"]
        ):
            return DeleteResult({"n": 0}, acknowledged=True)
        del self.docs[key]
        return DeleteResult({"n": 1}, acknowledged=True)

    def delete_many(
        self, filter_dict: dict[str, Any], *, collation: Collation | None = None
    ) -> DeleteResult:
        key_filter = filter_dict.get("key")
        if isinstance(key_filter, dict) and "$regex" in key_filter:
            assert collation == Collation(locale="simple")
            prefix = str(key_filter["$regex"]).lstrip("^").replace("\\", "")
            matched = [key for key in self.docs if key.startswith(prefix)]
        elif key_filter is None:
            matched = list(self.docs)
        elif isinstance(key_filter, str):
            matched = [key for key in self.docs if key == key_filter]
        else:
            matched = []
        for key in matched:
            del self.docs[key]
        return DeleteResult({"n": len(matched)}, acknowledged=True)


def _es_not_found() -> NotFoundError:
    from elastic_transport import ApiResponseMeta, HttpHeaders, NodeConfig

    meta = ApiResponseMeta(
        status=404,
        http_version="1.1",
        headers=HttpHeaders(),
        duration=0.0,
        node=NodeConfig(
            "localhost", "http", 9200, path_prefix="", headers=HttpHeaders()
        ),
    )
    return NotFoundError("not_found", meta, {})


class _FakeESIndices:
    def __init__(self, owner: _FakeESClient) -> None:
        self._owner = owner

    def create(self, **kwargs: Any) -> dict[str, Any]:
        self._owner.indices_created.add(kwargs["index"])
        return {
            "acknowledged": True,
            "shards_acknowledged": True,
            "index": kwargs["index"],
        }

    def refresh(self, index: str) -> dict[str, Any]:
        del index
        return {"_shards": {"total": 1, "successful": 1, "failed": 0}}


class _FakeESClient:
    def __init__(self) -> None:
        self.docs: dict[tuple[str, str], dict[str, Any]] = {}
        self.closed = 0
        self.indices = _FakeESIndices(self)
        self.indices_created: set[str] = set()
        self.transport = object()

    def ping(self) -> bool:
        return True

    def options(self, **kwargs: Any) -> _FakeESClient:
        del kwargs
        return self

    def close(self) -> None:
        self.closed += 1

    def index(self, **kwargs: Any) -> dict[str, Any]:
        index = kwargs["index"]
        doc_id = kwargs["id"]
        key = (index, doc_id)
        existed = key in self.docs
        self.docs[key] = dict(kwargs["document"])
        return {
            "_index": index,
            "_id": doc_id,
            "result": "updated" if existed else "created",
            "_shards": {"total": 2, "successful": 1, "failed": 0},
        }

    def get(self, index: str, id: str) -> dict[str, Any]:  # noqa: A002
        doc = self.docs.get((index, id))
        if doc is None:
            raise _es_not_found()
        return {"_index": index, "_id": id, "_source": dict(doc)}

    def delete(self, index: str, id: str, **kwargs: Any) -> dict[str, Any]:  # noqa: A002
        del kwargs
        removed = self.docs.pop((index, id), None)
        return {
            "_index": index,
            "_id": id,
            "result": "deleted" if removed is not None else "not_found",
            "_shards": {"total": 2, "successful": 1, "failed": 0},
        }

    def exists(self, index: str, id: str) -> bool:  # noqa: A002
        return (index, id) in self.docs

    def count(self, index: str, query: dict[str, Any]) -> dict[str, Any]:
        term = query.get("term", {})
        field, value = next(iter(term.items())) if term else ("", None)
        name = field.split(".")[0]
        matched = sum(
            1
            for (doc_index, _doc_id), doc in self.docs.items()
            if doc_index == index and doc.get(name) == value
        )
        return {
            "count": matched,
            "_shards": {"total": 1, "successful": 1, "failed": 0},
        }

    def delete_by_query(self, index: str, query: dict[str, Any]) -> dict[str, Any]:
        keys = [key for key in self.docs if key[0] == index]
        if "match_all" in query:
            matched = keys
        elif "prefix" in query:
            body = query["prefix"]
            field, prefix = next(iter(body.items()))
            name = field.split(".")[0]
            matched = [
                key
                for key in keys
                if isinstance(self.docs[key].get(name), str)
                and self.docs[key][name].startswith(str(prefix))
            ]
        else:
            matched = []
        for key in matched:
            del self.docs[key]
        return {
            "timed_out": False,
            "took": 1,
            "total": len(matched),
            "deleted": len(matched),
            "batches": 1,
            "version_conflicts": 0,
            "noops": 0,
            "retries": {"bulk": 0, "search": 0},
            "throttled_millis": 0,
            "requests_per_second": -1.0,
            "throttled_until_millis": 0,
            "failures": [],
        }


def _connect_storage_fake(mocker: Any, backend_name: str) -> tuple[Any, Any]:
    if backend_name == "redis":
        fake = _FakeRedis()
        mocker.patch("scrapy_extension.backends.redis.Redis", return_value=fake)
        backend = RedisBackend(RedisSettings())
        backend.connect()
        return backend, fake
    if backend_name == "memcached":
        fake = _FakeMemcachedClient()
        mocker.patch.object(memcached_mod, "MemcachedClient", return_value=fake)
        backend = MemcachedBackend(MemcachedSettings())
        backend.connect()
        return backend, fake
    if backend_name == "dynamodb":
        fake = _FakeDynamoClient()
        session = _FakeDynamoSession(fake)
        mocker.patch.object(boto3.session, "Session", return_value=session)
        backend = DynamoDBBackend(DynamoDBSettings())
        backend.connect()
        return backend, fake
    if backend_name == "mongodb":
        client = mocker.MagicMock(name="mongo-client")
        client.admin.command.return_value = {"ok": 1}
        mocker.patch(
            "scrapy_extension.backends.mongodb.MongoClient", return_value=client
        )
        backend = MongoDBBackend(MongoDBSettings())
        backend.connect()
        fake = _FakeMongoCollection()
        backend._storage_collection = fake
        return backend, fake
    if backend_name == "elasticsearch":
        fake = _FakeESClient()
        mocker.patch(
            "scrapy_extension.backends.elasticsearch.Elasticsearch", return_value=fake
        )
        backend = ElasticSearchBackend(ElasticSearchSettings())
        backend.connect()
        return backend, fake
    raise AssertionError(backend_name)


@storage_backends
def test_storage_round_trip_and_ttl_with_fake_client(
    mocker: Any, backend_name: str
) -> None:
    backend, _fake = _connect_storage_fake(mocker, backend_name)
    key = "item:1"
    try:
        assert backend.retrieve(key) is None
        assert backend.exists(key) is False
        assert backend.delete(key) is False
        assert backend.ttl(key) is None

        assert backend.store(key, b"payload") is None
        assert backend.retrieve(key) == b"payload"
        assert backend.exists(key) is True
        assert backend.ttl(key) is None

        assert backend.store(key, b"ttl-payload", ttl=60) is None
        assert backend.retrieve(key) == b"ttl-payload"
        ttl_value = backend.ttl(key)
        if backend_name == "memcached":
            # Documented divergence: Memcached cannot inspect remaining TTL.
            assert ttl_value is None
        else:
            assert type(ttl_value) is int
            assert 0 <= ttl_value <= 60

        assert backend.store(key, b"permanent") is None
        assert backend.retrieve(key) == b"permanent"
        assert backend.ttl(key) is None

        assert backend.delete(key) is True
        assert backend.delete(key) is False
        assert backend.retrieve(key) is None
        assert backend.exists(key) is False
    finally:
        _disconnect_quietly(backend)


@pytest.mark.parametrize(
    "backend_name", ["redis", "mongodb", "elasticsearch", "dynamodb"]
)
def test_clear_storage_is_scoped_and_clears_all_with_fake_client(
    mocker: Any, backend_name: str
) -> None:
    backend, _fake = _connect_storage_fake(mocker, backend_name)
    try:
        for key in ("alpha:1", "alpha:2", "beta:1"):
            assert backend.store(key, b"value") is None

        assert backend.clear_storage(prefix="alpha:") is None
        assert backend.exists("alpha:1") is False
        assert backend.exists("alpha:2") is False
        assert backend.exists("beta:1") is True
        assert backend.retrieve("beta:1") == b"value"

        assert backend.clear_storage() is None
        assert backend.exists("beta:1") is False
    finally:
        _disconnect_quietly(backend)


def test_memcached_clear_storage_capability_divergence(mocker: Any) -> None:
    client = mocker.MagicMock(name="memcached-client")
    client.stats.return_value = {}
    mocker.patch.object(memcached_mod, "MemcachedClient", return_value=client)
    backend = MemcachedBackend(MemcachedSettings())
    backend.connect()
    try:
        with pytest.raises(NotImplementedError) as exc_info:
            backend.clear_storage(prefix="alpha:")
        assert type(exc_info.value) is NotImplementedError
        assert "prefix" in str(exc_info.value)
        assert "Memcached" in str(exc_info.value)
        client.flush_all.assert_not_called()

        with pytest.raises(NotImplementedError) as exc_info:
            backend.clear_storage()
        assert type(exc_info.value) is NotImplementedError
        assert "allow_flush_all" in str(exc_info.value)
        client.flush_all.assert_not_called()
    finally:
        _disconnect_quietly(backend)

    allowed = MemcachedBackend(MemcachedSettings(allow_flush_all=True))
    allowed_client = mocker.MagicMock(name="memcached-allowed-client")
    allowed_client.stats.return_value = {}
    allowed_client.flush_all.return_value = True
    mocker.patch.object(memcached_mod, "MemcachedClient", return_value=allowed_client)
    try:
        allowed.connect()
        assert allowed.clear_storage() is None
        allowed_client.flush_all.assert_called_once_with()
        with pytest.raises(NotImplementedError):
            allowed.clear_storage(prefix="alpha:")
        assert allowed_client.flush_all.call_count == 1
    finally:
        _disconnect_quietly(allowed)


@storage_backends
def test_list_storage_keys_default_is_not_implemented(backend_name: str) -> None:
    backend = _make_backend(backend_name)
    with pytest.raises(NotImplementedError) as exc_info:
        backend.list_storage_keys()
    assert type(exc_info.value) is NotImplementedError
    with pytest.raises(NotImplementedError):
        backend.list_storage_keys(prefix="items:", limit=10)
