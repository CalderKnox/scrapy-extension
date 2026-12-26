"""Round-9 hardening regressions for Memcached and DynamoDB backends."""

from __future__ import annotations

import traceback
from types import SimpleNamespace
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

import scrapy_extension.backends.dynamodb as dynamodb_mod
import scrapy_extension.backends.memcached as memcached_mod
from scrapy_extension.backends.dynamodb import DynamoDBBackend
from scrapy_extension.backends.memcached import MemcachedBackend
from scrapy_extension.exceptions import StorageError
from scrapy_extension.settings import DynamoDBSettings, MemcachedSettings


class _EmulatingMemcachedClient:
    """Deterministic pymemcache stand-in with raw-client value semantics."""

    def __init__(self) -> None:
        self.values: dict[str, bytes] = {}
        self.closed = 0
        self.closed_values: list[str] | None = None

    def stats(self) -> dict[str, str]:
        return {}

    def set(self, key: str, data: object, expire: int = 0) -> bool:
        del expire
        # Mirrors pymemcache's raw client: values that are not exact bytes are
        # stringified before hitting the protocol frame.
        if not isinstance(data, bytes):
            data = str(data).encode("ascii")
        self.values[key] = data
        return True

    def get(self, key: str) -> bytes | None:
        return self.values.get(key)

    def delete(self, key: str) -> bool:
        return self.values.pop(key, None) is not None

    def flush_all(self) -> bool:
        self.values.clear()
        return True

    def close(self) -> None:
        self.closed += 1


class _ExplodingStringError(Exception):
    """An SDK failure whose __str__ raises and contains a private marker."""

    def __init__(self, marker: str) -> None:
        super().__init__(marker)
        self.marker = marker
        self.str_calls = 0

    def __str__(self) -> str:
        self.str_calls += 1
        raise RuntimeError(self.marker)


def _memcached_backend(
    mocker: Any, client: Any, *, allow_flush_all: bool = False
) -> MemcachedBackend:
    mocker.patch.object(memcached_mod, "MemcachedClient", return_value=client)
    backend = MemcachedBackend(MemcachedSettings(allow_flush_all=allow_flush_all))
    backend.connect()
    return backend


@pytest.mark.parametrize("data", ["text", 42, True, None, [], {}])
def test_memcached_rejects_nonbinary_data_before_set(mocker: Any, data: Any) -> None:
    client = mocker.MagicMock()
    client.stats.return_value = {}
    client.set.return_value = True
    backend = _memcached_backend(mocker, client)

    with pytest.raises(
        TypeError, match="^data must be bytes, bytearray, or memoryview$"
    ):
        backend.store("key", data=data, ttl=60)

    client.set.assert_not_called()


class _MisleadingBytes(bytes):
    def __bytes__(self) -> bytes:
        return b"not the stored buffer"

    def __buffer__(self, flags: int) -> memoryview:
        raise AssertionError("must not request a subclass buffer")


class _MisleadingBytearray(bytearray):
    def __bytes__(self) -> bytes:
        return b"not the stored buffer"

    def __buffer__(self, flags: int) -> memoryview:
        raise AssertionError("must not request a subclass buffer")


@given(st.binary(max_size=64))
@settings(max_examples=25, deadline=None, derandomize=True)
def test_memcached_store_preserves_byte_like_binary_payloads(
    payload: bytes,
) -> None:
    """bytearray/memoryview must reach pymemcache as bytes, not repr text."""
    original = memcached_mod.MemcachedClient
    fake = _EmulatingMemcachedClient()
    try:
        memcached_mod.MemcachedClient = lambda *args, **kwargs: fake  # type: ignore[assignment]
        backend = MemcachedBackend(MemcachedSettings())
        backend.connect()
        for key, value in (
            ("bytes", payload),
            ("subclass", _MisleadingBytes(payload)),
            ("bytearray", bytearray(payload)),
            ("mutable-subclass", _MisleadingBytearray(payload)),
            ("memoryview", memoryview(payload)),
        ):
            backend.store(key, value)
            assert type(fake.values[key]) is bytes
            assert fake.values[key] == payload
            assert backend.retrieve(key) == payload
        backend.disconnect()
    finally:
        memcached_mod.MemcachedClient = original  # type: ignore[assignment]


@pytest.mark.parametrize(
    ("operation", "client_attr", "expected_message"),
    [
        ("store", "set", "Memcached storage store failed."),
        ("retrieve", "get", "Memcached storage retrieve failed."),
        ("delete", "delete", "Memcached storage delete failed."),
        ("exists", "get", "Memcached storage existence check failed."),
        ("clear_storage", "flush_all", "Memcached storage clear failed."),
    ],
)
def test_memcached_hostile_driver_exception_str_cannot_escape_boundary(
    mocker: Any,
    operation: str,
    client_attr: str,
    expected_message: str,
) -> None:
    """The backend must never stringify a driver exception before redaction."""
    marker = "round9-memcached-hostile-str-marker"
    client = mocker.MagicMock()
    client.stats.return_value = {}
    client.set.return_value = True
    client.delete.return_value = False
    client.get.return_value = None
    client.flush_all.return_value = True
    hostile = _ExplodingStringError(marker)
    getattr(client, client_attr).side_effect = hostile
    backend = _memcached_backend(
        mocker, client, allow_flush_all=operation == "clear_storage"
    )

    with pytest.raises(StorageError) as exc_info:
        if operation == "store":
            backend.store("key", b"value")
        elif operation == "clear_storage":
            backend.clear_storage()
        else:
            getattr(backend, operation)("key")

    error = exc_info.value
    assert type(error) is StorageError
    assert str(error) == expected_message
    assert error.operation == operation
    assert error.key is None
    assert error.__cause__ is None
    assert error.__context__ is None
    assert hostile.str_calls == 0
    assert marker not in repr(vars(error))
    assert marker not in "".join(traceback.format_exception(error))


# ---------------------------------------------------------------------------
# DynamoDB fakes
# ---------------------------------------------------------------------------


class _FakeTable:
    def __init__(self, client: Any) -> None:
        self.meta = SimpleNamespace(client=client)
        self.table_status = "ACTIVE"

    def load(self) -> None:
        return None

    def wait_until_exists(self) -> None:
        return None


class _FakeResource:
    def __init__(self, client: Any) -> None:
        self.meta = SimpleNamespace(client=client)
        self._table = _FakeTable(client)
        self.table_names: list[str] = []

    def Table(self, name: str) -> _FakeTable:  # noqa: N802
        self.table_names.append(name)
        return self._table

    def create_table(self, **_kwargs: Any) -> _FakeTable:
        return self._table


class _FakeSession:
    def __init__(self, resource: _FakeResource) -> None:
        self._resource = resource

    def resource(self, _service: str, **_kwargs: Any) -> _FakeResource:
        return self._resource


class _FakeDdbClient:
    def __init__(self) -> None:
        self.put_calls: list[dict[str, Any]] = []
        self.get_calls: list[dict[str, Any]] = []
        self.delete_calls: list[dict[str, Any]] = []
        self.scan_calls: list[dict[str, Any]] = []
        self.describe_calls: list[dict[str, Any]] = []
        self.get_response: Any = {}
        self.scan_response: Any = {"Items": []}
        self.delete_response: Any = {}
        self.put_error: BaseException | None = None
        self.get_error: BaseException | None = None

    def describe_table(self, **kwargs: Any) -> dict[str, Any]:
        self.describe_calls.append(kwargs)
        return {"Table": {"TableStatus": "ACTIVE"}}

    def put_item(self, **kwargs: Any) -> dict[str, Any]:
        self.put_calls.append(kwargs)
        if self.put_error is not None:
            raise self.put_error
        return {}

    def get_item(self, **kwargs: Any) -> Any:
        self.get_calls.append(kwargs)
        if self.get_error is not None:
            raise self.get_error
        return self.get_response

    def delete_item(self, **kwargs: Any) -> Any:
        self.delete_calls.append(kwargs)
        return self.delete_response

    def scan(self, **kwargs: Any) -> Any:
        self.scan_calls.append(kwargs)
        return self.scan_response


def _connected_dynamodb(
    mocker: Any, client: _FakeDdbClient | None = None
) -> tuple[DynamoDBBackend, _FakeDdbClient]:
    fake_client = client if client is not None else _FakeDdbClient()
    resource = _FakeResource(fake_client)
    session = _FakeSession(resource)
    mocker.patch.object(dynamodb_mod.boto3.session, "Session", return_value=session)
    backend = DynamoDBBackend(DynamoDBSettings())
    backend.connect()
    return backend, fake_client


@pytest.mark.parametrize(
    ("method_name", "expected_operation"),
    [("retrieve", "retrieve"), ("exists", "exists"), ("ttl", "ttl")],
)
@pytest.mark.parametrize(
    "item",
    [
        pytest.param({"pk": "other-key", "value": b"secret"}, id="wrong-pk"),
        pytest.param({"value": b"secret"}, id="missing-pk"),
    ],
)
def test_dynamodb_reads_reject_foreign_or_missing_partition_key(
    mocker: Any, method_name: str, expected_operation: str, item: dict[str, Any]
) -> None:
    backend, client = _connected_dynamodb(mocker)
    client.get_response = {"Item": item}

    with pytest.raises(StorageError) as exc_info:
        getattr(backend, method_name)("key1")

    error = exc_info.value
    assert str(error) == "DynamoDB returned a malformed Item mapping"
    assert error.operation == expected_operation
    assert error.key is None
    assert error.__cause__ is None
    assert client.delete_calls == []


@pytest.mark.parametrize(
    ("method_name", "expected_result"),
    [("retrieve", None), ("exists", False), ("ttl", None)],
)
def test_dynamodb_expired_revisioned_item_reap_is_revision_fenced(
    mocker: Any,
    method_name: str,
    expected_result: object,
) -> None:
    backend, client = _connected_dynamodb(mocker)
    mocker.patch.object(dynamodb_mod.time, "time", return_value=1_000.0)
    revision = "a" * 32
    client.get_response = {
        "Item": {
            "pk": "key",
            "value": b"expired",
            "expire_at": 999.0,
            "_scrapy_revision": revision,
        }
    }

    assert getattr(backend, method_name)("key") is expected_result

    assert client.delete_calls == [
        {
            "TableName": "scrapy-extension",
            "Key": {"pk": "key"},
            "ConditionExpression": "expire_at = :exp AND #revision = :revision",
            "ExpressionAttributeNames": {"#revision": "_scrapy_revision"},
            "ExpressionAttributeValues": {
                ":exp": 999.0,
                ":revision": revision,
            },
        }
    ]


class _ConcurrentWriteDdbClient(_FakeDdbClient):
    """Stateful fake that swaps in a fresh same-expiry row before the delete."""

    def __init__(self, initial: dict[str, Any], replacement: dict[str, Any]) -> None:
        super().__init__()
        self.item = dict(initial)
        self.replacement: dict[str, Any] | None = dict(replacement)

    def get_item(self, **kwargs: Any) -> dict[str, Any]:
        self.get_calls.append(kwargs)
        return {"Item": dict(self.item)} if self.item else {}

    def delete_item(self, **kwargs: Any) -> dict[str, Any]:
        self.delete_calls.append(kwargs)
        if self.replacement is not None:
            self.item = self.replacement
            self.replacement = None
        condition = kwargs["ConditionExpression"]
        values = kwargs["ExpressionAttributeValues"]
        matched = self.item.get("expire_at") == values.get(":exp")
        if "#revision = :revision" in condition:
            matched = matched and (
                self.item.get("_scrapy_revision") == values.get(":revision")
            )
        if not matched:
            error = Exception("conditional check failed")
            error.response = {"Error": {"Code": "ConditionalCheckFailedException"}}  # type: ignore[attr-defined]
            raise error
        deleted = self.item
        self.item = {}
        return {"Attributes": deleted}


def test_dynamodb_lazy_reap_revision_cas_preserves_same_expiry_concurrent_write(
    mocker: Any,
) -> None:
    old_revision = "0" * 32
    new_revision = "1" * 32
    initial = {
        "pk": "key",
        "value": b"old",
        "expire_at": 999.0,
        "_scrapy_revision": old_revision,
    }
    replacement = {
        "pk": "key",
        "value": b"fresh",
        "expire_at": 999.0,
        "_scrapy_revision": new_revision,
    }
    client = _ConcurrentWriteDdbClient(initial, replacement)
    backend, _ = _connected_dynamodb(mocker, client)
    mocker.patch.object(dynamodb_mod.time, "time", return_value=1_000.0)

    assert backend.retrieve("key") is None

    assert client.item == replacement
    assert len(client.delete_calls) == 1
    call = client.delete_calls[0]
    assert call["ConditionExpression"] == "expire_at = :exp AND #revision = :revision"
    assert call["ExpressionAttributeValues"] == {
        ":exp": 999.0,
        ":revision": old_revision,
    }

    mocker.patch.object(dynamodb_mod.time, "time", return_value=900.0)
    assert backend.retrieve("key") == b"fresh"
    assert len(client.delete_calls) == 1


class _ExplodingResponseError(Exception):
    def __init__(self, marker: str) -> None:
        super().__init__(marker)
        self.marker = marker
        self.response_reads = 0

    @property
    def response(self) -> Any:
        self.response_reads += 1
        raise RuntimeError(self.marker)


class _HostileMapping(dict[str, Any]):
    def __init__(self, marker: str) -> None:
        super().__init__()
        self.marker = marker

    def get(self, *_args: Any, **_kwargs: Any) -> Any:
        raise RuntimeError(self.marker)


def _with_hostile_response(marker: str) -> Exception:
    error = Exception(marker)
    error.response = _HostileMapping(marker)  # type: ignore[attr-defined]
    return error


@pytest.mark.parametrize(
    "error_factory",
    [
        pytest.param(_ExplodingResponseError, id="raising-property"),
        pytest.param(
            lambda marker: _with_hostile_response(marker), id="hostile-mapping"
        ),
    ],
)
def test_dynamodb_hostile_sdk_exception_cannot_escape_store_boundary(
    mocker: Any, error_factory: Any
) -> None:
    marker = "round9-dynamodb-hostile-sdk-marker"
    backend, client = _connected_dynamodb(mocker)
    client.put_error = error_factory(marker)

    with pytest.raises(StorageError) as exc_info:
        backend.store("key", b"value")

    error = exc_info.value
    assert type(error) is StorageError
    assert str(error) == "DynamoDB storage store failed."
    assert error.operation == "store"
    assert error.key is None
    assert error.__cause__ is None
    assert error.__context__ is None
    assert marker not in repr(vars(error))
    assert marker not in "".join(traceback.format_exception(error))


class _HostileFloat(float):
    dispatch_count = 0

    def __float__(self) -> float:
        type(self).dispatch_count += 1
        raise RuntimeError("round9-dynamodb-hostile-float-marker")


class _HostileInt(int):
    dispatch_count = 0

    def __float__(self) -> float:
        type(self).dispatch_count += 1
        raise RuntimeError("round9-dynamodb-hostile-int-marker")


@pytest.mark.parametrize(
    ("hostile_value", "hostile_type"),
    [
        (_HostileFloat(1.0), _HostileFloat),
        (_HostileInt(1), _HostileInt),
    ],
)
def test_dynamodb_expiry_rejects_numeric_subclasses_without_dispatch(
    mocker: Any, hostile_value: object, hostile_type: type[Any]
) -> None:
    backend, client = _connected_dynamodb(mocker)
    hostile_type.dispatch_count = 0
    client.get_response = {
        "Item": {"pk": "key", "value": b"x", "expire_at": hostile_value}
    }

    with pytest.raises(StorageError) as exc_info:
        backend.retrieve("key")

    error = exc_info.value
    assert str(error) == "DynamoDB item has a non-numeric expire_at attribute"
    assert error.operation == "retrieve"
    assert error.key is None
    assert hostile_type.dispatch_count == 0
    assert client.delete_calls == []


@pytest.mark.parametrize("data", ["text", 42, True, None, [], {}])
def test_dynamodb_rejects_nonbinary_data_before_put(mocker: Any, data: Any) -> None:
    backend, client = _connected_dynamodb(mocker)

    with pytest.raises(
        TypeError, match="^data must be bytes, bytearray, or memoryview$"
    ):
        backend.store("key", data)

    assert not client.put_calls


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param(b"payload", id="bytes"),
        pytest.param(_MisleadingBytes(b"payload"), id="bytes-subclass"),
        pytest.param(bytearray(b"payload"), id="bytearray"),
        pytest.param(_MisleadingBytearray(b"payload"), id="bytearray-subclass"),
        pytest.param(memoryview(b"payload"), id="memoryview"),
        pytest.param(memoryview(b"p.a.y.l.o.a.d")[::2], id="strided-view"),
    ],
)
def test_dynamodb_store_normalizes_byte_like_payloads(
    mocker: Any, payload: bytes | bytearray | memoryview
) -> None:
    backend, client = _connected_dynamodb(mocker)

    backend.store("key", payload)

    stored = client.put_calls[0]["Item"]["value"]
    assert type(stored) is bytes
    assert stored == b"payload"
