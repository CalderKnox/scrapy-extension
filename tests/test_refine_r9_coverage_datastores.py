"""Focused round-9 coverage for Elasticsearch, MongoDB, and DynamoDB helpers.

These tests exercise defensive helper branches that malformed or hostile SDK
replies reach only on narrow error paths: unhashable mapping keys, exploding
attribute probes, legacy mapping shapes, malformed domain markers, huge numeric
ping replies, and timedelta failures.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, tzinfo
from types import SimpleNamespace
from typing import Any

import pytest
from bson.decimal128 import Decimal128

import scrapy_extension.backends.dynamodb as dynamodb_module
import scrapy_extension.backends.elasticsearch as es_module
import scrapy_extension.backends.mongodb as mongo_module
from scrapy_extension.backends.elasticsearch import (
    ElasticSearchBackend,
    _api_error_has_type,
    _decode_queue_hit,
    _ElasticSearchResponseError,
    _index_mapping_properties,
    _mapping_drift_fields,
    _normalize_exists_response,
    _validate_search_response,
)
from scrapy_extension.backends.mongodb import (
    MongoDBBackend,
    _coerce_bytes_like,
    _mapping_get,
    _queue_result_payload,
)
from scrapy_extension.exceptions import (
    BackendConnectionError,
    QueueError,
    StorageError,
)
from scrapy_extension.settings import MongoDBSettings
from scrapy_extension.settings.elasticsearch import ElasticSearchSettings

_VALID_QUEUE_PROPERTIES = es_module._ELASTICSEARCH_QUEUE_INDEX_MAPPING["properties"]


def _es_queue_properties() -> dict[str, Any]:
    return {
        "queue_name": es_module._logical_name_field_mapping(),
        "priority": {"type": "double"},
        "created_at": {"type": "date"},
    }


def _mongo_backend(mocker: Any) -> MongoDBBackend:
    backend = MongoDBBackend(MongoDBSettings())
    backend._client = mocker.MagicMock(name="mongo-client")
    backend._db = mocker.MagicMock(name="mongo-db")
    backend._queue_collection = mocker.MagicMock(name="mongo-queue")
    backend._set_collection = mocker.MagicMock(name="mongo-sets")
    backend._storage_collection = mocker.MagicMock(name="mongo-storage")
    return backend


# ---------------------------------------------------------------------------
# Elasticsearch helpers
# ---------------------------------------------------------------------------


def test_es_safe_issubclass_and_mapping_get_cover_exception_guards() -> None:
    assert es_module._safe_issubclass(1, dict) is False  # type: ignore[arg-type]
    assert es_module._mapping_get({}, []) is es_module._MALFORMED  # type: ignore[arg-type]
    assert es_module._mapping_get(object(), "key", default={}) is es_module._MALFORMED
    assert es_module._mapping_get({}, [], default=[]) is es_module._MALFORMED  # type: ignore[arg-type]


def test_es_health_bool_covers_float_exception_guard(mocker: Any) -> None:
    class _ExplodingMath:
        @staticmethod
        def isfinite(value: float) -> bool:
            del value
            raise RuntimeError("math explosion")

    mocker.patch.object(es_module, "math", _ExplodingMath())
    assert es_module._coerce_health_bool(1.0) is False


def test_es_normalize_exists_handles_exploding_meta_status_and_body() -> None:
    class _ExplodingMeta:
        @property
        def meta(self) -> Any:
            raise RuntimeError("meta explosion")

        body = True

    assert _normalize_exists_response(_ExplodingMeta()) is True

    class _ExplodingStatus:
        @property
        def status(self) -> Any:
            raise RuntimeError("status explosion")

    class _ExplodingStatusResponse:
        meta = _ExplodingStatus()
        body = False

    assert _normalize_exists_response(_ExplodingStatusResponse()) is False

    class _ExplodingBody:
        @property
        def body(self) -> Any:
            raise RuntimeError("body explosion")

    class _ExplodingBodyResponse:
        meta = SimpleNamespace(status="not-an-int")

        @property
        def body(self) -> Any:
            raise RuntimeError("body explosion")

    with pytest.raises(BackendConnectionError) as exc_info:
        _normalize_exists_response(_ExplodingBodyResponse())
    assert str(exc_info.value) == es_module._ELASTICSEARCH_SET_CONTAINS_ERROR
    # The direct exploding-body class is also used by the ApiError probe test.
    assert _api_error_has_type(_ExplodingBody(), "x") is False


def test_es_mapping_drift_fields_covers_nonmapping_date_and_keyword_paths() -> None:
    expected = _VALID_QUEUE_PROPERTIES

    properties = _es_queue_properties()
    properties["queue_name"] = "text"
    assert _mapping_drift_fields(properties, expected) == ["queue_name"]

    properties = _es_queue_properties()
    properties["created_at"] = {"type": "text"}
    assert _mapping_drift_fields(properties, expected) == ["created_at"]

    properties = _es_queue_properties()
    properties["queue_name"] = {
        "type": "text",
        "fields": {"keyword": "not-a-mapping"},
    }
    assert _mapping_drift_fields(properties, expected) == ["queue_name"]

    properties = _es_queue_properties()
    properties["queue_name"] = {
        "type": "text",
        "fields": {"keyword": {"type": "text"}},
    }
    assert _mapping_drift_fields(properties, expected) == ["queue_name"]

    properties = _es_queue_properties()
    properties["queue_name"] = {
        "type": "text",
        "fields": {"keyword": {"type": "keyword"}},
    }
    assert _mapping_drift_fields(properties, expected) == []


def test_es_index_mapping_properties_covers_legacy_response_shapes() -> None:
    expected_properties = {"queue_name": {"type": "text"}}

    assert (
        _index_mapping_properties(
            {"idx": "legacy", "properties": expected_properties}, "idx"
        )
        == expected_properties
    )
    assert (
        _index_mapping_properties(
            {"idx": None, "mappings": {"properties": expected_properties}}, "idx"
        )
        == expected_properties
    )
    assert _index_mapping_properties({"idx": "legacy"}, "idx") is None
    assert (
        _index_mapping_properties({"idx": {"properties": expected_properties}}, "idx")
        == expected_properties
    )
    assert _index_mapping_properties({"idx": {"mappings": "invalid"}}, "idx") is None
    assert (
        _index_mapping_properties(
            {"idx": {"mappings": {"properties": ["invalid"]}}}, "idx"
        )
        is None
    )


def test_es_api_error_has_type_covers_exploding_body_and_root_causes() -> None:
    class _ExplodingBody:
        @property
        def body(self) -> Any:
            raise RuntimeError("body explosion")

    assert _api_error_has_type(_ExplodingBody(), "target") is False

    error = SimpleNamespace(
        body={
            "error": {
                "type": "other",
                "root_cause": ["not-a-mapping", {"type": "still-other"}],
            }
        }
    )
    assert _api_error_has_type(error, "target") is False


def test_es_validate_search_response_rejects_nonmapping_total() -> None:
    response = {
        "timed_out": False,
        "_shards": {"total": 1, "successful": 1, "failed": 0},
        "hits": {"total": 1, "hits": []},
    }
    with pytest.raises(_ElasticSearchResponseError):
        _validate_search_response(response)


def test_es_decode_queue_hit_without_expected_queue_name_skips_legacy_check() -> None:
    hit = {
        "_id": "doc-1",
        "_seq_no": 7,
        "_primary_term": 2,
        "_source": {"item": "cGF5bG9hZA=="},
    }
    assert _decode_queue_hit(hit) == ("doc-1", 7, 2, b"payload")


def test_es_mutated_host_policy_error_covers_invalid_and_loopback_hosts() -> None:
    backend = ElasticSearchBackend(ElasticSearchSettings())

    assert backend._mutated_host_policy_error({"hosts": "http://localhost"}) is None
    assert (
        backend._mutated_host_policy_error({"hosts": ["http://localhost", 1]}) is None
    )
    assert (
        backend._mutated_host_policy_error(
            {
                "hosts": [
                    "http://[::1",
                    "https://localhost:9200",
                    "ftp://example.com",
                    "http://127.0.0.1:9200",
                ]
            }
        )
        is None
    )


def test_es_mapping_drift_warning_covers_getattr_and_failing_drift_probe(
    mocker: Any,
) -> None:
    class _ExplodingIndicesClient:
        @property
        def indices(self) -> Any:
            raise RuntimeError("indices explosion")

    warning = mocker.patch("scrapy_extension.backends.elasticsearch.logger.warning")
    ElasticSearchBackend._warn_existing_index_mapping_drift(
        _ExplodingIndicesClient(), "idx", {}
    )
    warning.assert_not_called()

    response = {
        "idx": {
            "mappings": {
                "properties": {
                    "queue_name": {
                        "type": "text",
                        "fields": {
                            "keyword": {
                                "type": "keyword",
                                "ignore_above": 256,
                            }
                        },
                    }
                }
            }
        }
    }
    client = SimpleNamespace(
        indices=SimpleNamespace(get_mapping=lambda **_kwargs: response)
    )
    ElasticSearchBackend._warn_existing_index_mapping_drift(client, "idx", {})
    warning.assert_not_called()

    mocker.patch.object(
        es_module, "_mapping_drift_fields", side_effect=RuntimeError("drift explosion")
    )
    ElasticSearchBackend._warn_existing_index_mapping_drift(
        client, "idx", {"properties": {"queue_name": {}}}
    )
    warning.assert_not_called()


def test_es_is_connected_outer_exception_returns_false(mocker: Any) -> None:
    backend = ElasticSearchBackend(ElasticSearchSettings())
    mocker.patch.object(
        backend, "_lease_existing_generation", side_effect=RuntimeError("lease failure")
    )
    assert backend.is_connected() is False


def test_es_storage_source_covers_mapping_protocol_and_copy_failure(
    mocker: Any,
) -> None:
    class _MappingSource:
        def __init__(
            self, data: dict[str, Any] | None = None, *, explode: bool = False
        ) -> None:
            self._data = data or {}
            self._explode = explode

        def keys(self) -> Any:
            if self._explode:
                raise RuntimeError("keys explosion")
            return self._data.keys()

        def __getitem__(self, key: str) -> Any:
            return self._data[key]

    original = es_module._is_mapping_like

    def patched(value: object) -> bool:
        if type(value) is _MappingSource:
            return True
        return original(value)

    mocker.patch.object(es_module, "_is_mapping_like", side_effect=patched)

    assert ElasticSearchBackend._storage_source(
        {"_source": _MappingSource({"data": "cGF5bG9hZA=="})}, "key", "retrieve"
    ) == {"data": "cGF5bG9hZA=="}

    with pytest.raises(StorageError) as exc_info:
        ElasticSearchBackend._storage_source(
            {"_source": _MappingSource(explode=True)}, "key", "retrieve"
        )
    assert "missing object _source" in str(exc_info.value)
    assert exc_info.value.operation == "retrieve"
    assert exc_info.value.key == "key"


# ---------------------------------------------------------------------------
# MongoDB helpers
# ---------------------------------------------------------------------------


def test_mongodb_safe_issubclass_and_mapping_get_cover_exception_guards() -> None:
    assert mongo_module._safe_issubclass(1, dict) is False  # type: ignore[arg-type]
    assert _mapping_get({}, []) is mongo_module._MALFORMED  # type: ignore[arg-type]
    assert _mapping_get(object(), "key") is mongo_module._MALFORMED
    assert _mapping_get(object(), "key", default=[]) is mongo_module._MALFORMED
    assert _mapping_get({}, [], default=[]) is mongo_module._MALFORMED  # type: ignore[arg-type]


def test_mongodb_byte_like_coercion_reads_only_real_binary_contents(
    mocker: Any,
) -> None:
    from tests._binary_payload import HookedBytes

    class HookedBytearray(bytearray):
        def __bytes__(self) -> bytes:
            return b"alias"

        def __buffer__(self, flags: int) -> memoryview:
            return memoryview(b"alias")

    for factory in (bytearray, HookedBytes, HookedBytearray):
        payload = _coerce_bytes_like(factory(b"payload"))
        assert type(payload) is bytes
        assert payload == b"payload"

    for reported_type in (bytes, bytearray):
        impostor = mocker.Mock(spec=reported_type)
        assert isinstance(impostor, reported_type)
        assert _coerce_bytes_like(impostor) is None


def test_mongodb_queue_result_priority_covers_decimal_and_subclass_exceptions(
    mocker: Any,
) -> None:
    base = {
        "queue_name": "jobs",
        "item": b"payload",
        "created_at": datetime.now(tz=UTC),
    }
    malformed_decimal = object.__new__(Decimal128)
    assert (
        _queue_result_payload(
            {**base, "priority": malformed_decimal},
            "jobs",
        )
        is None
    )

    class _IntPriorityCandidate:
        pass

    class _FloatPriorityCandidate:
        pass

    original = mongo_module._safe_issubclass

    def patched(value_type: type[object], expected: Any) -> bool:
        if value_type is _IntPriorityCandidate and expected is int:
            return True
        if value_type is _FloatPriorityCandidate and expected is float:
            return True
        return original(value_type, expected)

    mocker.patch.object(mongo_module, "_safe_issubclass", side_effect=patched)
    assert (
        _queue_result_payload({**base, "priority": _IntPriorityCandidate()}, "jobs")
        is None
    )
    assert (
        _queue_result_payload({**base, "priority": _FloatPriorityCandidate()}, "jobs")
        is None
    )


def test_mongodb_read_collection_domain_marker_treats_missing_field_as_none() -> None:
    collection = SimpleNamespace(
        find=lambda *_args, **_kwargs: SimpleNamespace(limit=lambda _count: iter([{}]))
    )
    assert MongoDBBackend._read_collection_domain_marker(collection) == (True, None)


def test_mongodb_ping_response_handles_huge_numeric_overflow() -> None:
    huge = 10**400
    assert MongoDBBackend._ping_response_succeeded({"ok": huge}) is False
    assert MongoDBBackend._ping_response_succeeded(huge) is False


def test_mongodb_pop_returns_the_first_immutable_snapshot(mocker: Any) -> None:
    backend = _mongo_backend(mocker)
    queue = backend._queue_collection
    assert queue is not None
    source = bytearray(b"payload")
    queue.find_one_and_delete.return_value = {
        "queue_name": "jobs",
        "item": source,
        "priority": 0,
        "created_at": datetime.now(tz=UTC),
    }
    coerce = mongo_module._coerce_bytes_like

    def freeze_then_mutate(value: object) -> bytes | None:
        snapshot = coerce(value)
        source.clear()
        return snapshot

    freeze = mocker.patch.object(
        mongo_module, "_coerce_bytes_like", side_effect=freeze_then_mutate
    )
    payload = backend.pop("jobs")
    assert type(payload) is bytes
    assert payload == b"payload"
    freeze.assert_called_once()


def test_mongodb_pop_rejects_conversion_failure_after_valid_metadata(
    mocker: Any,
) -> None:
    backend = _mongo_backend(mocker)
    queue = backend._queue_collection
    assert queue is not None
    queue.find_one_and_delete.return_value = {
        "queue_name": "jobs",
        "item": b"payload",
        "priority": 0,
        "created_at": datetime.now(tz=UTC),
    }
    convert = mocker.patch.object(
        mongo_module, "_raw_bytes", side_effect=TypeError("private payload")
    )

    with pytest.raises(QueueError) as exc_info:
        backend.pop("jobs")

    convert.assert_called_once_with(b"payload")
    assert exc_info.value.__context__ is None
    assert str(exc_info.value) == mongo_module._MONGODB_QUEUE_POP_ERROR
    assert exc_info.value.operation == "pop"


def test_mongodb_remaining_storage_ttl_wraps_datetime_arithmetic_failure() -> None:
    class _ExplodingTz(tzinfo):
        def utcoffset(self, dt: datetime | None) -> timedelta | None:
            if dt is None:
                return None
            raise RuntimeError("tz explosion")

        def dst(self, dt: datetime | None) -> timedelta | None:
            del dt
            return None

    expire_at = datetime(2030, 1, 1, tzinfo=_ExplodingTz())
    with pytest.raises(StorageError) as exc_info:
        MongoDBBackend._remaining_storage_ttl(expire_at, "key", "retrieve")

    error = exc_info.value
    assert "Corrupt MongoDB storage expiry" in str(error)
    assert error.operation == "retrieve"
    assert error.key == "key"
    assert error.__cause__ is None


@pytest.mark.parametrize("operation", ["retrieve", "exists", "ttl"])
def test_mongodb_reap_uses_only_the_expiry_that_proved_absence(
    mocker: Any, operation: str
) -> None:
    backend = _mongo_backend(mocker)
    storage = backend._storage_collection
    expired = datetime(2000, 1, 1, tzinfo=UTC)
    document = {"expireAt": expired, "data": b"stale"}
    storage.find_one.return_value = document

    def get_then_refresh(value, key, *args):
        observed = _mapping_get(value, key, *args)
        if key == "expireAt":
            document["expireAt"] = datetime(9999, 1, 1, tzinfo=UTC)
        return observed

    mocker.patch.object(mongo_module, "_mapping_get", side_effect=get_then_refresh)
    assert getattr(backend, operation)("key") is (
        False if operation == "exists" else None
    )
    storage.delete_one.assert_called_once()
    assert storage.delete_one.call_args.args[0]["expireAt"]["$eq"] is expired


# ---------------------------------------------------------------------------
# DynamoDB helpers
# ---------------------------------------------------------------------------


def test_dynamodb_client_error_code_rejects_non_string_code() -> None:
    exc = SimpleNamespace(response={"Error": {"Code": 1}})
    assert dynamodb_module._client_error_code(exc) is None
    assert dynamodb_module._is_resource_not_found(exc) is False
