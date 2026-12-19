"""ElasticSearch backend implementation."""

from __future__ import annotations

import base64
import binascii
import contextlib
import hashlib
import logging
import math
import threading
import uuid
from collections.abc import Callable, Generator, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import urlsplit

from pydantic import ValidationError

from scrapy_extension.backends._optional import _is_missing_optional_dependency
from scrapy_extension.core.types import normalize_pop_timeout
from scrapy_extension.core.types import validate_key_name as _validate_key_name

try:
    from elasticsearch import (
        ApiError,
        ConflictError,
        Elasticsearch,
        NotFoundError,
        RequestError,
        TransportError,
    )
except ImportError as e:
    if not _is_missing_optional_dependency(e, "elasticsearch"):
        raise
    raise ImportError(
        "ElasticSearch backend requires 'elasticsearch'. Install with: pip install scrapy-extension[elasticsearch]"
    ) from e

from scrapy_extension.backends._json_codec import secret_value
from scrapy_extension.backends._redaction import _redact
from scrapy_extension.backends.base import (
    Backend,
    BackendType,
    QueueBackend,
    SetBackend,
    StorageBackend,
    _validate_ttl,
)
from scrapy_extension.exceptions import (
    BackendConnectionError,
    ConfigurationError,
    QueueError,
    QueueOutcomeIndeterminateError,
    SetOutcomeIndeterminateError,
    StorageError,
    StorageOutcomeIndeterminateError,
    backend_connection_error_boundary,
    configuration_error_boundary,
    queue_operation_error_boundary,
    set_operation_error_boundary,
    storage_operation_error_boundary,
)
from scrapy_extension.settings._transport_security import (
    is_loopback_host,
    require_remote_plaintext_opt_in,
    validate_allow_remote_plaintext,
)
from scrapy_extension.settings.elasticsearch import ElasticSearchMode

if TYPE_CHECKING:
    from scrapy_extension.settings.elasticsearch import ElasticSearchSettings

logger = logging.getLogger(__name__)

_ELASTICSEARCH_CONNECT_SETTING_NAMES: frozenset[str] = frozenset(
    {
        "api_key",
        "allow_remote_plaintext",
        "ca_certs",
        "cloud_id",
        "hosts",
        "max_retries",
        "mode",
        "password",
        "queue_index",
        "request_timeout",
        "retry_on_timeout",
        "set_index",
        "storage_index",
        "username",
        "verify_certs",
    }
)
_ELASTICSEARCH_OPERATION_SETTING_NAMES: frozenset[str] = frozenset({"operation"})
_ELASTICSEARCH_QUEUE_PUSH_ERROR = "ElasticSearch queue push failed."
_ELASTICSEARCH_QUEUE_POP_ERROR = "ElasticSearch queue pop failed."
_ELASTICSEARCH_QUEUE_LENGTH_ERROR = "ElasticSearch queue length read failed."
_ELASTICSEARCH_QUEUE_CLEAR_ERROR = "ElasticSearch queue clear failed."
_ELASTICSEARCH_SET_ADD_ERROR = "ElasticSearch set add failed."
_ELASTICSEARCH_SET_REMOVE_ERROR = "ElasticSearch set remove failed."
_ELASTICSEARCH_SET_CONTAINS_ERROR = "ElasticSearch set membership check failed."
_ELASTICSEARCH_SET_LENGTH_ERROR = "ElasticSearch set length read failed."
_ELASTICSEARCH_SET_CLEAR_ERROR = "ElasticSearch set clear failed."
_ELASTICSEARCH_SET_REQUEST_ERROR = "ElasticSearch set request was rejected."
_ELASTICSEARCH_STORAGE_STORE_ERROR = "ElasticSearch storage store failed."
_ELASTICSEARCH_STORAGE_RETRIEVE_ERROR = "ElasticSearch storage retrieve failed."
_ELASTICSEARCH_STORAGE_DELETE_ERROR = "ElasticSearch storage delete failed."
_ELASTICSEARCH_STORAGE_EXISTS_ERROR = "ElasticSearch storage existence check failed."
_ELASTICSEARCH_STORAGE_TTL_ERROR = "ElasticSearch storage TTL read failed."
_ELASTICSEARCH_STORAGE_CLEAR_ERROR = "ElasticSearch storage clear failed."
_ELASTICSEARCH_MUTATION_VIEW_ERROR = (
    "ElasticSearch mutation client does not share the root transport."
)
_ELASTICSEARCH_QUEUE_POP_MAX_ATTEMPTS = 3
_ELASTICSEARCH_QUEUE_POISON_QUARANTINE_LIMIT = 32
# Elasticsearch dynamically maps strings as ``text`` with a ``keyword``
# subfield whose default ``ignore_above`` is 256. Longer values are absent from
# the keyword index, so term/prefix queries on queue_name/set_name/key silently
# stop matching. Storage keys are also used directly as ``_id`` (512-byte
# limit), and set document IDs embed set_name plus a 64-character digest.
# Reject oversize logical names before I/O with a static diagnostic instead of
# accepting writes that later become invisible or unqueryable.
_ELASTICSEARCH_MAX_LOGICAL_NAME_BYTES = 256
_CLEANUP_ATTEMPTS = 3
_MISSING = object()
_MALFORMED = object()


def _safe_issubclass(
    value_type: type[object],
    expected: type[object] | tuple[type[object], ...],
) -> bool:
    """Dispatch ``issubclass`` on an actual type without instance hooks."""
    try:
        return issubclass(value_type, expected)
    except Exception:
        return False


def _is_mapping_like(value: object) -> bool:
    """Return whether ``value`` is a safe mapping without invoking hooks."""
    value_type = type(value)
    return value_type is dict or _safe_issubclass(value_type, dict)


def _mapping_get(value: object, key: str, default: object = _MALFORMED) -> Any:
    """Read one key from an untrusted mapping without protocol dispatch.

    Only exact dicts and dict subclasses are accepted.  Reading through the
    unbound ``dict.get`` descriptor bypasses subclass overrides and the generic
    ``Mapping`` protocol, so hostile SDK reply objects never run their own
    lookup hooks.
    """
    value_type = type(value)
    if value_type is dict or _safe_issubclass(value_type, dict):
        try:
            return dict.get(value, key, default)  # type: ignore[arg-type]
        except Exception:
            return _MALFORMED
    return _MALFORMED


def _coerce_health_bool(value: object) -> bool:
    """Interpret a health-probe reply as a boolean without hostile hooks.

    The SDK contract is a boolean.  Exact legacy numeric responses (``1``/``0``)
    remain accepted for compatibility; every other value fails closed so a
    malformed or hostile reply cannot be mistaken for proof of liveness.
    """
    value_type = type(value)
    if value_type is bool:
        return value is True
    if value_type is int:
        return cast(int, value) != 0
    if value_type is float:
        try:
            numeric = cast(float, value)
            return math.isfinite(numeric) and numeric != 0.0
        except Exception:
            return False
    return False


def _normalize_exists_response(response: object) -> bool:
    """Normalize an ``exists`` HEAD reply without invoking arbitrary hooks."""
    if type(response) is bool:
        return response
    try:
        meta = getattr(response, "meta", None)
        status = getattr(meta, "status", None)
    except Exception:
        meta = status = None
    if type(status) is int:
        return 200 <= status < 300
    try:
        body = getattr(response, "body", None)
    except Exception:
        body = None
    if type(body) is bool:
        return body
    raise BackendConnectionError(
        _ELASTICSEARCH_SET_CONTAINS_ERROR, backend_type="elasticsearch"
    )


def _run_bounded_cleanup(action: Callable[[], None]) -> BaseException | None:
    """Run one idempotent cleanup action, retrying bounded control interrupts."""
    pending: BaseException | None = None
    for _ in range(_CLEANUP_ATTEMPTS):
        try:
            action()
        except BaseException as error:
            if pending is None:
                pending = error
        else:
            return pending
    return pending


def _release_lease_token(
    condition: threading.Condition,
    tokens: set[object],
    token: object,
) -> None:
    """Discard one lease token idempotently and wake teardown waiters."""

    def release() -> None:
        with condition:
            tokens.discard(token)
            condition.notify_all()

    pending = _run_bounded_cleanup(release)
    if pending is not None:
        raise pending


def _logical_name_field_mapping() -> dict[str, Any]:
    """Return an explicit text+keyword mapping for a logical name field.

    Explicit mappings prevent dynamic field mapping from classifying a
    numeric-looking or date-looking logical name as a numeric/date field (which
    would not have the ``.keyword`` subfield every exact-match query targets).
    """
    return {
        "type": "text",
        "fields": {
            "keyword": {
                "type": "keyword",
                "ignore_above": _ELASTICSEARCH_MAX_LOGICAL_NAME_BYTES,
            }
        },
    }


_ELASTICSEARCH_QUEUE_INDEX_MAPPING: dict[str, Any] = {
    "properties": {
        "queue_name": _logical_name_field_mapping(),
        "priority": {"type": "double"},
        "created_at": {"type": "date"},
    }
}
_ELASTICSEARCH_SET_INDEX_MAPPING: dict[str, Any] = {
    "properties": {
        "set_name": _logical_name_field_mapping(),
        "created_at": {"type": "date"},
    }
}
_ELASTICSEARCH_STORAGE_INDEX_MAPPING: dict[str, Any] = {
    "properties": {
        "key": _logical_name_field_mapping(),
        "expireAt": {"type": "date"},
    }
}
_ELASTICSEARCH_LOGICAL_NAME_FIELDS: frozenset[str] = frozenset(
    {"queue_name", "set_name", "key"}
)
_ELASTICSEARCH_FLOATING_TYPES: frozenset[str] = frozenset(
    {"double", "float", "half_float", "scaled_float"}
)


def _mapping_drift_fields(
    properties: Mapping[str, Any], expected_properties: Mapping[str, Any]
) -> list[str]:
    """Return fields whose existing index mapping cannot serve exact queries.

    Explicit mappings only apply when an index is first created. An index
    created by an older release used dynamic mapping; a numeric-looking logical
    name can become a numeric field (no ``keyword`` subfield), and a short
    ``ignore_above`` can hide valid names from term/prefix queries. Report the
    incompatible fields without mutating the existing index.
    """
    drifted: list[str] = []
    for field, expected in expected_properties.items():
        actual = _mapping_get(properties, field, _MISSING)
        if actual is _MISSING or actual is _MALFORMED or actual is None:
            drifted.append(field)
            continue
        if not _is_mapping_like(actual):
            drifted.append(field)
            continue
        expected_type = _mapping_get(expected, "type", _MISSING)
        actual_type = _mapping_get(actual, "type", _MISSING)
        if expected_type == "double":
            if (
                type(actual_type) is not str
                or actual_type not in _ELASTICSEARCH_FLOATING_TYPES
            ):
                drifted.append(field)
            continue
        if expected_type == "date":
            if type(actual_type) is not str or actual_type not in (
                "date",
                "date_nanos",
            ):
                drifted.append(field)
            continue
        if type(actual_type) is not str or actual_type != expected_type:
            drifted.append(field)
            continue
        keyword = _mapping_get(actual, "fields", _MISSING)
        keyword_mapping = (
            _mapping_get(keyword, "keyword", _MISSING)
            if _is_mapping_like(keyword)
            else _MALFORMED
        )
        if not _is_mapping_like(keyword_mapping):
            drifted.append(field)
            continue
        keyword_type = _mapping_get(keyword_mapping, "type", _MISSING)
        if type(keyword_type) is not str or keyword_type != "keyword":
            drifted.append(field)
            continue
        ignore_above = _mapping_get(keyword_mapping, "ignore_above", _MISSING)
        if ignore_above is not _MISSING and ignore_above is not None:
            if (
                type(ignore_above) is bool
                or type(ignore_above) is not int
                or ignore_above < _ELASTICSEARCH_MAX_LOGICAL_NAME_BYTES
            ):
                drifted.append(field)
    return drifted


def _index_mapping_properties(
    response: object, index_name: str
) -> Mapping[str, Any] | None:
    """Extract ``properties`` from a get-mapping response, or None if unknown."""
    try:
        response_body = _response_mapping(response)
    except _ElasticSearchResponseError:
        return None
    entry = _mapping_get(response_body, index_name, _MISSING)
    if not _is_mapping_like(entry):
        if (
            _mapping_get(response_body, "properties", _MISSING) is not _MISSING
            or _mapping_get(response_body, "mappings", _MISSING) is not _MISSING
        ):
            entry = response_body
        else:
            return None
    mappings = _mapping_get(entry, "mappings", _MISSING)
    if mappings is _MISSING:
        mappings = entry
    if not _is_mapping_like(mappings):
        return None
    properties = _mapping_get(mappings, "properties", {})
    if not _is_mapping_like(properties):
        return None
    return cast("Mapping[str, Any]", properties)


class _ElasticSearchResponseError(Exception):
    """An Elasticsearch response could not prove the requested outcome."""


def _api_error_has_type(error: ApiError, expected_type: str) -> bool:
    """Match an Elasticsearch error by structured type fields only."""
    try:
        body = getattr(error, "body", None)
    except Exception:
        return False
    if not _is_mapping_like(body):
        return False
    detail = _mapping_get(body, "error", _MISSING)
    if not _is_mapping_like(detail):
        return False
    detail_type = _mapping_get(detail, "type", _MISSING)
    if type(detail_type) is str and detail_type == expected_type:
        return True
    root_cause = _mapping_get(detail, "root_cause", _MISSING)
    if type(root_cause) is not list:
        return False
    for cause in root_cause:
        if not _is_mapping_like(cause):
            continue
        cause_type = _mapping_get(cause, "type", _MISSING)
        if type(cause_type) is str and cause_type == expected_type:
            return True
    return False


def _response_mapping(response: object) -> Mapping[str, Any]:
    """Unwrap elastic-transport API responses to a response mapping."""
    if _is_mapping_like(response):
        return cast("Mapping[str, Any]", response)
    try:
        body = getattr(response, "body", None)
    except Exception:
        raise _ElasticSearchResponseError from None
    if _is_mapping_like(body):
        return cast("Mapping[str, Any]", body)
    raise _ElasticSearchResponseError


def _exact_nonnegative_int(value: object) -> int:
    """Return an exact nonnegative integer or reject the response."""
    if type(value) is not int or value < 0:
        raise _ElasticSearchResponseError
    return value


def _validate_shards(response: object, *, require_success: bool) -> None:
    """Validate the shard accounting for one Elasticsearch response.

    Elasticsearch reports the configured shard copies in ``total``.  On a
    single-node yellow cluster that includes an unassigned replica, so a normal
    primary write/refresh can legitimately be ``total=2, successful=1,
    failed=0``.  Mutation and refresh responses therefore require a successful
    primary and no failures, but do not require every configured replica to be
    acknowledged.  Reads retain exact accounting: accepting a partial search or
    count would make an incomplete result look authoritative.
    """
    response_body = _response_mapping(response)
    shards = _mapping_get(response_body, "_shards", _MISSING)
    if not _is_mapping_like(shards):
        raise _ElasticSearchResponseError
    total = _exact_nonnegative_int(_mapping_get(shards, "total"))
    successful = _exact_nonnegative_int(_mapping_get(shards, "successful"))
    failed = _exact_nonnegative_int(_mapping_get(shards, "failed"))
    skipped = _exact_nonnegative_int(_mapping_get(shards, "skipped", 0))

    if total == 0:
        raise _ElasticSearchResponseError
    # These checks apply to every operation.  In particular, a response cannot
    # claim more successful or failed shards than were targeted, and a failure
    # detail is never an acceptable proof of a mutation outcome.
    if failed != 0 or successful + failed > total or skipped > successful:
        raise _ElasticSearchResponseError
    failures = _mapping_get(shards, "failures", [])
    if type(failures) is not list or failures:
        raise _ElasticSearchResponseError

    if require_success:
        # Primary acknowledgement is sufficient for writes and refreshes.  This
        # is the real single-node yellow response (2 configured copies, 1 active
        # primary), not a malformed partial response.
        if successful == 0:
            raise _ElasticSearchResponseError
    elif successful + failed != total:
        # Search/count/pop must prove that every targeted shard was accounted for.
        raise _ElasticSearchResponseError


def _validate_refresh_response(response: object) -> None:
    """Require refresh to acknowledge a successful primary without failures."""
    _validate_shards(response, require_success=True)


def _validate_index_create_response(response: object, *, expected_index: str) -> None:
    """Require the SDK's index-create acknowledgement to prove readiness.

    ``acknowledged=False`` or ``shards_acknowledged=False`` means the create
    request timed out before Elasticsearch proved the cluster-state/shard
    transition.  The index may eventually exist, but connection startup must not
    claim it is ready.  The returned index name is checked as an additional guard
    against a response for a different request or a malformed test/SDK payload.
    """
    response_body = _response_mapping(response)
    acknowledged = _mapping_get(response_body, "acknowledged", _MISSING)
    shards_acknowledged = _mapping_get(response_body, "shards_acknowledged", _MISSING)
    response_index = _mapping_get(response_body, "index", _MISSING)
    if (
        acknowledged is not True
        or shards_acknowledged is not True
        or type(response_index) is not str
        or response_index != expected_index
    ):
        raise _ElasticSearchResponseError


def _validate_mutation_identity(
    response_body: Mapping[str, Any], *, expected_index: str, expected_id: str
) -> None:
    """Require an acknowledgement for the exact requested document."""
    actual_index = _mapping_get(response_body, "_index", _MISSING)
    actual_id = _mapping_get(response_body, "_id", _MISSING)
    if (
        type(actual_index) is not str
        or actual_index != expected_index
        or type(actual_id) is not str
        or actual_id != expected_id
    ):
        raise _ElasticSearchResponseError


def _validate_index_response(
    response: object,
    allowed_results: frozenset[str],
    *,
    expected_index: str,
    expected_id: str,
) -> None:
    """Require a successful acknowledgement for the exact expected write."""
    _validate_shards(response, require_success=True)
    response_body = _response_mapping(response)
    _validate_mutation_identity(
        response_body, expected_index=expected_index, expected_id=expected_id
    )
    result = _mapping_get(response_body, "result", _MISSING)
    if type(result) is not str or result not in allowed_results:
        raise _ElasticSearchResponseError


def _validate_delete_response(
    response: object, *, expected_index: str, expected_id: str
) -> bool:
    """Return a confirmed delete result for the exact requested document."""
    _validate_shards(response, require_success=True)
    response_body = _response_mapping(response)
    _validate_mutation_identity(
        response_body, expected_index=expected_index, expected_id=expected_id
    )
    result = _mapping_get(response_body, "result", _MISSING)
    if type(result) is str and result == "deleted":
        return True
    if type(result) is str and result == "not_found":
        return False
    raise _ElasticSearchResponseError


def _validate_search_response(response: object) -> list[object]:
    """Return validated exact search hits with no timeout or shard failure."""
    response_body = _response_mapping(response)
    if _mapping_get(response_body, "timed_out", _MISSING) is not False:
        raise _ElasticSearchResponseError
    _validate_shards(response_body, require_success=False)
    hits_block = _mapping_get(response_body, "hits", _MISSING)
    if not _is_mapping_like(hits_block):
        raise _ElasticSearchResponseError
    total = _mapping_get(hits_block, "total", _MISSING)
    if not _is_mapping_like(total):
        raise _ElasticSearchResponseError
    relation = _mapping_get(total, "relation", _MISSING)
    if type(relation) is not str or relation != "eq":
        raise _ElasticSearchResponseError
    total_value = _exact_nonnegative_int(_mapping_get(total, "value"))
    hits = _mapping_get(hits_block, "hits", _MISSING)
    if type(hits) is not list or len(hits) > 1:
        raise _ElasticSearchResponseError
    if (total_value == 0) != (len(hits) == 0):
        raise _ElasticSearchResponseError
    return cast("list[object]", hits)


def _validate_count_response(response: object) -> int:
    """Return an exact nonnegative count from a complete shard response."""
    _validate_shards(response, require_success=False)
    response_body = _response_mapping(response)
    return _exact_nonnegative_int(_mapping_get(response_body, "count"))


def _validate_delete_by_query_response(response: object) -> None:
    """Require a complete, failure-free documented delete-by-query response.

    Unlike search, count, and single-document writes, Elasticsearch's
    delete-by-query response has no top-level ``_shards`` acknowledgement.
    Its completion counters and failure list are therefore the proof of a
    successful synchronous outcome.
    """
    response_body = _response_mapping(response)
    if _mapping_get(response_body, "timed_out", _MISSING) is not False:
        raise _ElasticSearchResponseError
    failures = _mapping_get(response_body, "failures", _MISSING)
    if type(failures) is not list or failures:
        raise _ElasticSearchResponseError
    total = _exact_nonnegative_int(_mapping_get(response_body, "total"))
    deleted = _exact_nonnegative_int(_mapping_get(response_body, "deleted"))
    conflicts = _exact_nonnegative_int(_mapping_get(response_body, "version_conflicts"))
    if deleted != total or conflicts != 0:
        raise _ElasticSearchResponseError

    for field in (
        "took",
        "updated",
        "batches",
        "noops",
        "throttled_millis",
        "throttled_until_millis",
        "slice_id",
    ):
        value = _mapping_get(response_body, field, _MISSING)
        if value is not _MISSING:
            _exact_nonnegative_int(value)

    retries = _mapping_get(response_body, "retries", _MISSING)
    if retries is not _MISSING:
        if not _is_mapping_like(retries):
            raise _ElasticSearchResponseError
        _exact_nonnegative_int(_mapping_get(retries, "bulk"))
        _exact_nonnegative_int(_mapping_get(retries, "search"))

    rate = _mapping_get(response_body, "requests_per_second", _MISSING)
    if rate is not _MISSING:
        if (
            type(rate) is bool
            or type(rate) not in (int, float)
            or not math.isfinite(rate)
            or (rate != -1 and rate <= 0)
        ):
            raise _ElasticSearchResponseError

    task = _mapping_get(response_body, "task", _MISSING)
    if task is not _MISSING:
        if type(task) is not str or not task:
            raise _ElasticSearchResponseError


def _validate_elasticsearch_name(name: str, field_name: str) -> None:
    """Validate one logical ElasticSearch name against grammar and byte limit."""
    _validate_key_name(name, field_name)
    if len(name.encode("utf-8")) > _ELASTICSEARCH_MAX_LOGICAL_NAME_BYTES:
        raise ValueError(
            f"Invalid {field_name}: ElasticSearch logical names must be at most "
            f"{_ELASTICSEARCH_MAX_LOGICAL_NAME_BYTES} UTF-8 bytes."
        )


def _validate_queue_name_argument(
    _backend: object,
    queue_name: str,
    *_args: Any,
    **_kwargs: Any,
) -> None:
    """Validate a direct ElasticSearch queue name before terminal handling."""
    _validate_elasticsearch_name(queue_name, "queue_name")


def _validate_queue_push_arguments(
    _backend: object,
    queue_name: str,
    item: bytes,
    priority: float = 0.0,
) -> None:
    """Validate queue push inputs before the queue error boundary and I/O."""
    _validate_elasticsearch_name(queue_name, "queue_name")
    del item
    valid_priority = False
    if type(priority) in (int, float):
        try:
            valid_priority = math.isfinite(float(priority))
        except (OverflowError, ValueError):
            valid_priority = False
    if not valid_priority:
        raise ValueError("priority must be a finite non-boolean number")


def _validate_pop_arguments(
    _backend: object,
    queue_name: str,
    timeout: float = 0.0,
    *_args: Any,
    **_kwargs: Any,
) -> None:
    """Reject a malformed timeout even though ElasticSearch does not block on it."""
    _validate_elasticsearch_name(queue_name, "queue_name")
    normalize_pop_timeout(timeout)


def _validate_set_name_argument(
    _backend: object,
    set_name: str,
    *_args: Any,
    **_kwargs: Any,
) -> None:
    """Validate a direct ElasticSearch set name before terminal handling."""
    _validate_elasticsearch_name(set_name, "set_name")


def _validate_storage_key_argument(
    _backend: object,
    key: str,
    *_args: Any,
    **_kwargs: Any,
) -> None:
    """Validate a direct ElasticSearch storage key before terminal handling."""
    _validate_elasticsearch_name(key, "key")


def _validate_store_arguments(
    _backend: object,
    key: str,
    data: bytes,
    ttl: int | None = None,
) -> None:
    """Validate storage write arguments before implementation frames exist."""
    del data
    _validate_elasticsearch_name(key, "key")
    _validate_ttl(ttl)


def _validate_storage_prefix_argument(
    _backend: object,
    prefix: str | None = None,
) -> None:
    """Validate an optional ElasticSearch storage prefix outside the boundary."""
    if prefix is not None:
        _validate_elasticsearch_name(prefix, "prefix")


@dataclass(frozen=True, slots=True)
class _ElasticSearchConnectionSnapshot:
    """Validated operational values fixed for one Elasticsearch client."""

    mode: ElasticSearchMode
    hosts: tuple[str, ...]
    cloud_id: str | None
    api_key: str | None
    username: str | None
    password: str | None
    verify_certs: bool
    ca_certs: str | None
    request_timeout: float
    max_retries: int
    retry_on_timeout: bool
    queue_index: str
    set_index: str
    storage_index: str


@dataclass(frozen=True, slots=True, eq=False)
class _ElasticSearchGeneration:
    """One root client, its no-replay mutation view, and immutable snapshot."""

    client: Elasticsearch
    mutation_client: Elasticsearch
    snapshot: _ElasticSearchConnectionSnapshot


def _b64encode(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def _b64decode(data: str) -> bytes:
    return base64.b64decode(data.encode("ascii"), validate=True)


def _decode_queue_hit(
    hit: object, *, expected_queue_name: str | None = None
) -> tuple[str, int, int, bytes | None]:
    """Validate one queue hit without exposing corrupt fields.

    A malformed hit identity or response shape raises :class:`QueueError`
    because no exact document version is identified for a safe conditional
    delete.  A structurally identified hit whose payload cannot be decoded
    returns ``None`` for the payload instead, allowing :meth:`pop` to
    quarantine that exact document version and continue to the next record.
    """
    if not _is_mapping_like(hit):
        raise QueueError(_ELASTICSEARCH_QUEUE_POP_ERROR, operation="pop")

    document_id = _mapping_get(hit, "_id", _MISSING)
    sequence_number = _mapping_get(hit, "_seq_no", _MISSING)
    primary_term = _mapping_get(hit, "_primary_term", _MISSING)
    if (
        type(document_id) is not str
        or not document_id
        or type(sequence_number) is not int
        or sequence_number < 0
        or type(primary_term) is not int
        or primary_term < 0
    ):
        raise QueueError(_ELASTICSEARCH_QUEUE_POP_ERROR, operation="pop")

    source = _mapping_get(hit, "_source", _MISSING)
    if not _is_mapping_like(source):
        return document_id, sequence_number, primary_term, None
    if expected_queue_name is not None:
        source_queue_name = _mapping_get(source, "queue_name", _MISSING)
        if source_queue_name is not _MISSING:
            if (
                type(source_queue_name) is not str
                or source_queue_name != expected_queue_name
            ):
                raise QueueError(_ELASTICSEARCH_QUEUE_POP_ERROR, operation="pop")
    item = _mapping_get(source, "item", _MISSING)
    if type(item) is not str:
        return document_id, sequence_number, primary_term, None
    try:
        decoded_item = _b64decode(item)
    except (UnicodeEncodeError, binascii.Error, ValueError):
        return document_id, sequence_number, primary_term, None
    return document_id, sequence_number, primary_term, decoded_item


class ElasticSearchBackend(Backend, QueueBackend, SetBackend, StorageBackend):
    """ElasticSearch backend: Queue (sorted docs), Set (unique _id), Storage (key-value with TTL)."""

    _push_is_durable = True
    requires_ack = False
    supports_concurrent_ack = True

    def __init__(self, config: ElasticSearchSettings) -> None:
        """Initialize ElasticSearch backend.

        Args:
            config: Configuration for ElasticSearch connection.
        """
        self.config = config
        self._lifecycle_lock = threading.RLock()
        self._generation_condition = threading.Condition()
        self._lease_local = threading.local()
        self._lifecycle_epoch = 0
        self._connecting = False
        self._connect_owner: int | None = None
        self._disconnecting = False
        self._disconnect_owner: int | None = None
        self._generation: _ElasticSearchGeneration | None = None
        self._lease_tokens: set[object] = set()
        # Compatibility mirrors for diagnostics and older private test injection.
        # Internal operations use only the authoritative leased generation.
        self._client: Elasticsearch | None = None
        self._connection_snapshot: _ElasticSearchConnectionSnapshot | None = None

    @property
    def _active_leases(self) -> int:
        """Return the number of operations currently holding a generation lease."""
        return len(self._lease_tokens)

    @staticmethod
    def _build_generation(
        client: Elasticsearch, snapshot: _ElasticSearchConnectionSnapshot
    ) -> _ElasticSearchGeneration:
        """Bind a no-replay mutation view to the root client's transport."""
        mutation_client = client.options(
            max_retries=0,
            retry_on_timeout=False,
            retry_on_status=(),
        )
        # A mutation view backed by another transport cannot prove that the
        # no-replay options govern the transport which will perform the request.
        # Fail closed instead of silently using the replay-capable root client.
        if getattr(mutation_client, "transport", None) is not getattr(
            client, "transport", None
        ):
            raise BackendConnectionError(
                _ELASTICSEARCH_MUTATION_VIEW_ERROR,
                backend_type="elasticsearch",
            )
        return _ElasticSearchGeneration(client, mutation_client, snapshot)

    @configuration_error_boundary(
        "Elasticsearch configuration is invalid.",
        _ELASTICSEARCH_CONNECT_SETTING_NAMES,
    )
    def _capture_connection_snapshot(self) -> _ElasticSearchConnectionSnapshot:
        """Copy and revalidate every value used by one client generation.

        Pydantic settings are mutable after construction.  Revalidating a copied
        field map preserves the settings model's transport/auth/index invariants
        before an SDK call, while the frozen result prevents later mutation from
        retargeting a live client's capability operations.
        """
        raw_values = self.config.__dict__.copy()
        validate_allow_remote_plaintext(raw_values.get("allow_remote_plaintext"))
        validated: ElasticSearchSettings | None = None
        settings_error: ConfigurationError | None = None
        policy_error: ConfigurationError | None = None
        try:
            validated = type(self.config).model_validate(raw_values)
        except ConfigurationError as exc:
            if exc.setting_name == "hosts":
                policy_error = self._mutated_host_policy_error(raw_values)
            if policy_error is None:
                raise
        except ValidationError as exc:
            errors = exc.errors()
            location = errors[0].get("loc", ()) if errors else ()
            setting_name = str(location[0]) if location else "elasticsearch"
            settings_error = ConfigurationError(
                f"Invalid Elasticsearch setting '{setting_name}'.",
                setting_name=setting_name,
            )

        if policy_error is not None:
            raise policy_error
        if settings_error is not None:
            # Raise outside the Pydantic handler so mutable input cannot survive in
            # the public error's cause or context graph.
            raise settings_error
        assert validated is not None

        return _ElasticSearchConnectionSnapshot(
            mode=validated.mode,
            hosts=tuple(validated.hosts),
            cloud_id=validated.cloud_id,
            api_key=(
                cast(str, _redact(secret_value(validated.api_key)))
                if validated.api_key is not None
                else None
            ),
            username=validated.username,
            password=(
                cast(str, _redact(secret_value(validated.password)))
                if validated.password is not None
                else None
            ),
            verify_certs=validated.verify_certs,
            ca_certs=validated.ca_certs,
            request_timeout=validated.request_timeout,
            max_retries=validated.max_retries,
            retry_on_timeout=validated.retry_on_timeout,
            queue_index=validated.queue_index,
            set_index=validated.set_index,
            storage_index=validated.storage_index,
        )

    def _mutated_host_policy_error(
        self, raw_values: dict[str, Any]
    ) -> ConfigurationError | None:
        """Preserve TLS/plaintext policy attribution for mutated ambiguous hosts."""
        raw_hosts = raw_values.get("hosts")
        if type(raw_hosts) is not list or any(
            type(host) is not str for host in raw_hosts
        ):
            return None
        remote_tls = False
        remote_plaintext = False
        for host in raw_hosts:
            try:
                parsed = urlsplit(host)
            except ValueError:
                continue
            scheme = parsed.scheme.lower()
            hostname = parsed.hostname
            if scheme == "https" and not is_loopback_host(hostname):
                remote_tls = True
            elif scheme == "http" and not is_loopback_host(hostname):
                remote_plaintext = True
        verify_certs = raw_values.get("verify_certs")
        if (
            type(verify_certs) is bool
            and not verify_certs
            and (
                remote_tls
                or raw_values.get("api_key") is not None
                or raw_values.get("username") is not None
            )
        ):
            return ConfigurationError(
                "Remote or authenticated Elasticsearch TLS requires verify_certs=True.",
                setting_name="verify_certs",
            )
        has_credential = any(
            raw_values.get(name) is not None
            for name in ("api_key", "username", "password")
        )
        if remote_plaintext and not has_credential:
            try:
                require_remote_plaintext_opt_in(
                    "Elasticsearch", raw_values.get("allow_remote_plaintext")
                )
            except ConfigurationError as error:
                return error
        return None

    def _active_snapshot(self) -> _ElasticSearchConnectionSnapshot:
        """Return the current snapshot for compatibility diagnostics only."""
        with self._generation_condition:
            if self._generation is not None:
                return self._generation.snapshot
            snapshot = self._connection_snapshot
        if snapshot is None:
            snapshot = self._capture_connection_snapshot()
            with self._generation_condition:
                if self._connection_snapshot is None:
                    self._connection_snapshot = snapshot
                else:
                    snapshot = self._connection_snapshot
        return snapshot

    def _build_kwargs(
        self, snapshot: _ElasticSearchConnectionSnapshot | None = None
    ) -> dict[str, Any]:
        """Build common ElasticSearch client kwargs.

        Returns:
            Dictionary of client configuration options.
        """
        snapshot = (
            snapshot or self._connection_snapshot or self._capture_connection_snapshot()
        )
        kwargs: dict[str, Any] = {
            "request_timeout": snapshot.request_timeout,
            "max_retries": snapshot.max_retries,
            "retry_on_timeout": snapshot.retry_on_timeout,
        }
        if snapshot.api_key is not None:
            kwargs["api_key"] = snapshot.api_key
        elif snapshot.username is not None and snapshot.password is not None:
            kwargs["basic_auth"] = (
                snapshot.username,
                snapshot.password,
            )
        return kwargs

    @backend_connection_error_boundary(
        "Failed to connect to Elasticsearch.",
        "elasticsearch",
    )
    @configuration_error_boundary(
        "Elasticsearch configuration is invalid.",
        _ELASTICSEARCH_CONNECT_SETTING_NAMES,
        catch_unexpected=False,
    )
    def connect(self) -> None:
        """Privately build and atomically publish one client generation."""
        current_thread = threading.get_ident()
        with self._generation_condition:
            while True:
                if self._connect_owner == current_thread:
                    raise BackendConnectionError(
                        "Cannot connect to Elasticsearch re-entrantly during connect.",
                        backend_type="elasticsearch",
                    )
                if self._disconnect_owner == current_thread:
                    raise BackendConnectionError(
                        "Cannot connect to Elasticsearch re-entrantly during disconnect.",
                        backend_type="elasticsearch",
                    )
                # A generation remains published while disconnect drains its
                # leases, but it is already retiring and must not satisfy a new
                # connect. Peers wait for teardown and may publish a replacement;
                # a current lease owner cannot wait on its own lease to drain.
                if self._disconnecting:
                    if int(getattr(self._lease_local, "depth", 0)):
                        raise BackendConnectionError(
                            "Cannot connect to Elasticsearch during an active operation.",
                            backend_type="elasticsearch",
                        )
                    self._generation_condition.wait()
                    continue
                if self._generation is not None:
                    return
                if self._connecting:
                    self._generation_condition.wait()
                    continue
                break

        with self._lifecycle_lock:
            owns_startup = False
            primary_error: BaseException | None = None
            try:
                with self._generation_condition:
                    if self._connect_owner == current_thread:
                        raise BackendConnectionError(
                            "Cannot connect to Elasticsearch re-entrantly during connect.",
                            backend_type="elasticsearch",
                        )
                    if self._generation is not None:
                        return
                    if self._disconnecting:
                        raise BackendConnectionError(
                            "Cannot connect while Elasticsearch is disconnecting.",
                            backend_type="elasticsearch",
                        )
                    if self._connecting:
                        raise BackendConnectionError(
                            "Another Elasticsearch connection startup is in progress.",
                            backend_type="elasticsearch",
                        )
                    # Arm cleanup before touching either fence field so a control
                    # exception between the assignments cannot strand startup.
                    owns_startup = True
                    self._connecting = True
                    self._connect_owner = current_thread
                    injected_client = self._client
                    injected_snapshot = self._connection_snapshot

                # Preserve narrowly scoped compatibility for code that populated the
                # historical private mirrors. Adopt both into one atomic generation.
                if injected_client is not None:
                    try:
                        snapshot = (
                            injected_snapshot or self._capture_connection_snapshot()
                        )
                        injected_generation = self._build_generation(
                            injected_client, snapshot
                        )
                    except BackendConnectionError:
                        self._abort_failed_connect(injected_client)
                        raise
                    except ConfigurationError:
                        self._abort_failed_connect(injected_client)
                        raise
                    except Exception:
                        # Keep compatibility injection under the same static
                        # startup contract as a freshly constructed client; an
                        # SDK/plugin exception must not escape with its endpoint,
                        # credentials, or traceback graph.
                        self._abort_failed_connect(injected_client)
                        raise BackendConnectionError(
                            "Failed to connect to Elasticsearch.",
                            backend_type="elasticsearch",
                        ) from None
                    except BaseException:
                        # A compatibility-injected client is still an owned
                        # generation candidate.  If options() fails before the
                        # generation is published, leave no half-connected mirror
                        # behind and close it exactly once; preserve the original
                        # control-flow error if cleanup also fails.
                        self._abort_failed_connect(injected_client)
                        raise
                    try:
                        with self._generation_condition:
                            self._generation = injected_generation
                            self._client = injected_generation.client
                            self._connection_snapshot = injected_generation.snapshot
                            self._generation_condition.notify_all()
                    except BaseException:
                        # Identity publication transfers ownership to the backend.
                        # Repair compatibility mirrors and wake waiters, but never
                        # roll back or close the now-leasable generation.
                        self._preserve_published_generation(injected_generation)
                        raise
                    return

                snapshot = self._capture_connection_snapshot()
                candidate: Elasticsearch | None = None
                generation: _ElasticSearchGeneration | None = None
                startup_error: BackendConnectionError | None = None
                cleanup_diagnostic_pending = False
                try:
                    kwargs = self._build_kwargs(snapshot)
                    if snapshot.mode == ElasticSearchMode.CLOUD:
                        if not snapshot.cloud_id:
                            msg = "Cloud mode requires 'cloud_id'"
                            raise BackendConnectionError(
                                msg, backend_type="elasticsearch"
                            )
                        kwargs["cloud_id"] = snapshot.cloud_id
                    else:
                        kwargs["hosts"] = snapshot.hosts
                        kwargs["verify_certs"] = snapshot.verify_certs
                        if snapshot.ca_certs:
                            kwargs["ca_certs"] = snapshot.ca_certs
                    candidate = Elasticsearch(**kwargs)
                    if not _coerce_health_bool(candidate.ping()):
                        raise BackendConnectionError(
                            "ElasticSearch health check returned false during connect",
                            backend_type="elasticsearch",
                        )
                    self._ensure_indices(snapshot, client=candidate)
                    generation = self._build_generation(candidate, snapshot)
                    with self._generation_condition:
                        if (
                            self._connect_owner != current_thread
                            or not self._connecting
                            or self._disconnecting
                            or self._generation is not None
                        ):
                            raise BackendConnectionError(
                                "Elasticsearch connection changed during startup.",
                                backend_type="elasticsearch",
                            )
                        self._generation = generation
                        self._client = generation.client
                        self._connection_snapshot = generation.snapshot
                        self._generation_condition.notify_all()
                    try:
                        logger.debug(
                            "Connected to ElasticSearch in %s mode", snapshot.mode.value
                        )
                    except BaseException:
                        pass
                except (BackendConnectionError, ApiError, TransportError):
                    if self._preserve_published_generation(generation):
                        raise
                    cleanup_diagnostic_pending = self._abort_failed_connect(candidate)
                    startup_error = BackendConnectionError(
                        f"Connection failed to ElasticSearch ({snapshot.mode.value}).",
                        backend_type="elasticsearch",
                    )
                except Exception:
                    if self._preserve_published_generation(generation):
                        raise
                    cleanup_diagnostic_pending = self._abort_failed_connect(candidate)
                    startup_error = BackendConnectionError(
                        f"Connection failed to ElasticSearch ({snapshot.mode.value}).",
                        backend_type="elasticsearch",
                    )
                except BaseException:
                    if not self._preserve_published_generation(generation):
                        self._abort_failed_connect(candidate)
                    raise

                if cleanup_diagnostic_pending:
                    self._log_failed_connect_cleanup_diagnostic()
                if startup_error is not None:
                    raise startup_error
            except BaseException as error:
                primary_error = error
                raise
            finally:
                if owns_startup:
                    cleanup_error = _run_bounded_cleanup(
                        lambda: self._clear_startup_fence(current_thread)
                    )
                    if cleanup_error is not None and primary_error is None:
                        raise cleanup_error

    def _clear_startup_fence(self, owner: int) -> None:
        """Release this thread's connect startup fence and wake waiters."""
        with self._generation_condition:
            if self._connect_owner not in (None, owner):
                return
            self._connect_owner = None
            self._connecting = False
            self._generation_condition.notify_all()

    def _preserve_published_generation(
        self, generation: _ElasticSearchGeneration | None
    ) -> bool:
        """Repair mirrors for an identity-published generation.

        Publishing ``_generation`` is the ownership commit point. Once another
        caller can lease that identity, later interruption may propagate but must
        not detach or close its client.
        """
        if generation is None:
            return False
        with self._generation_condition:
            if self._generation is not generation:
                return False
            self._client = generation.client
            self._connection_snapshot = generation.snapshot
            try:
                self._generation_condition.notify_all()
            except BaseException:
                # Best effort only: preserve the primary interruption. The connect
                # finalizer also retries after clearing the startup fence.
                pass
            return True

    @staticmethod
    def _log_failed_connect_cleanup_diagnostic() -> None:
        """Report a completed failed-connect cleanup without its error object."""
        try:
            logger.debug("Failed to close ElasticSearch connect candidate")
        except BaseException:
            pass

    def _abort_failed_connect(self, candidate: Elasticsearch | None) -> bool:
        """Detach and close only this failed connect candidate.

        Roll back only if the currently published generation is this exact
        candidate; a future generation must never be cleared by stale failure
        cleanup.  This helper is deliberately separate from normal ``disconnect``
        cleanup: a cleanup ``BaseException`` must not mask the original connection
        failure.
        """
        if candidate is None:
            return False

        with self._generation_condition:
            if self._generation is not None and self._generation.client is candidate:
                self._generation = None
                self._client = None
                self._connection_snapshot = None
            elif self._client is candidate:
                self._client = None
                self._connection_snapshot = None

        try:
            candidate.close()
        except BaseException:
            # Preserve the primary error from connect, including KeyboardInterrupt
            # and SystemExit. The caller emits a fixed diagnostic after the startup
            # handler has finished, when it is safe to invoke application logging.
            return True
        return False

    def _discard_candidate(self, candidate: Elasticsearch | None) -> None:
        """Best-effort close for a client generation that was never published."""
        if candidate is not None:
            close_failed = False
            try:
                candidate.close()
            except Exception:
                close_failed = True
            if close_failed:
                # A logging handler is extension code and may itself raise a control
                # exception. Normal disconnect is best-effort for ordinary close
                # failures, so diagnostics must not turn that path into a failure or
                # observe the raw driver exception through ``sys.exc_info()``.
                # Deliberately do not catch BaseException from ``close``: once the
                # generation has been detached, direct control-flow interruption
                # remains observable to the caller.
                try:
                    logger.debug("Failed to close ElasticSearch client")
                except BaseException:
                    pass

    def _ensure_indices(
        self,
        snapshot: _ElasticSearchConnectionSnapshot | None = None,
        *,
        client: Elasticsearch | None = None,
    ) -> None:
        """Create the queue/set/storage indices if absent.

        Uses try-create-and-ignore-``resource_already_exists`` rather than the
        prior ``if not indices.exists()`` guard. The guard's HEAD request
        (``indices.exists``) returns HTTP 400 under elasticsearch-py 9.x against
        an ES 8.x server — client/server API drift on the index-exists endpoint —
        so the existence-check path raised ``BadRequestError`` on every connect.
        Try-create is version-robust: ES replies ``resource_already_exists_exception``
        (HTTP 400) when the index is already there, which is the idempotent
        success path.  For a newly created index, the SDK response must confirm
        ``acknowledged``, ``shards_acknowledged``, and the expected index name;
        any other 400 (invalid name, mapping error) is re-raised.
        """
        active_client = client if client is not None else self._client
        if active_client is None:
            msg = "ElasticSearchBackend not connected: client is None"
            raise BackendConnectionError(msg, backend_type="elasticsearch")
        snapshot = (
            snapshot or self._connection_snapshot or self._capture_connection_snapshot()
        )
        indices = (
            (snapshot.queue_index, _ELASTICSEARCH_QUEUE_INDEX_MAPPING),
            (snapshot.set_index, _ELASTICSEARCH_SET_INDEX_MAPPING),
            (snapshot.storage_index, _ELASTICSEARCH_STORAGE_INDEX_MAPPING),
        )
        for name, mappings in indices:
            try:
                response = active_client.indices.create(index=name, mappings=mappings)
                _validate_index_create_response(response, expected_index=name)
            except RequestError as e:
                # HTTP 400 resource_already_exists_exception = idempotent success
                # (index created by a prior connect or a peer worker). Anything else
                # is a real config error — re-raise so it surfaces. Never inspect
                # diagnostic text: only the structured server error type is trusted.
                if not _api_error_has_type(e, "resource_already_exists_exception"):
                    raise
                self._warn_existing_index_mapping_drift(active_client, name, mappings)

    @staticmethod
    def _warn_existing_index_mapping_drift(
        active_client: Elasticsearch,
        index_name: str,
        expected_mappings: Mapping[str, Any],
    ) -> None:
        """Emit one best-effort warning when an existing index mapping drifted."""
        try:
            get_mapping = getattr(
                getattr(active_client, "indices", None), "get_mapping", None
            )
        except Exception:
            return
        if not callable(get_mapping):
            return
        try:
            response = get_mapping(index=index_name)
        except Exception:
            # Mapping inspection is diagnostic only; a cluster that cannot
            # answer it must not turn an idempotent index setup into a failure.
            return
        try:
            properties = _index_mapping_properties(response, index_name)
            if properties is None:
                return
            expected = _mapping_get(expected_mappings, "properties", _MISSING)
            if not _is_mapping_like(expected):
                return
            drifted = _mapping_drift_fields(properties, expected)
        except Exception:
            # A hostile or malformed diagnostic response cannot fail startup.
            return
        if not drifted:
            return
        try:
            logger.warning(
                "ElasticSearch index %s has a legacy mapping that lacks the "
                "explicit logical-name fields for exact-match queries "
                "(fields: %s); recreate or reindex the index to adopt the "
                "current mapping.",
                index_name,
                ", ".join(drifted),
            )
        except BaseException:
            # Diagnostics are callbacks too; they must not fail startup.
            pass

    @contextlib.contextmanager
    def _lease_generation(
        self, operation: str
    ) -> Generator[_ElasticSearchGeneration, None, None]:
        """Lease one complete generation, lazily connecting in the same epoch."""
        current_thread = threading.get_ident()
        token = object()
        previous_depth = int(getattr(self._lease_local, "depth", 0))
        generation: _ElasticSearchGeneration | None = None
        try:
            with self._generation_condition:
                if self._connect_owner == current_thread and self._generation is None:
                    raise BackendConnectionError(
                        f"Cannot {operation} while Elasticsearch connect is in progress.",
                        backend_type="elasticsearch",
                    )
                if self._disconnecting:
                    raise BackendConnectionError(
                        f"Cannot {operation} while Elasticsearch is disconnecting.",
                        backend_type="elasticsearch",
                    )
                candidate = self._generation
                request_epoch = self._lifecycle_epoch
                if candidate is not None:
                    generation = candidate
                    self._lease_tokens.add(token)
                    leased = True
                else:
                    leased = False

            if not leased:
                # Serialize the epoch check with lifecycle changes. Without this guard,
                # a pre-disconnect operation could wait behind disconnect, reconnect a
                # replacement generation after teardown, and then fail its stale check.
                with self._lifecycle_lock:
                    with self._generation_condition:
                        if (
                            request_epoch != self._lifecycle_epoch
                            or self._disconnecting
                        ):
                            raise BackendConnectionError(
                                f"Elasticsearch connection changed while starting {operation}.",
                                backend_type="elasticsearch",
                            )
                    self.connect()
                with self._generation_condition:
                    candidate = self._generation
                    if (
                        request_epoch != self._lifecycle_epoch
                        or self._disconnecting
                        or candidate is None
                    ):
                        raise BackendConnectionError(
                            f"Elasticsearch connection changed while starting {operation}.",
                            backend_type="elasticsearch",
                        )
                    generation = candidate
                    self._lease_tokens.add(token)

            assert generation is not None
            self._lease_local.depth = previous_depth + 1
            yield generation
        finally:
            try:
                if generation is not None:
                    _release_lease_token(
                        self._generation_condition,
                        self._lease_tokens,
                        token,
                    )
            finally:
                self._lease_local.depth = previous_depth

    @contextlib.contextmanager
    def _lease_existing_generation(
        self,
    ) -> Generator[_ElasticSearchGeneration | None, None, None]:
        """Lease the current generation for a non-connecting health operation."""
        token = object()
        previous_depth = int(getattr(self._lease_local, "depth", 0))
        generation: _ElasticSearchGeneration | None = None
        try:
            with self._generation_condition:
                generation = None if self._disconnecting else self._generation
                if (
                    generation is None
                    and not self._disconnecting
                    and self._client is not None
                ):
                    snapshot = (
                        self._connection_snapshot or self._capture_connection_snapshot()
                    )
                    generation = self._build_generation(self._client, snapshot)
                    self._generation = generation
                    self._connection_snapshot = snapshot
                if generation is not None:
                    self._lease_tokens.add(token)
            if generation is not None:
                self._lease_local.depth = previous_depth + 1
            yield generation
        finally:
            try:
                if generation is not None:
                    _release_lease_token(
                        self._generation_condition,
                        self._lease_tokens,
                        token,
                    )
            finally:
                if generation is not None:
                    self._lease_local.depth = previous_depth

    def disconnect(self) -> None:
        """Stop admission, drain leases, detach, then close the root client."""
        current_thread = threading.get_ident()
        with self._generation_condition:
            if self._connect_owner == current_thread:
                raise BackendConnectionError(
                    "Cannot disconnect Elasticsearch re-entrantly during connect.",
                    backend_type="elasticsearch",
                )
        if int(getattr(self._lease_local, "depth", 0)):
            raise BackendConnectionError(
                "Cannot disconnect Elasticsearch re-entrantly from an active operation.",
                backend_type="elasticsearch",
            )

        pending_interrupt: BaseException | None = None
        owns_barrier = False
        generation: _ElasticSearchGeneration | None = None
        legacy_client: Elasticsearch | None = None
        with self._lifecycle_lock:
            try:
                with self._generation_condition:
                    if self._disconnect_owner == current_thread:
                        raise BackendConnectionError(
                            "Cannot disconnect Elasticsearch re-entrantly.",
                            backend_type="elasticsearch",
                        )
                    owns_barrier = True
                    self._disconnect_owner = current_thread
                    self._disconnecting = True
                    self._lifecycle_epoch += 1
                    generation = self._generation
                    legacy_client = self._client
                    while self._active_leases:
                        try:
                            self._generation_condition.wait()
                        except BaseException as error:
                            if pending_interrupt is None:
                                pending_interrupt = error
                    self._generation = None
                    self._client = None
                    self._connection_snapshot = None

                # Closing a driver may execute user/transport callbacks. It must never
                # happen under the generation state lock. If a partial/legacy mirror
                # published a generation without a client, retire the legacy client
                # rather than leaking its transport.
                closing_client = (
                    generation.client
                    if generation is not None and generation.client is not None
                    else legacy_client
                )
                try:
                    self._discard_candidate(closing_client)
                except BaseException as error:
                    if pending_interrupt is None:
                        pending_interrupt = error
            finally:
                if owns_barrier:

                    def clear_barrier() -> None:
                        with self._generation_condition:
                            self._disconnecting = False
                            self._disconnect_owner = None
                            self._generation_condition.notify_all()

                    cleanup_error = _run_bounded_cleanup(clear_barrier)
                    if cleanup_error is not None and pending_interrupt is None:
                        pending_interrupt = cleanup_error

        if pending_interrupt is not None:
            raise pending_interrupt

    def is_connected(self) -> bool:
        """Check the leased current generation without implicitly connecting."""
        try:
            with self._lease_existing_generation() as generation:
                if generation is None:
                    return False
                try:
                    return _coerce_health_bool(generation.client.ping())
                except Exception:
                    return False
        except Exception:
            return False

    def ping(self) -> bool:
        """Check ElasticSearch health through one operation lease."""
        return self.is_connected()

    @property
    def backend_type(self) -> BackendType:
        """Return backend type.

        Returns:
            BackendType.ELASTICSEARCH
        """
        return BackendType.ELASTICSEARCH

    @property
    def client(self) -> Elasticsearch:
        """Get ElasticSearch client, connecting if necessary.

        Returns:
            The ElasticSearch client instance.

        Raises:
            BackendConnectionError: If the client cannot be initialized.
        """
        self.connect()
        with self._generation_condition:
            generation = self._generation
            if generation is not None:
                return generation.client
            # Preserve the historical guard for patched/no-op ``connect`` methods.
            client = self._client
        if client is None:
            msg = "ElasticSearchBackend not connected: client is None after connect()"
            raise BackendConnectionError(msg, backend_type="elasticsearch")
        return client

    # ---- Queue ----

    @queue_operation_error_boundary(
        "push",
        _ELASTICSEARCH_QUEUE_PUSH_ERROR,
        validator=_validate_queue_push_arguments,
        handled_exception_types=(
            QueueError,
            QueueOutcomeIndeterminateError,
            BackendConnectionError,
        ),
    )
    def push(self, queue_name: str, item: bytes, priority: float = 0.0) -> None:
        """Push item to priority queue.

        Args:
            queue_name: Name of the queue.
            item: Item to push (bytes).
            priority: Priority value (higher = more urgent).

        Raises:
            QueueError: If the push operation fails.
            ValueError: If queue_name contains invalid characters.
        """
        _validate_elasticsearch_name(queue_name, "queue_name")
        document_id = uuid.uuid4().hex
        doc = {
            "queue_name": queue_name,
            "item": _b64encode(item),
            # Serialize as a JSON float regardless of whether the caller passed
            # an int or float so a dynamically mapped index maps ``priority`` as
            # double rather than long and never truncates fractional values.
            "priority": -float(priority),
            "created_at": datetime.now(tz=timezone.utc).isoformat(),
        }
        try:
            # No ``refresh`` on write — read-your-writes is enforced at the READ
            # side (pop/count call ``indices.refresh`` first), which amortizes one
            # forced refresh per read instead of ~1s per push. The per-push
            # ``refresh="wait_for"`` was a ~250x perf regression (1010ms/push vs
            # 4ms without — see bench_es_push_refresh.py); ES does not batch
            # ``wait_for`` across consecutive pushes, so each one pays the full
            # refresh-interval wait.
            with self._lease_generation("push") as generation:
                response = generation.mutation_client.index(
                    index=generation.snapshot.queue_index,
                    id=document_id,
                    document=doc,
                )
                _validate_index_response(
                    response,
                    frozenset({"created"}),
                    expected_index=generation.snapshot.queue_index,
                    expected_id=document_id,
                )
        except (TransportError, _ElasticSearchResponseError):
            raise QueueOutcomeIndeterminateError(
                _ELASTICSEARCH_QUEUE_PUSH_ERROR, operation="push"
            ) from None
        except ApiError as e:
            raise QueueError(str(e), queue_name=queue_name, operation="push") from e

    @queue_operation_error_boundary(
        "pop",
        _ELASTICSEARCH_QUEUE_POP_ERROR,
        validator=_validate_pop_arguments,
        handled_exception_types=(
            QueueError,
            QueueOutcomeIndeterminateError,
            BackendConnectionError,
        ),
    )
    def pop(self, queue_name: str, timeout: float = 0.0) -> bytes | None:
        """Pop highest priority item from queue.

        Atomic via optimistic locking: the search returns ``_seq_no`` and
        ``_primary_term`` for each hit, and the delete passes them as
        ``if_seq_no`` / ``if_primary_term``. If another worker deleted or
        modified the doc between search and delete, ES raises
        ``ConflictError`` (HTTP 409) or ``NotFoundError`` (HTTP 404 after
        the winner deleted the hit). Neither is proof the queue is empty;
        we retry the search to find the next available item.

        A structurally identified hit whose payload is corrupt (for example a
        missing, non-string, or invalid-Base64 ``_source.item``) is
        conditionally deleted using the same optimistic-lock fields and the
        search continues, so one malformed record cannot permanently stall the
        queue. Malformed hit identities still fail closed without deleting.

        Args:
            queue_name: Name of the queue.
            timeout: Seconds to wait (unused for ElasticSearch, blocking not supported).

        Returns:
            The popped item, or None if queue is empty (or all attempts lost
            the race to concurrent consumers, or the bounded poison-quarantine
            budget was exhausted).

        Raises:
            QueueError: If the pop operation fails (non-conflict transport error).
            ValueError: If queue_name contains invalid characters.
        """
        _validate_elasticsearch_name(queue_name, "queue_name")
        conflicts_remaining = _ELASTICSEARCH_QUEUE_POP_MAX_ATTEMPTS
        quarantines_remaining = _ELASTICSEARCH_QUEUE_POISON_QUARANTINE_LIMIT
        with self._lease_generation("pop") as generation:
            while conflicts_remaining > 0 and quarantines_remaining > 0:
                try:
                    # Force one refresh before searching so recent pushes AND deletes
                    # from prior pops are visible. Forced ``indices.refresh`` is ms-scale
                    # (just flushes the indexing buffer to a segment) — far cheaper than
                    # the per-push ``refresh="wait_for"`` it replaces (which blocked ~1s
                    # per push). Amortized: N fast pushes + 1 refresh per read.
                    refresh_response = generation.client.indices.refresh(
                        index=generation.snapshot.queue_index
                    )
                    _validate_refresh_response(refresh_response)
                    resp = generation.client.search(
                        index=generation.snapshot.queue_index,
                        # ``.keyword`` subfield for exact match: the dynamic mapping makes
                        # ``queue_name`` a ``text`` field (standard analyzer), so a name
                        # with colons (e.g. ``inttest:<uuid>:queue``) gets tokenized and a
                        # ``term`` on the analyzed field never matches. Keyword subfield is
                        # not analyzed → exact term match regardless of punctuation.
                        query={"term": {"queue_name.keyword": queue_name}},
                        sort=[{"priority": "asc"}, {"created_at": "asc"}],
                        size=1,
                        # ES 8.x omits ``_seq_no`` / ``_primary_term`` from search hits by
                        # default (7.x included them). The optimistic-locking delete below
                        # requires both, so request them explicitly — without this the pop
                        # raises ``KeyError: '_seq_no'`` on every call under ES 8.x.
                        seq_no_primary_term=True,
                        track_total_hits=True,
                    )
                    hits = _validate_search_response(resp)
                    if not hits:
                        return None
                    document_id, sequence_number, primary_term, item = (
                        _decode_queue_hit(hits[0], expected_queue_name=queue_name)
                    )
                    if item is None:
                        quarantines_remaining -= 1
                        self._quarantine_queue_hit(
                            generation,
                            document_id,
                            sequence_number,
                            primary_term,
                        )
                        continue
                    try:
                        # No ``refresh`` on delete — the NEXT pop's pre-search refresh
                        # (above) flushes this delete, so the search won't re-find the doc.
                        delete_response = generation.mutation_client.delete(
                            index=generation.snapshot.queue_index,
                            id=document_id,
                            if_seq_no=sequence_number,
                            if_primary_term=primary_term,
                        )
                        removed = _validate_delete_response(
                            delete_response,
                            expected_index=generation.snapshot.queue_index,
                            expected_id=document_id,
                        )
                    except (ConflictError, NotFoundError):
                        # Lost the race to another worker. Optimistic locking
                        # via if_seq_no/if_primary_term yields HTTP 409 when
                        # the document is still present with a new version, and
                        # HTTP 404 when the winner already deleted it. Neither
                        # is proof the queue is empty — retry the search.
                        conflicts_remaining -= 1
                        continue
                    except (TransportError, _ElasticSearchResponseError):
                        raise QueueOutcomeIndeterminateError(
                            _ELASTICSEARCH_QUEUE_POP_ERROR, operation="pop"
                        ) from None
                    if not removed:
                        # A well-formed 200 ``not_found`` delete acknowledgement
                        # proves this call did not remove the hit; retry the
                        # search exactly like a 404 race.
                        conflicts_remaining -= 1
                        continue
                    return item
                except NotFoundError:
                    return None
                except _ElasticSearchResponseError:
                    raise QueueError(
                        _ELASTICSEARCH_QUEUE_POP_ERROR, operation="pop"
                    ) from None
                except (ApiError, TransportError) as e:
                    # R19-A: catch the broad ApiError (auth/permission/server/query faults),
                    # not just TransportError — every sibling ES hot-path does. A non-NotFound,
                    # non-Conflict ApiError subclass otherwise escapes raw past the QueueError
                    # contract this method's docstring promises. (NotFoundError -> None above;
                    # ConflictError is handled by the inner delete try's `continue`.)
                    raise QueueError(
                        str(e), queue_name=queue_name, operation="pop"
                    ) from e
        return None

    @staticmethod
    def _quarantine_queue_hit(
        generation: _ElasticSearchGeneration,
        document_id: str,
        sequence_number: int,
        primary_term: int,
    ) -> None:
        """Conditionally remove a structurally identified corrupt queue record.

        The delete reuses the pop's optimistic-lock condition, so it can only
        remove the exact document version observed by the search. A conflict or
        not-found means a concurrent writer already changed or removed it; the
        caller's next search observes the authoritative state. Response loss or
        a malformed delete acknowledgement remains an indeterminate outcome and
        is never silently retried.
        """
        try:
            response = generation.mutation_client.delete(
                index=generation.snapshot.queue_index,
                id=document_id,
                if_seq_no=sequence_number,
                if_primary_term=primary_term,
            )
            removed = _validate_delete_response(
                response,
                expected_index=generation.snapshot.queue_index,
                expected_id=document_id,
            )
        except (ConflictError, NotFoundError):
            return
        except (TransportError, _ElasticSearchResponseError):
            raise QueueOutcomeIndeterminateError(
                _ELASTICSEARCH_QUEUE_POP_ERROR, operation="pop"
            ) from None
        if not removed:
            return
        try:
            logger.debug("Quarantined malformed ElasticSearch queue record.")
        except BaseException:
            # The corrupt record is already removed; a diagnostic handler
            # failure must not turn that recovered pop into a failure.
            pass

    @queue_operation_error_boundary(
        "pop",
        _ELASTICSEARCH_QUEUE_POP_ERROR,
        validator=_validate_pop_arguments,
        handled_exception_types=(
            QueueError,
            QueueOutcomeIndeterminateError,
            BackendConnectionError,
        ),
    )
    def pop_with_ack(
        self, queue_name: str, timeout: float = 0.0
    ) -> tuple[bytes | None, None]:
        """Pop atomically without retaining the inherited base operation frame."""
        return (self.pop(queue_name, timeout), None)

    @queue_operation_error_boundary(
        "queue_len",
        _ELASTICSEARCH_QUEUE_LENGTH_ERROR,
        validator=_validate_queue_name_argument,
        handled_exception_types=(
            QueueError,
            QueueOutcomeIndeterminateError,
            BackendConnectionError,
        ),
    )
    def queue_len(self, queue_name: str) -> int:
        """Get queue length.

        Args:
            queue_name: Name of the queue.

        Returns:
            Number of items in the queue.

        Raises:
            QueueError: If the operation fails.
            ValueError: If queue_name contains invalid characters.
        """
        _validate_elasticsearch_name(queue_name, "queue_name")
        try:
            with self._lease_generation("queue_len") as generation:
                return self._count(
                    generation,
                    generation.snapshot.queue_index,
                    "queue_name",
                    queue_name,
                )
        except _ElasticSearchResponseError:
            raise QueueError(
                _ELASTICSEARCH_QUEUE_LENGTH_ERROR, operation="queue_len"
            ) from None
        except (ApiError, TransportError) as e:
            raise QueueError(
                str(e), queue_name=queue_name, operation="queue_len"
            ) from e

    @queue_operation_error_boundary(
        "clear_queue",
        _ELASTICSEARCH_QUEUE_CLEAR_ERROR,
        validator=_validate_queue_name_argument,
        handled_exception_types=(
            QueueError,
            QueueOutcomeIndeterminateError,
            BackendConnectionError,
        ),
    )
    def clear_queue(self, queue_name: str) -> None:
        """Clear all items from queue.

        Args:
            queue_name: Name of the queue.

        Raises:
            ValueError: If queue_name contains invalid characters.
            QueueError: If the delete-by-query request fails.
        """
        _validate_elasticsearch_name(queue_name, "queue_name")
        try:
            with self._lease_generation("clear_queue") as generation:
                self._delete_by_term(
                    generation,
                    generation.snapshot.queue_index,
                    "queue_name",
                    queue_name,
                )
        except (TransportError, _ElasticSearchResponseError):
            raise QueueOutcomeIndeterminateError(
                _ELASTICSEARCH_QUEUE_CLEAR_ERROR, operation="clear_queue"
            ) from None
        except ApiError as e:
            msg = f"Failed to clear ElasticSearch queue {queue_name!r}: {e}"
            raise QueueError(msg, queue_name=queue_name, operation="clear_queue") from e

    # ---- Set ----

    def _set_doc_id(self, set_name: str, item: bytes) -> str:
        """Generate document ID for set member.

        Args:
            set_name: Name of the set.
            item: Item bytes.

        Returns:
            Document ID string.
        """
        return f"{set_name}:{hashlib.sha256(item).hexdigest()}"

    @configuration_error_boundary(
        _ELASTICSEARCH_SET_REQUEST_ERROR,
        _ELASTICSEARCH_OPERATION_SETTING_NAMES,
        fallback_setting_name="operation",
        pass_through_exception_types=(BackendConnectionError,),
        catch_unexpected=False,
    )
    @set_operation_error_boundary(
        _ELASTICSEARCH_SET_ADD_ERROR,
        "elasticsearch",
        validator=_validate_set_name_argument,
    )
    def add(self, set_name: str, item: bytes) -> bool:
        """Add item to set.

        Args:
            set_name: Name of the set.
            item: Item to add (bytes).

        Returns:
            True if added, False if already existed.

        Raises:
            ValueError: If set_name contains invalid characters.
        """
        _validate_elasticsearch_name(set_name, "set_name")
        doc_id = self._set_doc_id(set_name, item)
        doc = {
            "set_name": set_name,
            "item_hash": hashlib.sha256(item).hexdigest(),
            "item": _b64encode(item),
            "created_at": datetime.now(tz=timezone.utc).isoformat(),
        }
        try:
            # No ``refresh`` on write — ``contains`` is by-id (immediately
            # consistent); ``set_len`` refreshes in ``_count``. Same amortized
            # read-refresh rationale as push.
            with self._lease_generation("add") as generation:
                response = generation.mutation_client.index(
                    index=generation.snapshot.set_index,
                    id=doc_id,
                    document=doc,
                    op_type="create",
                )
                _validate_index_response(
                    response,
                    frozenset({"created"}),
                    expected_index=generation.snapshot.set_index,
                    expected_id=doc_id,
                )
        except ConflictError:
            return False
        except RequestError as e:
            if _api_error_has_type(e, "version_conflict_engine_exception"):
                return False
            raise ConfigurationError(
                _ELASTICSEARCH_SET_REQUEST_ERROR,
                setting_name="operation",
            ) from e
        except ApiError as e:
            raise ConfigurationError(
                _ELASTICSEARCH_SET_REQUEST_ERROR,
                setting_name="operation",
            ) from e
        except (TransportError, _ElasticSearchResponseError):
            raise SetOutcomeIndeterminateError(
                _ELASTICSEARCH_SET_ADD_ERROR, backend_type="elasticsearch"
            ) from None
        return True

    @configuration_error_boundary(
        _ELASTICSEARCH_SET_REQUEST_ERROR,
        _ELASTICSEARCH_OPERATION_SETTING_NAMES,
        fallback_setting_name="operation",
        pass_through_exception_types=(BackendConnectionError,),
        catch_unexpected=False,
    )
    @set_operation_error_boundary(
        _ELASTICSEARCH_SET_REMOVE_ERROR,
        "elasticsearch",
        validator=_validate_set_name_argument,
    )
    def remove(self, set_name: str, item: bytes) -> bool:
        """Remove item from set.

        Args:
            set_name: Name of the set.
            item: Item to remove.

        Returns:
            True if removed, False if didn't exist.

        Raises:
            ValueError: If set_name contains invalid characters.
        """
        _validate_elasticsearch_name(set_name, "set_name")
        try:
            with self._lease_generation("remove") as generation:
                return self._delete_by_id_on_generation(
                    generation,
                    generation.snapshot.set_index,
                    self._set_doc_id(set_name, item),
                )
        except (TransportError, _ElasticSearchResponseError):
            raise SetOutcomeIndeterminateError(
                _ELASTICSEARCH_SET_REMOVE_ERROR, backend_type="elasticsearch"
            ) from None
        except ApiError as e:
            raise ConfigurationError(
                _ELASTICSEARCH_SET_REQUEST_ERROR,
                setting_name="operation",
            ) from e

    @configuration_error_boundary(
        _ELASTICSEARCH_SET_REQUEST_ERROR,
        _ELASTICSEARCH_OPERATION_SETTING_NAMES,
        fallback_setting_name="operation",
        pass_through_exception_types=(BackendConnectionError,),
        catch_unexpected=False,
    )
    @set_operation_error_boundary(
        _ELASTICSEARCH_SET_CONTAINS_ERROR,
        "elasticsearch",
        validator=_validate_set_name_argument,
    )
    def contains(self, set_name: str, item: bytes) -> bool:
        """Check if item is in set.

        Args:
            set_name: Name of the set.
            item: Item to check.

        Returns:
            True if item exists in the set.

        Raises:
            ValueError: If set_name contains invalid characters.
        """
        _validate_elasticsearch_name(set_name, "set_name")
        try:
            with self._lease_generation("contains") as generation:
                response = generation.client.exists(
                    index=generation.snapshot.set_index,
                    id=self._set_doc_id(set_name, item),
                )
                return _normalize_exists_response(response)
        except TransportError as e:
            raise BackendConnectionError(
                f"ElasticSearch set contains failed for {set_name!r}: {e}",
                backend_type="elasticsearch",
            ) from e
        except ApiError as e:
            raise ConfigurationError(
                _ELASTICSEARCH_SET_REQUEST_ERROR,
                setting_name="operation",
            ) from e

    @configuration_error_boundary(
        _ELASTICSEARCH_SET_REQUEST_ERROR,
        _ELASTICSEARCH_OPERATION_SETTING_NAMES,
        fallback_setting_name="operation",
        pass_through_exception_types=(BackendConnectionError,),
        catch_unexpected=False,
    )
    @set_operation_error_boundary(
        _ELASTICSEARCH_SET_LENGTH_ERROR,
        "elasticsearch",
        validator=_validate_set_name_argument,
    )
    def set_len(self, set_name: str) -> int:
        """Get set size.

        Args:
            set_name: Name of the set.

        Returns:
            Number of items in the set.

        Raises:
            ValueError: If set_name contains invalid characters.
        """
        _validate_elasticsearch_name(set_name, "set_name")
        try:
            with self._lease_generation("set_len") as generation:
                return self._count(
                    generation, generation.snapshot.set_index, "set_name", set_name
                )
        except (TransportError, _ElasticSearchResponseError):
            raise BackendConnectionError(
                _ELASTICSEARCH_SET_LENGTH_ERROR,
                backend_type="elasticsearch",
            ) from None
        except ApiError as e:
            raise ConfigurationError(
                _ELASTICSEARCH_SET_REQUEST_ERROR,
                setting_name="operation",
            ) from e

    @configuration_error_boundary(
        _ELASTICSEARCH_SET_REQUEST_ERROR,
        _ELASTICSEARCH_OPERATION_SETTING_NAMES,
        fallback_setting_name="operation",
        pass_through_exception_types=(BackendConnectionError,),
        catch_unexpected=False,
    )
    @set_operation_error_boundary(
        _ELASTICSEARCH_SET_CLEAR_ERROR,
        "elasticsearch",
        validator=_validate_set_name_argument,
    )
    def clear_set(self, set_name: str) -> None:
        """Clear all items from set.

        Args:
            set_name: Name of the set.

        Raises:
            ValueError: If set_name contains invalid characters.
            BackendConnectionError: If the delete-by-query request fails.
        """
        _validate_elasticsearch_name(set_name, "set_name")
        try:
            with self._lease_generation("clear_set") as generation:
                self._delete_by_term(
                    generation, generation.snapshot.set_index, "set_name", set_name
                )
        except (TransportError, _ElasticSearchResponseError):
            raise SetOutcomeIndeterminateError(
                _ELASTICSEARCH_SET_CLEAR_ERROR, backend_type="elasticsearch"
            ) from None
        except ApiError as e:
            raise ConfigurationError(
                _ELASTICSEARCH_SET_REQUEST_ERROR,
                setting_name="operation",
            ) from e

    # ---- Storage ----

    @storage_operation_error_boundary(
        "store",
        _ELASTICSEARCH_STORAGE_STORE_ERROR,
        "elasticsearch",
        validator=_validate_store_arguments,
    )
    def store(self, key: str, data: bytes, ttl: int | None = None) -> None:
        """Store data with key.

        Args:
            key: Storage key.
            data: Data to store (bytes).
            ttl: Optional time-to-live in seconds.

        Raises:
            ValueError: If key contains invalid characters.
            StorageError: If the write request fails.
        """
        _validate_elasticsearch_name(key, "key")
        _validate_ttl(ttl)
        doc: dict[str, Any] = {"key": key, "data": _b64encode(data)}
        try:
            if ttl is not None:
                doc["expireAt"] = (
                    datetime.now(tz=timezone.utc) + timedelta(seconds=ttl)
                ).isoformat()
            with self._lease_generation("store") as generation:
                response = generation.mutation_client.index(
                    index=generation.snapshot.storage_index, id=key, document=doc
                )
                _validate_index_response(
                    response,
                    frozenset({"created", "updated"}),
                    expected_index=generation.snapshot.storage_index,
                    expected_id=key,
                )
        except OverflowError:
            raise StorageError(
                _ELASTICSEARCH_STORAGE_STORE_ERROR, operation="store", key=key
            ) from None
        except (TransportError, _ElasticSearchResponseError):
            raise StorageOutcomeIndeterminateError(
                _ELASTICSEARCH_STORAGE_STORE_ERROR, operation="store"
            ) from None
        except ApiError as e:
            msg = f"Failed to store key {key!r} in ElasticSearch: {e}"
            raise StorageError(msg, operation="store", key=key) from e

    @staticmethod
    def _storage_source(response: Any, key: str, operation: str) -> dict[str, Any]:
        """Return a validated storage document source."""
        try:
            response_body = _response_mapping(response)
        except _ElasticSearchResponseError:
            raise StorageError(
                _ELASTICSEARCH_STORAGE_RETRIEVE_ERROR,
                operation=operation,
                key=key,
            ) from None
        source = _mapping_get(response_body, "_source", _MISSING)
        if not _is_mapping_like(source):
            raise StorageError(
                f"Corrupt ElasticSearch storage document for key {key!r}: "
                "missing object _source",
                operation=operation,
                key=key,
            )
        source_type = type(source)
        try:
            if source_type is dict or _safe_issubclass(source_type, dict):
                # Iterating the unbound dict items view reads the underlying
                # storage directly.  dict.copy() on a subclass dispatches its
                # overridden __getitem__, and dict(source) can dispatch
                # keys/__iter__; neither is acceptable on untrusted SDK data.
                return dict(dict.items(source))  # type: ignore[arg-type]
            return dict(source)  # type: ignore[arg-type]
        except Exception:
            raise StorageError(
                f"Corrupt ElasticSearch storage document for key {key!r}: "
                "missing object _source",
                operation=operation,
                key=key,
            ) from None

    @staticmethod
    def _storage_expiry(
        source: dict[str, Any], key: str, operation: str
    ) -> datetime | None:
        """Parse an optional expiry, rejecting corrupt persisted schema."""
        raw_expiry = _mapping_get(source, "expireAt", _MISSING)
        if raw_expiry is _MISSING or raw_expiry is None:
            return None
        if raw_expiry is _MALFORMED or type(raw_expiry) is not str:
            raise StorageError(
                f"Corrupt ElasticSearch expiry for key {key!r}: expected ISO string",
                operation=operation,
                key=key,
            )
        try:
            expiry = datetime.fromisoformat(raw_expiry)
        except ValueError as e:
            raise StorageError(
                f"Corrupt ElasticSearch expiry for key {key!r}: {raw_expiry!r}",
                operation=operation,
                key=key,
            ) from e
        if expiry.tzinfo is None:
            expiry = expiry.replace(tzinfo=timezone.utc)
        return expiry

    @staticmethod
    def _storage_data(source: dict[str, Any], key: str) -> bytes:
        """Strictly decode the required Base64 storage payload."""
        encoded = _mapping_get(source, "data", _MISSING)
        if encoded is _MALFORMED or type(encoded) is not str:
            raise StorageError(
                f"Corrupt ElasticSearch storage payload for key {key!r}",
                operation="retrieve",
                key=key,
            )
        try:
            return base64.b64decode(encoded.encode("ascii"), validate=True)
        except (UnicodeEncodeError, binascii.Error, ValueError) as e:
            raise StorageError(
                f"Corrupt ElasticSearch Base64 payload for key {key!r}",
                operation="retrieve",
                key=key,
            ) from e

    def _lazy_reap_if_expired(
        self,
        generation: _ElasticSearchGeneration,
        response: Any,
        key: str,
        operation: str,
    ) -> bool:
        """R-esttl: lazy-reap an expired storage doc; return True if expired.

        The conditional delete prevents stale documents from accumulating (ES
        has no native TTL reaper). Cleanup failures surface instead of reporting
        an absent success with unknown physical state.
        """
        source = self._storage_source(response, key, operation)
        expiry = self._storage_expiry(source, key, operation)
        if expiry is None or expiry > datetime.now(tz=timezone.utc):
            return False
        try:
            response_body = _response_mapping(response)
            seq_no = _exact_nonnegative_int(_mapping_get(response_body, "_seq_no"))
            primary_term = _exact_nonnegative_int(
                _mapping_get(response_body, "_primary_term")
            )
        except _ElasticSearchResponseError:
            raise StorageError(
                _ELASTICSEARCH_STORAGE_DELETE_ERROR,
                operation=operation,
                key=key,
            ) from None
        try:
            delete_response = generation.mutation_client.delete(
                index=generation.snapshot.storage_index,
                id=key,
                if_seq_no=seq_no,
                if_primary_term=primary_term,
            )
            _validate_delete_response(
                delete_response,
                expected_index=generation.snapshot.storage_index,
                expected_id=key,
            )
        except (ConflictError, NotFoundError):
            pass
        except (TransportError, _ElasticSearchResponseError):
            raise StorageOutcomeIndeterminateError(
                _ELASTICSEARCH_STORAGE_DELETE_ERROR, operation=operation
            ) from None
        except ApiError:
            raise StorageError(
                _ELASTICSEARCH_STORAGE_DELETE_ERROR,
                operation=operation,
                key=key,
            ) from None
        return True

    @storage_operation_error_boundary(
        "retrieve",
        _ELASTICSEARCH_STORAGE_RETRIEVE_ERROR,
        "elasticsearch",
        validator=_validate_storage_key_argument,
    )
    def retrieve(self, key: str) -> bytes | None:
        """Retrieve data by key.

        Returns None if the key is absent OR expired (R-esttl: expired docs are
        lazy-reaped and treated as absent — matching DynamoDB retrieve. ES has no
        native TTL so expiry is enforced on read). Pre-fix this returned expired
        data verbatim (stale reads).

        Args:
            key: Storage key.

        Returns:
            Stored data, or None if not found / expired.

        Raises:
            ValueError: If key contains invalid characters.
            StorageError: If the read request fails.
        """
        _validate_elasticsearch_name(key, "key")
        try:
            with self._lease_generation("retrieve") as generation:
                try:
                    resp = generation.client.get(
                        index=generation.snapshot.storage_index, id=key
                    )
                except NotFoundError:
                    return None
                source = self._storage_source(resp, key, "retrieve")
                if self._lazy_reap_if_expired(generation, resp, key, "retrieve"):
                    return None
                return self._storage_data(source, key)
        except (ApiError, TransportError) as e:
            msg = f"Failed to retrieve key {key!r} from ElasticSearch: {e}"
            raise StorageError(msg, operation="retrieve", key=key) from e

    @storage_operation_error_boundary(
        "delete",
        _ELASTICSEARCH_STORAGE_DELETE_ERROR,
        "elasticsearch",
        validator=_validate_storage_key_argument,
    )
    def delete(self, key: str) -> bool:
        """Delete data by key.

        Args:
            key: Storage key.

        Returns:
            True if deleted, False if didn't exist.

        Raises:
            ValueError: If key contains invalid characters.
            StorageError: If the delete request fails.
        """
        _validate_elasticsearch_name(key, "key")
        try:
            with self._lease_generation("delete") as generation:
                return self._delete_by_id_on_generation(
                    generation, generation.snapshot.storage_index, key
                )
        except (TransportError, _ElasticSearchResponseError):
            raise StorageOutcomeIndeterminateError(
                _ELASTICSEARCH_STORAGE_DELETE_ERROR, operation="delete"
            ) from None
        except ApiError as e:
            msg = f"Failed to delete key {key!r} from ElasticSearch: {e}"
            raise StorageError(msg, operation="delete", key=key) from e

    @storage_operation_error_boundary(
        "exists",
        _ELASTICSEARCH_STORAGE_EXISTS_ERROR,
        "elasticsearch",
        validator=_validate_storage_key_argument,
    )
    def exists(self, key: str) -> bool:
        """Check if a key exists and is not expired.

        R-esttl: uses ``get`` (not the cheap ``exists`` HEAD) so an expired doc can
        be lazy-reaped and reported as absent — matches the DynamoDB ``exists``
        contract ("present AND not expired"). Pre-fix this returned True for
        expired docs (the cheap exists-check ignored ``expireAt``).

        Args:
            key: Storage key.

        Returns:
            True if the key exists and is current (not expired).

        Raises:
            ValueError: If key contains invalid characters.
            StorageError: On a transport failure (was previously a raw
                ``TransportError`` with no typed wrapper).
        """
        _validate_elasticsearch_name(key, "key")
        try:
            with self._lease_generation("exists") as generation:
                try:
                    resp = generation.client.get(
                        index=generation.snapshot.storage_index, id=key
                    )
                except NotFoundError:
                    return False
                if self._lazy_reap_if_expired(generation, resp, key, "exists"):
                    return False
                return True
        except (ApiError, TransportError) as e:
            msg = f"Failed to check existence of key {key!r} in ElasticSearch: {e}"
            raise StorageError(msg, operation="exists", key=key) from e

    @storage_operation_error_boundary(
        "ttl",
        _ELASTICSEARCH_STORAGE_TTL_ERROR,
        "elasticsearch",
        validator=_validate_storage_key_argument,
    )
    def ttl(self, key: str) -> int | None:
        """Get remaining time-to-live.

        Args:
            key: Storage key.

        Returns:
            Non-negative seconds remaining, or None if absent, permanent, or expired.

        Raises:
            ValueError: If key contains invalid characters.
            StorageError: If the read request fails.
        """
        _validate_elasticsearch_name(key, "key")
        try:
            with self._lease_generation("ttl") as generation:
                try:
                    resp = generation.client.get(
                        index=generation.snapshot.storage_index, id=key
                    )
                except NotFoundError:
                    return None
                source = self._storage_source(resp, key, "ttl")
                expiry = self._storage_expiry(source, key, "ttl")
                if expiry is None:
                    return None
                if self._lazy_reap_if_expired(generation, resp, key, "ttl"):
                    return None
                remaining = (expiry - datetime.now(tz=timezone.utc)).total_seconds()
                return max(0, int(remaining))
        except (ApiError, TransportError) as e:
            msg = f"Failed to read TTL of key {key!r} in ElasticSearch: {e}"
            raise StorageError(msg, operation="ttl", key=key) from e

    @storage_operation_error_boundary(
        "clear_storage",
        _ELASTICSEARCH_STORAGE_CLEAR_ERROR,
        "elasticsearch",
        validator=_validate_storage_prefix_argument,
    )
    def clear_storage(self, prefix: str | None = None) -> None:
        """Clear all stored data, optionally filtered by prefix.

        Args:
            prefix: If provided, only clear keys starting with this prefix.
                   If None, clear all storage data.

        Raises:
            ValueError: If a provided prefix contains invalid characters.
            StorageError: If the delete-by-query request fails.
        """
        if prefix is not None:
            _validate_elasticsearch_name(prefix, "prefix")
        # R-es-keyword: target the ``.keyword`` subfield, not the analyzed ``key``
        # text field. ``key`` is dynamically mapped as text (standard analyzer); a
        # ``prefix`` query on the analyzed field matches tokens, not the full key
        # value, so prefix clearing would silently over-match or no-op. The
        # ``.keyword`` subfield is unanalyzed → exact-prefix match (same convention
        # as ``_count`` / ``_delete_by_term`` / ``pop``). Parity with redis
        # scan_iter(match=prefix*) and dynamodb begins_with (#64).
        query = {"prefix": {"key.keyword": prefix}} if prefix else {"match_all": {}}
        try:
            with self._lease_generation("clear_storage") as generation:
                self._delete_by_query_on_generation(
                    generation, generation.snapshot.storage_index, query
                )
        except (TransportError, _ElasticSearchResponseError):
            raise StorageOutcomeIndeterminateError(
                _ELASTICSEARCH_STORAGE_CLEAR_ERROR, operation="clear_storage"
            ) from None
        except ApiError as e:
            msg = f"Failed to clear ElasticSearch storage: {e}"
            raise StorageError(msg, operation="clear_storage", key=None) from e

    # ---- Shared helpers ----

    def _count(
        self, generation: _ElasticSearchGeneration, index: str, field: str, value: str
    ) -> int:
        """Count documents matching a term query.

        Args:
            index: Index name.
            field: Field to match.
            value: Value to match.

        Returns:
            Number of matching documents.

        Raises:
            TransportError: If the refresh or count request fails. Propagates to
                the caller (R-es-qlen) -- pre-fix this was swallowed to ``0``,
                which dead-coded ``queue_len``'s ``QueueError`` arm.
        """
        # R-es-qlen: do NOT swallow TransportError -> return 0. Pre-fix this
        # swallowed, making queue_len's ``except TransportError -> raise QueueError``
        # arm dead code (queue_len returned 0 on error, masking a backend failure
        # from the scheduler's idle/backpressure gate -- R-qlen violation, same as
        # sqs:507). Now TransportError propagates to the caller; each caller applies
        # its own typed error contract.
        # Forced refresh so just-written docs (push/add don't refresh) are
        # searchable — same amortized-read-refresh rationale as pop.
        refresh_response = generation.client.indices.refresh(index=index)
        _validate_refresh_response(refresh_response)
        # ``.keyword`` subfield — see pop's term-query note. ``queue_name`` /
        # ``set_name`` are dynamically mapped as ``text``; count must match the
        # exact (unanalyzed) value via the keyword subfield.
        resp = generation.client.count(
            index=index, query={"term": {f"{field}.keyword": value}}
        )
        return _validate_count_response(resp)

    def _delete_by_id(self, index: str, doc_id: str) -> bool:
        """Compatibility helper that leases one generation for a direct call."""
        with self._lease_generation("delete_by_id") as generation:
            return self._delete_by_id_on_generation(generation, index, doc_id)

    @staticmethod
    def _delete_by_id_on_generation(
        generation: _ElasticSearchGeneration, index: str, doc_id: str
    ) -> bool:
        """Delete a document by ID using only the supplied generation."""
        try:
            response = generation.mutation_client.delete(index=index, id=doc_id)
        except NotFoundError:
            return False
        return _validate_delete_response(
            response, expected_index=index, expected_id=doc_id
        )

    def _delete_by_term(
        self,
        generation: _ElasticSearchGeneration,
        index: str,
        field: str,
        value: str,
    ) -> None:
        """Delete all documents matching a term query.

        Args:
            index: Index name.
            field: Field to match.
            value: Value to match.
        """
        # ``.keyword`` subfield — same exact-match rationale as ``_count``.
        self._delete_by_query_on_generation(
            generation, index, {"term": {f"{field}.keyword": value}}
        )

    def _delete_by_query(self, index: str, query: dict[str, Any]) -> None:
        """Compatibility helper that leases one generation for a direct call."""
        with self._lease_generation("delete_by_query") as generation:
            self._delete_by_query_on_generation(generation, index, query)

    @staticmethod
    def _delete_by_query_on_generation(
        generation: _ElasticSearchGeneration,
        index: str,
        query: dict[str, Any],
    ) -> None:
        """Delete matching documents with visibility barriers on both sides.

        The pre-delete refresh makes all successful writes eligible for the
        delete-by-query snapshot.  The post-delete refresh keeps the deletion
        visible to subsequent searches/counts immediately.  Both barriers are
        validated; a malformed or failed barrier is not treated as a successful
        clear.
        """
        refresh_response = generation.client.indices.refresh(index=index)
        _validate_refresh_response(refresh_response)
        response = generation.mutation_client.delete_by_query(index=index, query=query)
        _validate_delete_by_query_response(response)
        refresh_response = generation.client.indices.refresh(index=index)
        _validate_refresh_response(refresh_response)
