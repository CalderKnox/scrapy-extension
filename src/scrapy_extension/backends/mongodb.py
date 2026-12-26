"""MongoDB backend implementation with multi-mode support.

This module provides a MongoDB-based implementation of the backend interfaces
for distributed crawling, supporting multiple deployment modes:
- Standalone: Single MongoDB instance
- Replica Set: High availability with automatic failover
- Sharded Cluster: Horizontal scaling with mongos routers
- Atlas: MongoDB Atlas cloud service
"""

from __future__ import annotations

import contextlib
import logging
import math
import re
import threading
from collections.abc import Generator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, ClassVar, cast

from scrapy_extension.backends._cleanup import (
    release_lease_token as _release_lease_token,
)
from scrapy_extension.backends._cleanup import (
    run_bounded_cleanup as _run_bounded_cleanup,
)
from scrapy_extension.backends._optional import (
    _is_missing_optional_dependency,
    _optional_dependency_install_hint,
)
from scrapy_extension.backends._untrusted import (
    is_mapping_like as _is_mapping_like,
)
from scrapy_extension.backends._untrusted import (
    mapping_get as _mapping_get_impl,
)
from scrapy_extension.backends._untrusted import (
    safe_issubclass as _safe_issubclass,
)
from scrapy_extension.core.types import normalize_pop_timeout
from scrapy_extension.core.types import validate_key_name as _validate_key_name

# Import the distribution's top-level package before its bundled ``bson``
# namespace. When the optional extra is absent, this preserves the actionable
# ``pymongo`` classification instead of failing first with ``No module named
# 'bson'``.
try:
    from pymongo import ASCENDING, MongoClient, ReadPreference
    from pymongo.collation import Collation
    from pymongo.errors import ConnectionFailure, DuplicateKeyError, PyMongoError
    from pymongo.read_concern import ReadConcern
    from pymongo.write_concern import WriteConcern
except ImportError as e:
    if not _is_missing_optional_dependency(e, "pymongo"):
        raise
    raise ImportError(
        "MongoDB backend requires 'pymongo'. "
        f"{_optional_dependency_install_hint('mongodb')}"
    ) from e

try:
    from bson.decimal128 import Decimal128
    from bson.errors import BSONError
except ImportError as e:
    if not _is_missing_optional_dependency(e, "bson"):
        raise
    raise ImportError(
        "MongoDB backend requires 'pymongo'. "
        f"{_optional_dependency_install_hint('mongodb')}"
    ) from e

from scrapy_extension.backends._json_codec import secret_value
from scrapy_extension.backends._redaction import _redact
from scrapy_extension.backends.base import (
    Backend,
    BackendType,
    QueueBackend,
    SetBackend,
    StorageBackend,
    _hash_item,
    _validate_priority,
    _validate_ttl,
)
from scrapy_extension.exceptions import (
    BackendConnectionError,
    ConfigurationError,
    QueueError,
    backend_connection_error_boundary,
    configuration_error_boundary,
    queue_operation_error_boundary,
    set_operation_error_boundary,
    storage_operation_error_boundary,
)
from scrapy_extension.exceptions.base import StorageError
from scrapy_extension.settings import MongoDBMode
from scrapy_extension.settings.mongodb import (
    is_mongodb_direct_loopback_uri,
    uses_mongodb_external_auth,
    validate_mongodb_auth_source,
    validate_mongodb_authentication,
    validate_mongodb_collection_domains,
    validate_mongodb_database,
    validate_mongodb_replica_set_name,
    validate_mongodb_seed_endpoints,
    validate_mongodb_transport_security,
    validate_mongodb_uri,
    validate_mongodb_write_concern,
)

if TYPE_CHECKING:
    from pymongo.collection import Collection
    from pymongo.database import Database

    from scrapy_extension.settings import MongoDBSettings

logger = logging.getLogger(__name__)

_CAPABILITY_DOMAIN_MARKER_ID = "scrapy-extension:capability-domain:v1"
_CAPABILITY_DOMAIN_MARKER_FIELD = "scrapy_extension_capability_domain"
_MONGODB_CONNECT_SETTING_NAMES: frozenset[str] = frozenset(
    {
        "auth_mechanism",
        "auth_source",
        "allow_remote_plaintext",
        "collection_names",
        "database",
        "journal",
        "max_idle_time_ms",
        "max_pool_size",
        "min_pool_size",
        "mode",
        "mongos_routers",
        "password",
        "read_preference",
        "replica_set_members",
        "replica_set_name",
        "server_selection_timeout_ms",
        "tls_allow_invalid_certificates",
        "tls_ca_file",
        "tls_cert_file",
        "tls_enabled",
        "tls_key_file",
        "uri",
        "username",
        "w",
        "w_timeout_ms",
    }
)
_MONGODB_SAFE_CONNECT_MESSAGES: frozenset[str] = frozenset(
    {"Unsupported MongoDB mode."}
)
_MONGODB_QUEUE_PUSH_ERROR = "MongoDB queue push failed."
_MONGODB_QUEUE_POP_ERROR = "MongoDB queue pop failed."
_MONGODB_QUEUE_LENGTH_ERROR = "MongoDB queue length read failed."
_BSON_INT64_MIN = -(2**63)
_BSON_INT64_MAX = 2**63 - 1
_COUNT_LIMIT = 100000
# Logical identifiers are exact even on locale-aware collections.
_IDENTIFIER_COLLATION = Collation(locale="simple")
_MISSING = object()
_MALFORMED = object()


def _mapping_get(value: object, key: str, default: object = _MALFORMED) -> Any:
    """Read one untrusted mapping key, returning ``_MALFORMED`` on bad input."""
    return _mapping_get_impl(value, key, default, malformed=_MALFORMED)


def _coerce_bytes_like(value: object) -> bytes | None:
    """Return an exact bytes copy for supported byte payloads, or None."""
    value_type = type(value)
    if value_type is bytes:
        return cast(bytes, value)
    if value_type is bytearray:
        return bytes(cast(bytearray, value))
    if _safe_issubclass(value_type, bytes):
        try:
            return bytes.__bytes__(cast(bytes, value))
        except Exception:
            return None
    if _safe_issubclass(value_type, bytearray):
        try:
            segment = bytearray.__getitem__(cast(bytearray, value), slice(None))
            return bytes(segment) if type(segment) is bytearray else None
        except Exception:
            return None
    return None


def _deleted_one_result(result: object) -> bool | None:
    """Return True/False for an exact single-document delete count, else None."""
    if result is None:
        return None
    try:
        deleted_count = getattr(result, "deleted_count")
    except Exception:
        return None
    if type(deleted_count) is not int or deleted_count not in (0, 1):
        return None
    return deleted_count == 1


# MongoDB's ``number`` query alias excludes booleans. Decimal128 bounds retain
# every finite BSON numeric value while excluding NaN and both infinities.
_MONGODB_MAX_FINITE_PRIORITY = Decimal128("9.999999999999999999999999999999999E+6144")
_MONGODB_MIN_FINITE_PRIORITY = Decimal128("-9.999999999999999999999999999999999E+6144")
_MONGODB_QUEUE_CLEAR_ERROR = "MongoDB queue clear failed."
_MONGODB_SET_ADD_ERROR = "MongoDB set add failed."
_MONGODB_SET_REMOVE_ERROR = "MongoDB set remove failed."
_MONGODB_SET_CONTAINS_ERROR = "MongoDB set membership check failed."
_MONGODB_SET_LENGTH_ERROR = "MongoDB set length read failed."
_MONGODB_SET_CLEAR_ERROR = "MongoDB set clear failed."
_MONGODB_STORAGE_STORE_ERROR = "MongoDB storage store failed."
_MONGODB_STORAGE_RETRIEVE_ERROR = "MongoDB storage retrieve failed."
_MONGODB_STORAGE_DELETE_ERROR = "MongoDB storage delete failed."
_MONGODB_STORAGE_EXISTS_ERROR = "MongoDB storage existence check failed."
_MONGODB_STORAGE_TTL_ERROR = "MongoDB storage TTL read failed."
_MONGODB_STORAGE_CLEAR_ERROR = "MongoDB storage clear failed."


def _validate_queue_name_argument(
    _backend: object,
    queue_name: str,
    *_args: Any,
    **_kwargs: Any,
) -> None:
    """Validate a direct MongoDB queue name outside its terminal boundary."""
    _validate_key_name(queue_name, "queue_name")


def _validate_pop_arguments(
    _backend: object,
    queue_name: str,
    timeout: float = 0.0,
    *_args: Any,
    **_kwargs: Any,
) -> None:
    """Reject a malformed timeout even though MongoDB does not block on it."""
    _validate_key_name(queue_name, "queue_name")
    normalize_pop_timeout(timeout)


def _validate_queue_push_arguments(
    _backend: object,
    queue_name: str,
    item: bytes,
    priority: float = 0.0,
) -> None:
    """Reject values that would create an undeliverable queue document."""
    _validate_key_name(queue_name, "queue_name")
    item_type = type(item)
    del item
    _validate_priority(priority)
    if type(priority) is int:
        stored_priority = -priority
        if not (_BSON_INT64_MIN <= stored_priority <= _BSON_INT64_MAX):
            raise ValueError("priority must be a finite non-boolean number")
    # BSON can encode text and lists, but only binary items are eligible to pop.
    if not _safe_issubclass(item_type, bytes):
        raise TypeError("item must be bytes")


def _scalar_type(bson_type: str) -> dict[str, Any]:
    """Query $type also matches array elements; require the field itself."""
    return {"$type": bson_type, "$not": {"$type": "array"}}


def _exact_string(value: str) -> dict[str, Any]:
    """Pair with simple collation so neither arrays nor spelling variants match."""
    return {"$eq": value, **_scalar_type("string")}


def _set_member_filter(set_name: str, item_hash: str) -> dict[str, Any]:
    return {"set_name": _exact_string(set_name), "item_hash": _exact_string(item_hash)}


def _has_set_member(
    collection: Collection[dict[str, Any]], set_name: str, item_hash: str
) -> bool:
    """Only a matching scalar identity is evidence of membership."""
    result = collection.find_one(
        _set_member_filter(set_name, item_hash),
        {"_id": 0, "set_name": 1, "item_hash": 1},
        collation=_IDENTIFIER_COLLATION,
    )
    if result is None:
        return False
    name = _mapping_get(result, "set_name")
    digest = _mapping_get(result, "item_hash")
    if (
        type(name) is not str
        or name != set_name
        or type(digest) is not str
        or digest != item_hash
    ):
        raise BackendConnectionError(
            _MONGODB_SET_CONTAINS_ERROR, backend_type="mongodb"
        )
    return True


def _queue_owner_filter(queue_name: str) -> dict[str, Any]:
    """An array containing a queue name is not owned by that queue."""
    return {"queue_name": _exact_string(queue_name)}


def _active_queue_filter(queue_name: str) -> dict[str, Any]:
    """Pop and length share eligibility; clear checks only queue ownership."""
    return {
        **_queue_owner_filter(queue_name),
        "item": _scalar_type("binData"),
        "priority": {
            **_scalar_type("number"),
            "$gte": _MONGODB_MIN_FINITE_PRIORITY,
            "$lte": _MONGODB_MAX_FINITE_PRIORITY,
        },
        # BSON dates span more than Python's datetime. A decode failure in
        # find_one_and_delete would occur *after* the document was removed.
        "created_at": {
            **_scalar_type("date"),
            "$gte": datetime.min,
            "$lte": datetime.max,
        },
    }


def _is_valid_queue_result(result: object, queue_name: str) -> bool:
    """Defensively verify the driver's result obeys the server query schema."""
    if not _is_mapping_like(result):
        return False
    payload = _mapping_get(result, "item")
    priority = _mapping_get(result, "priority")
    created_at = _mapping_get(result, "created_at")
    result_queue_name = _mapping_get(result, "queue_name")
    if (
        type(result_queue_name) is not str
        or result_queue_name != queue_name
        or _coerce_bytes_like(payload) is None
        or type(created_at) is not datetime
    ):
        return False
    priority_type = type(priority)
    if priority_type is bool:
        return False
    if priority_type is int:
        return True
    if priority_type is float:
        return math.isfinite(priority)
    if priority_type is Decimal128:
        try:
            return Decimal128.to_decimal(priority).is_finite()
        except Exception:
            return False
    if _safe_issubclass(priority_type, int):
        try:
            return math.isfinite(int.__int__(priority))
        except Exception:
            return False
    if _safe_issubclass(priority_type, float):
        try:
            return math.isfinite(float.__float__(priority))
        except Exception:
            return False
    return False


def _validate_set_name_argument(
    _backend: object,
    set_name: str,
    *_args: Any,
    **_kwargs: Any,
) -> None:
    """Validate a direct MongoDB set name outside its terminal boundary."""
    _validate_key_name(set_name, "set_name")


def _validate_storage_key_argument(
    _backend: object,
    key: str,
    *_args: Any,
    **_kwargs: Any,
) -> None:
    """Validate a direct MongoDB storage key outside its terminal boundary."""
    _validate_key_name(key, "key")


def _validate_store_arguments(
    _backend: object,
    key: str,
    data: bytes,
    ttl: int | None = None,
) -> None:
    """Validate storage write arguments before a terminal error boundary."""
    del data
    _validate_key_name(key, "key")
    _validate_ttl(ttl)


def _validate_storage_prefix_argument(
    _backend: object,
    prefix: str | None = None,
) -> None:
    """Validate a non-empty clear prefix before backend implementation frames."""
    if prefix is not None:
        _validate_key_name(prefix, "prefix")


@dataclass(frozen=True, slots=True, eq=False)
class _MongoDBGeneration:
    """One complete MongoDB client/database/collection graph."""

    client: MongoClient[dict[str, Any]] | None
    database: Database[dict[str, Any]] | None
    queue_collection: Collection[dict[str, Any]]
    set_collection: Collection[dict[str, Any]]
    storage_collection: Collection[dict[str, Any]]


@dataclass(frozen=True)
class _MongoDBConnectionSnapshot:
    """One fully validated, repr-safe set of values for a connect attempt."""

    mode: MongoDBMode
    uri: str
    database: str
    collection_names: tuple[str, str, str]
    replica_set_name: str | None
    replica_set_members: tuple[str, ...]
    mongos_routers: tuple[str, ...]
    min_pool_size: int
    max_pool_size: int
    max_idle_time_ms: int
    wait_queue_timeout_ms: int
    server_selection_timeout_ms: int
    heartbeat_frequency_ms: int
    w: int | str
    journal: bool
    w_timeout_ms: int | None
    tls_enabled: bool
    tls_ca_file: str | None
    tls_cert_file: str | None
    tls_key_file: str | None
    tls_allow_invalid_certificates: bool
    username: str | None
    password: str | None
    auth_source: str
    auth_mechanism: str | None
    authenticated: bool
    force_direct_connection: bool
    read_preference: str


class MongoDBBackend(Backend, QueueBackend, SetBackend, StorageBackend):
    """MongoDB backend implementation with multi-mode support.

    Implements all backend interfaces using MongoDB collections:
    - Queue: Collection with priority and created_at fields
    - Set: Collection with unique index on (set_name, item_hash)
    - Storage: Collection with TTL index on expireAt

    Supports standalone, replica_set, sharded_cluster, and atlas deployment modes.

    Attributes:
        config: MongoDBSettings instance with connection parameters.
        _client: The MongoDB client instance (None until connected).
        _db: The MongoDB database instance.
    """

    _push_is_durable = True
    requires_ack = False
    supports_concurrent_ack = True

    # Read preference mapping - defined as class constant to avoid recreating
    _READ_PREF_MAP: ClassVar[dict[str, str]] = {
        "primary": "primary",
        "secondary": "secondary",
        "nearest": "nearest",
        "primarypreferred": "primaryPreferred",
        "secondarypreferred": "secondaryPreferred",
    }

    def __init__(self, config: MongoDBSettings) -> None:
        """Initialize MongoDB backend.

        Args:
            config: Configuration for MongoDB connection.
        """
        self.config = config
        # U8: parameterize pymongo generics — the document shape is backend-defined
        # (queue docs / set docs / storage docs all carry their own keys), so
        # ``dict[str, Any]`` is the honest element type rather than a leak.
        self._client: MongoClient[dict[str, Any]] | None = None
        self._db: Database[dict[str, Any]] | None = None
        self._queue_collection: Collection[dict[str, Any]] | None = None
        self._set_collection: Collection[dict[str, Any]] | None = None
        self._storage_collection: Collection[dict[str, Any]] | None = None
        # Cache client kwargs to avoid rebuilding on reconnection
        self._client_kwargs: dict[str, Any] | None = None
        # Read preference is captured only during the guarded connection snapshot.
        # Validating mutable config in ``__init__`` would bypass that public error
        # boundary and retain raw values in constructor traceback frames.
        self._read_preference: str | None = None
        # A backend can be used directly as well as through ConnectionManager.
        # The condition serializes lifecycle publication/retirement while allowing
        # normal operations to run concurrently under short admission leases.
        self._connection_lock = threading.RLock()
        self._generation_condition = threading.Condition(self._connection_lock)
        self._lease_local = threading.local()
        self._generation: _MongoDBGeneration | None = None
        self._lease_tokens: set[object] = set()
        self._connecting = False
        self._connect_owner: int | None = None
        self._disconnecting = False
        self._disconnect_owner: int | None = None

    @property
    def _active_leases(self) -> int:
        """Return the number of operations currently holding a generation lease."""
        return len(self._lease_tokens)

    @backend_connection_error_boundary(
        "Failed to connect to MongoDB.",
        "mongodb",
    )
    @configuration_error_boundary(
        "MongoDB configuration is invalid.",
        _MONGODB_CONNECT_SETTING_NAMES,
        preserve_static_message=True,
        safe_messages=_MONGODB_SAFE_CONNECT_MESSAGES,
        catch_unexpected=False,
    )
    def connect(self) -> None:
        """Establish connection to MongoDB based on deployment mode.

        Creates the appropriate MongoDB client based on the configuration mode.
        Supports standalone, replica_set, sharded_cluster, and atlas modes.

        Raises:
            BackendConnectionError: If the connection cannot be established.
            ConfigurationError: If the configuration is invalid for the mode.
        """
        current_thread = threading.get_ident()
        with self._generation_condition:
            while True:
                if self._disconnecting:
                    # Check ownership before waiting: client.close() may invoke a
                    # lifecycle callback on the disconnect owner itself.
                    if self._disconnect_owner == current_thread:
                        raise BackendConnectionError(
                            "Cannot connect to MongoDB re-entrantly during disconnect.",
                            backend_type="mongodb",
                        )
                    if int(getattr(self._lease_local, "depth", 0)):
                        raise BackendConnectionError(
                            "Cannot connect to MongoDB during an active operation.",
                            backend_type="mongodb",
                        )
                    self._generation_condition.wait()
                    continue
                # A published client graph is complete: the client has been pinged,
                # its collections initialized, capability domains claimed, and
                # indexes created.
                if self._client is not None:
                    return
                if self._connecting:
                    if self._connect_owner == current_thread:
                        raise BackendConnectionError(
                            "Cannot connect to MongoDB re-entrantly during connect.",
                            backend_type="mongodb",
                        )
                    self._generation_condition.wait()
                    continue
                # Reset diagnostic caches before claiming the startup fence so a
                # cache-refresh failure cannot strand the fence in the claimed state.
                self._refresh_connection_cache()
                try:
                    self._connecting = True
                    self._connect_owner = current_thread
                except BaseException:
                    _run_bounded_cleanup(
                        lambda: self._clear_connect_fence(current_thread)
                    )
                    raise
                break

        try:
            generation, snapshot, client_kwargs = self._connect()
        except BaseException:
            _run_bounded_cleanup(lambda: self._clear_connect_fence(current_thread))
            raise

        published = False
        try:
            with self._generation_condition:
                previous_mirrors = (
                    self._generation,
                    self._client,
                    self._db,
                    self._queue_collection,
                    self._set_collection,
                    self._storage_collection,
                    self._client_kwargs,
                    self._read_preference,
                )
                try:
                    # Install every mirror before ``_client``; the ``_client``
                    # assignment is the single ownership commit point gating admission
                    # and teardown. An interruption before it restores the previous
                    # mirrors and the unpublished client is closed below; one at/after
                    # it preserves the complete live graph.
                    self._generation = generation
                    self._db = generation.database
                    self._queue_collection = generation.queue_collection
                    self._set_collection = generation.set_collection
                    self._storage_collection = generation.storage_collection
                    self._client_kwargs = client_kwargs.copy()
                    self._read_preference = snapshot.read_preference
                    self._client = generation.client
                    published = True
                except BaseException:
                    if self._client is generation.client:
                        published = True
                    else:
                        (
                            self._generation,
                            self._client,
                            self._db,
                            self._queue_collection,
                            self._set_collection,
                            self._storage_collection,
                            self._client_kwargs,
                            self._read_preference,
                        ) = previous_mirrors
                    raise
                self._connecting = False
                self._connect_owner = None
                self._generation_condition.notify_all()
        except BaseException:
            # Publication interrupted by a process-control exception must still
            # release the startup fence so peers are not wedged behind ``_connecting``.
            _run_bounded_cleanup(lambda: self._clear_connect_fence(current_thread))
            if not published:
                self._close_client(generation.client, suppress_process_control=True)
            raise

        # Diagnostics are callbacks too, so run them after publication and after
        # releasing the lifecycle lock. They cannot roll back a complete graph.
        try:
            logger.debug("Connected to MongoDB in %s mode", snapshot.mode.value)
        except BaseException:
            pass

    def _refresh_connection_cache(self) -> None:
        """Rebuild configuration-derived caches for a fresh client generation."""
        with self._connection_lock:
            self._client_kwargs = None
            self._read_preference = None

    def _clear_connect_fence(self, owner: int) -> None:
        """Release this thread's startup fence and wake lifecycle waiters."""
        with self._generation_condition:
            if self._connect_owner not in (None, owner):
                return
            self._connect_owner = None
            self._connecting = False
            self._generation_condition.notify_all()

    @staticmethod
    def _validated_snapshot_int(value: object, setting_name: str, minimum: int) -> int:
        """Validate a mutable integer option before it reaches PyMongo."""
        if type(value) is not int or value < minimum:
            raise ConfigurationError(
                f"MongoDB {setting_name} must be an integer >= {minimum}.",
                setting_name=setting_name,
            )
        return value

    @staticmethod
    def _validated_snapshot_optional_string(
        value: object, setting_name: str
    ) -> str | None:
        """Validate an optional path-like client option from mutable settings."""
        if value is None:
            return None
        if type(value) is not str or not value.strip():
            raise ConfigurationError(
                f"MongoDB {setting_name} must be a non-empty string when set.",
                setting_name=setting_name,
            )
        return value

    def _validated_read_preference(self, value: object) -> str:
        """Normalize a mutable read-preference value to PyMongo's spelling."""
        if type(value) is not str:
            raise ConfigurationError(
                "MongoDB read_preference must be a supported string.",
                setting_name="read_preference",
            )
        normalized = value.lower().replace("_", "")
        result = self._READ_PREF_MAP.get(normalized)
        if result is None:
            raise ConfigurationError(
                "MongoDB read_preference is unsupported.",
                setting_name="read_preference",
            )
        return result

    @configuration_error_boundary(
        "MongoDB configuration is invalid.",
        _MONGODB_CONNECT_SETTING_NAMES,
        preserve_static_message=True,
        safe_messages=_MONGODB_SAFE_CONNECT_MESSAGES,
    )
    def _capture_connection_snapshot(self) -> _MongoDBConnectionSnapshot:
        """Capture and validate every value consumed by one client generation.

        ``MongoDBSettings`` remains mutable for compatibility. A single immutable
        snapshot closes the interval where a configuration could otherwise pass a
        security check and then be changed before ``MongoClient`` consumes it.
        """
        mode = self.config.mode
        if type(mode) is not MongoDBMode:
            raise ConfigurationError("Unsupported MongoDB mode.", setting_name="mode")

        uri = validate_mongodb_uri(self.config.uri)
        database = validate_mongodb_database(self.config.database)
        collection_names = validate_mongodb_collection_domains(
            self.config.queue_collection,
            self.config.set_collection,
            self.config.storage_collection,
        )
        replica_set_name = validate_mongodb_replica_set_name(
            self.config.replica_set_name
        )
        replica_set_members = validate_mongodb_seed_endpoints(
            self.config.replica_set_members, "replica_set_members"
        )
        mongos_routers = validate_mongodb_seed_endpoints(
            self.config.mongos_routers, "mongos_routers"
        )

        min_pool_size = self._validated_snapshot_int(
            self.config.min_pool_size, "min_pool_size", 0
        )
        max_pool_size = self._validated_snapshot_int(
            self.config.max_pool_size, "max_pool_size", 1
        )
        if min_pool_size > max_pool_size:
            raise ConfigurationError(
                "MongoDB min_pool_size must be <= max_pool_size.",
                setting_name="min_pool_size",
            )
        max_idle_time_ms = self._validated_snapshot_int(
            self.config.max_idle_time_ms, "max_idle_time_ms", 0
        )
        wait_queue_timeout_ms = self._validated_snapshot_int(
            self.config.wait_queue_timeout_ms, "wait_queue_timeout_ms", 0
        )
        server_selection_timeout_ms = self._validated_snapshot_int(
            self.config.server_selection_timeout_ms, "server_selection_timeout_ms", 0
        )
        heartbeat_frequency_ms = self._validated_snapshot_int(
            self.config.heartbeat_frequency_ms, "heartbeat_frequency_ms", 0
        )
        w, w_timeout_ms = validate_mongodb_write_concern(
            self.config.w, self.config.w_timeout_ms
        )
        journal = self.config.journal
        if type(journal) is not bool:
            raise ConfigurationError(
                "MongoDB journal must be a boolean.", setting_name="journal"
            )

        tls_enabled = self.config.tls_enabled
        tls_allow_invalid_certificates = self.config.tls_allow_invalid_certificates
        allow_remote_plaintext = self.config.allow_remote_plaintext
        tls_ca_file = self._validated_snapshot_optional_string(
            self.config.tls_ca_file, "tls_ca_file"
        )
        tls_cert_file = self._validated_snapshot_optional_string(
            self.config.tls_cert_file, "tls_cert_file"
        )
        tls_key_file = self._validated_snapshot_optional_string(
            self.config.tls_key_file, "tls_key_file"
        )

        username = self.config.username
        password = secret_value(self.config.password)
        auth_source = validate_mongodb_auth_source(self.config.auth_source)
        auth_mechanism = self.config.auth_mechanism
        authenticated = validate_mongodb_authentication(
            username,
            password,
            auth_mechanism,
            auth_source,
        )
        validate_mongodb_transport_security(
            mode=mode,
            uri=uri,
            replica_set_members=replica_set_members,
            mongos_routers=mongos_routers,
            tls_enabled=tls_enabled,
            tls_allow_invalid_certificates=tls_allow_invalid_certificates,
            username=username,
            password=password,
            auth_mechanism=auth_mechanism,
            replica_set_name=replica_set_name,
            auth_source=auth_source,
            allow_remote_plaintext=allow_remote_plaintext,
            tls_ca_file=tls_ca_file,
            tls_cert_file=tls_cert_file,
            tls_key_file=tls_key_file,
        )

        return _MongoDBConnectionSnapshot(
            mode=mode,
            uri=uri,
            database=database,
            collection_names=collection_names,
            replica_set_name=replica_set_name,
            replica_set_members=replica_set_members,
            mongos_routers=mongos_routers,
            min_pool_size=min_pool_size,
            max_pool_size=max_pool_size,
            max_idle_time_ms=max_idle_time_ms,
            wait_queue_timeout_ms=wait_queue_timeout_ms,
            server_selection_timeout_ms=server_selection_timeout_ms,
            heartbeat_frequency_ms=heartbeat_frequency_ms,
            w=w,
            journal=journal,
            w_timeout_ms=w_timeout_ms,
            tls_enabled=tls_enabled,
            tls_ca_file=tls_ca_file,
            tls_cert_file=tls_cert_file,
            tls_key_file=tls_key_file,
            tls_allow_invalid_certificates=tls_allow_invalid_certificates,
            username=username,
            password=cast(str | None, _redact(password)),
            auth_source=auth_source,
            auth_mechanism=cast(str | None, auth_mechanism),
            authenticated=authenticated,
            force_direct_connection=(
                authenticated
                and not tls_enabled
                and mode is MongoDBMode.STANDALONE
                and is_mongodb_direct_loopback_uri(uri)
            ),
            read_preference=self._validated_read_preference(
                self.config.read_preference
            ),
        )

    def _connect(
        self,
    ) -> tuple[_MongoDBGeneration, _MongoDBConnectionSnapshot, dict[str, Any]]:
        """Build and validate one unpublished client graph without the state lock."""
        snapshot = self._capture_connection_snapshot()
        marker_options = self._marker_collection_options(
            snapshot.mode,
            journal=snapshot.journal,
            w_timeout_ms=snapshot.w_timeout_ms,
        )
        client_kwargs = self._build_client_kwargs(snapshot, cache=False)
        if snapshot.mode == MongoDBMode.REPLICA_SET:
            uri = (
                f"mongodb://{','.join(snapshot.replica_set_members)}/"
                if snapshot.replica_set_members
                else snapshot.uri
            )
            if snapshot.replica_set_name:
                client_kwargs["replicaSet"] = snapshot.replica_set_name
        elif snapshot.mode == MongoDBMode.SHARDED_CLUSTER and snapshot.mongos_routers:
            uri = f"mongodb://{','.join(snapshot.mongos_routers)}/"
        else:
            uri = snapshot.uri

        client: MongoClient[dict[str, Any]] | None = None
        generation: _MongoDBGeneration | None = None
        startup_error: BackendConnectionError | None = None
        cleanup_diagnostic_pending = False
        try:
            client = MongoClient(uri, **client_kwargs)
            client.admin.command("ping")
            generation = self._initialize_candidate_generation(
                client,
                snapshot.database,
                snapshot.collection_names,
                marker_options,
            )
        except (ConnectionFailure, BackendConnectionError):
            cleanup_diagnostic_pending = self._close_client(
                client, suppress_process_control=True
            )
            # Marker/setup helpers may retain a driver cause. The public startup
            # boundary must not re-expose that exception graph.
            startup_error = BackendConnectionError(
                f"Failed to connect to MongoDB ({snapshot.mode.value}).",
                backend_type="mongodb",
            )
        except ConfigurationError:
            self._close_client(client, suppress_process_control=True)
            raise
        except Exception:
            cleanup_diagnostic_pending = self._close_client(
                client, suppress_process_control=True
            )
            # Unexpected driver/plugin errors are not safe public diagnostics.
            startup_error = BackendConnectionError(
                f"Failed to connect to MongoDB ({snapshot.mode.value}).",
                backend_type="mongodb",
            )
        except BaseException:
            self._close_client(client, suppress_process_control=True)
            raise

        if cleanup_diagnostic_pending:
            # The driver failure is no longer active. Reporting the independent
            # close failure here prevents custom handlers from seeing it through
            # ``sys.exc_info()``.
            self._log_cleanup_diagnostic()
        if startup_error is not None:
            # Raise outside the driver exception handler so endpoint/credential text
            # cannot survive through ``__cause__`` or ``__context__``.
            raise startup_error
        if generation is None:  # pragma: no cover - defensive invariant
            raise BackendConnectionError(
                "Failed to connect to MongoDB.", backend_type="mongodb"
            )
        return generation, snapshot, client_kwargs

    @staticmethod
    def _log_cleanup_diagnostic() -> None:
        """Emit a fixed best-effort MongoDB cleanup diagnostic."""
        try:
            logger.debug("Failed to close MongoDB client")
        except BaseException:
            pass

    @staticmethod
    def _close_client(
        client: MongoClient[dict[str, Any]] | None,
        *,
        suppress_process_control: bool = False,
    ) -> bool:
        """Close one detached client and report whether an error was suppressed."""
        if client is None:
            return False
        try:
            client.close()
        except Exception:
            return True
        except BaseException:
            if not suppress_process_control:
                raise
            return True
        return False

    def _discard_client(self, *, suppress_process_control: bool = False) -> bool:
        """Detach all published handles under lock, then close outside it."""
        with self._connection_lock:
            client = self._client
            self._generation = None
            self._client = None
            self._db = None
            self._queue_collection = None
            self._set_collection = None
            self._storage_collection = None
        return self._close_client(
            client, suppress_process_control=suppress_process_control
        )

    def _build_client_kwargs(
        self,
        snapshot: _MongoDBConnectionSnapshot | None = None,
        *,
        cache: bool = True,
    ) -> dict[str, Any]:
        """Build common MongoDB client kwargs.

        Returns:
            Dictionary of client configuration options.
        """
        if snapshot is None and cache:
            with self._connection_lock:
                cached_kwargs = self._client_kwargs
            if cached_kwargs is not None:
                return cached_kwargs.copy()
        if snapshot is None:
            snapshot = self._capture_connection_snapshot()

        kwargs: dict[str, Any] = {
            "minPoolSize": snapshot.min_pool_size,
            "maxPoolSize": snapshot.max_pool_size,
            "maxIdleTimeMS": snapshot.max_idle_time_ms,
            "waitQueueTimeoutMS": snapshot.wait_queue_timeout_ms,
            "serverSelectionTimeoutMS": snapshot.server_selection_timeout_ms,
            "heartbeatFrequencyMS": snapshot.heartbeat_frequency_ms,
        }

        kwargs.update(self._write_concern_kwargs(snapshot))
        kwargs.update(self._tls_kwargs(snapshot))
        kwargs.update(self._auth_kwargs(snapshot))
        if snapshot.force_direct_connection:
            # The cleartext loopback exception is safe only when the driver cannot
            # discover and follow a replica topology to remote endpoints.
            kwargs["directConnection"] = True

        # Add read preference
        kwargs["readPreference"] = snapshot.read_preference

        if cache:
            with self._connection_lock:
                self._read_preference = snapshot.read_preference
                self._client_kwargs = kwargs.copy()
        return kwargs

    def _write_concern_kwargs(
        self, snapshot: _MongoDBConnectionSnapshot | None = None
    ) -> dict[str, Any]:
        """Build write-concern kwargs from one validated connection snapshot."""
        if snapshot is None:
            snapshot = self._capture_connection_snapshot()
        kwargs: dict[str, Any] = {"w": snapshot.w, "journal": snapshot.journal}
        if snapshot.w_timeout_ms is not None:
            kwargs["wtimeoutMS"] = snapshot.w_timeout_ms
        return kwargs

    def _validated_write_concern(self) -> tuple[int | str, int | None]:
        """Revalidate the acknowledged-write policy against mutable settings."""
        return validate_mongodb_write_concern(
            self.config.w,
            self.config.w_timeout_ms,
        )

    def _tls_kwargs(
        self, snapshot: _MongoDBConnectionSnapshot | None = None
    ) -> dict[str, Any]:
        """Build TLS kwargs from one validated connection snapshot."""
        if snapshot is None:
            snapshot = self._capture_connection_snapshot()
        kwargs: dict[str, Any] = {}
        if not (snapshot.tls_enabled or snapshot.mode is MongoDBMode.ATLAS):
            return kwargs
        kwargs["tls"] = True
        if snapshot.tls_ca_file:
            kwargs["tlsCAFile"] = snapshot.tls_ca_file
        if snapshot.tls_cert_file:
            kwargs["tlsCertificateKeyFile"] = snapshot.tls_cert_file
        if snapshot.tls_key_file and not snapshot.tls_cert_file:
            kwargs["tlsCertificateKeyFile"] = snapshot.tls_key_file
        kwargs["tlsAllowInvalidCertificates"] = snapshot.tls_allow_invalid_certificates
        return kwargs

    def _auth_kwargs(
        self, snapshot: _MongoDBConnectionSnapshot | None = None
    ) -> dict[str, Any]:
        """Build authentication kwargs from one validated connection snapshot."""
        if snapshot is None:
            snapshot = self._capture_connection_snapshot()
        kwargs: dict[str, Any] = {}
        if not snapshot.authenticated:
            return kwargs
        if snapshot.username is not None:
            kwargs["username"] = snapshot.username
        if snapshot.password is not None:
            kwargs["password"] = snapshot.password
        if snapshot.auth_mechanism:
            kwargs["authMechanism"] = snapshot.auth_mechanism
        if uses_mongodb_external_auth(snapshot.auth_mechanism):
            kwargs["authSource"] = "$external"
        else:
            kwargs["authSource"] = snapshot.auth_source
        return kwargs

    def _initialize_candidate_generation(
        self,
        client: MongoClient[dict[str, Any]],
        database_name: str,
        collection_names: tuple[str, str, str],
        marker_options: Mapping[str, Any],
    ) -> _MongoDBGeneration:
        """Build, claim, and index an unpublished graph without lifecycle state."""
        database = client[database_name]
        queue_name, set_name, storage_name = collection_names
        collections = (
            database[queue_name],
            database[set_name],
            database[storage_name],
        )
        self._claim_collection_domains(marker_options, collections)
        self._create_indexes(collections)
        return _MongoDBGeneration(client, database, *collections)

    def _initialize_collections(
        self,
        database: str,
        collection_names: tuple[str, str, str],
        marker_options: Mapping[str, Any] | None = None,
    ) -> None:
        """Initialize mirrors through the same out-of-lock candidate path."""
        with self._connection_lock:
            client = self._client
        if client is None:
            msg = "MongoDB client not initialized"
            raise BackendConnectionError(msg, backend_type="mongodb")
        if marker_options is None:
            _, w_timeout_ms = self._validated_write_concern()
            marker_options = self._marker_collection_options(
                self.config.mode,
                journal=self.config.journal,
                w_timeout_ms=w_timeout_ms,
            )
        generation = self._initialize_candidate_generation(
            client, database, collection_names, marker_options
        )
        with self._connection_lock:
            if self._client is not client:
                raise BackendConnectionError(
                    "MongoDB client changed during collection initialization.",
                    backend_type="mongodb",
                )
            self._generation = generation
            self._db = generation.database
            self._queue_collection = generation.queue_collection
            self._set_collection = generation.set_collection
            self._storage_collection = generation.storage_collection

    def _claim_collection_domains(
        self,
        marker_options: Mapping[str, Any],
        collections: tuple[
            Collection[dict[str, Any]],
            Collection[dict[str, Any]],
            Collection[dict[str, Any]],
        ]
        | None = None,
    ) -> None:
        """Claim each physical collection for exactly one capability domain."""
        if collections is None:
            with self._connection_lock:
                queue_collection = self._queue_collection
                set_collection = self._set_collection
                storage_collection = self._storage_collection
            if (
                queue_collection is None
                or set_collection is None
                or storage_collection is None
            ):
                msg = "Collections not initialized: cannot claim capability domains"
                raise BackendConnectionError(msg, backend_type="mongodb")
            collections = (queue_collection, set_collection, storage_collection)
        claims = (
            (collections[0], "queue"),
            (collections[1], "set"),
            (collections[2], "storage"),
        )
        for collection, domain in claims:
            marker_collection = collection.with_options(**marker_options)
            self._claim_collection_domain(marker_collection, domain)

    @staticmethod
    def _marker_collection_options(
        mode: MongoDBMode,
        *,
        journal: bool | None,
        w_timeout_ms: int | None,
    ) -> dict[str, Any]:
        """Build an isolated durability policy for capability-domain markers."""
        options: dict[str, Any] = {"read_preference": ReadPreference.PRIMARY}
        if mode == MongoDBMode.STANDALONE:
            return options

        write_concern_kwargs: dict[str, Any] = {"w": "majority"}
        if journal is not None:
            write_concern_kwargs["j"] = journal
        if w_timeout_ms is not None:
            write_concern_kwargs["wtimeout"] = w_timeout_ms
        options["read_concern"] = ReadConcern("majority")
        options["write_concern"] = WriteConcern(**write_concern_kwargs)
        return options

    @staticmethod
    def _claim_collection_domain(
        collection: Collection[dict[str, Any]],
        domain: str,
    ) -> None:
        """Atomically install or confirm one collection's domain marker."""
        exists, existing_domain = MongoDBBackend._read_collection_domain_marker(
            collection
        )
        if exists:
            MongoDBBackend._require_matching_collection_domain(existing_domain, domain)
            return

        marker = {
            "_id": _CAPABILITY_DOMAIN_MARKER_ID,
            # Domain-dependent data is deliberately below an array boundary. A
            # sharded collection cannot use a multikey index as its shard-key index,
            # so a valid shard key either sees identical fixed/missing values for all
            # contenders (routing them together) or rejects this insert fail-closed.
            # This preserves the fixed-_id mutex even when _id is not the shard key.
            _CAPABILITY_DOMAIN_MARKER_FIELD: [{"domain": domain}],
        }
        try:
            collection.insert_one(marker)
        except DuplicateKeyError as conflict:
            exists, existing_domain = MongoDBBackend._read_collection_domain_marker(
                collection
            )
            if not exists:
                raise BackendConnectionError(
                    "Failed to install the MongoDB capability-domain marker.",
                    backend_type="mongodb",
                ) from conflict
            MongoDBBackend._require_matching_collection_domain(existing_domain, domain)

    @staticmethod
    def _read_collection_domain_marker(
        collection: Collection[dict[str, Any]],
    ) -> tuple[bool, object]:
        """Read at most two markers so a poisoned sharded state fails closed."""
        markers = list(
            collection.find(
                {"_id": _CAPABILITY_DOMAIN_MARKER_ID},
                {_CAPABILITY_DOMAIN_MARKER_FIELD: 1},
            ).limit(2)
        )
        if len(markers) > 1:
            raise ConfigurationError(
                "A MongoDB physical collection has conflicting domain markers.",
                setting_name="collection_names",
            )
        marker = markers[0] if markers else None
        # A real PyMongo Collection configured by this backend returns ``dict`` or
        # ``None``. Treat a non-mapping test double as inconclusive/absent: the
        # subsequent insert is still authoritative and a real existing marker
        # forces DuplicateKey plus a second primary read before acceptance.
        if marker is None or not _is_mapping_like(marker):
            return False, None
        existing_domain = _mapping_get(
            marker, _CAPABILITY_DOMAIN_MARKER_FIELD, _MISSING
        )
        if existing_domain is _MISSING or existing_domain is _MALFORMED:
            existing_domain = None
        return True, existing_domain

    @staticmethod
    def _require_matching_collection_domain(
        existing_domain: object,
        requested_domain: str,
    ) -> None:
        """Accept only the exact one-element ownership envelope."""
        if (
            type(existing_domain) is list
            and len(existing_domain) == 1
            and type(existing_domain[0]) is dict
            and set(existing_domain[0]) == {"domain"}
            and type(existing_domain[0]["domain"]) is str
            and existing_domain[0]["domain"] == requested_domain
        ):
            return
        raise ConfigurationError(
            (
                "A MongoDB physical collection is already claimed by another or "
                "malformed scrapy-extension capability domain."
            ),
            setting_name="collection_names",
        )

    def _create_indexes(
        self,
        collections: tuple[
            Collection[dict[str, Any]],
            Collection[dict[str, Any]],
            Collection[dict[str, Any]],
        ]
        | None = None,
    ) -> None:
        """Create necessary indexes without holding the lifecycle lock."""
        if collections is None:
            with self._connection_lock:
                queue_collection = self._queue_collection
                set_collection = self._set_collection
                storage_collection = self._storage_collection
            if (
                queue_collection is None
                or set_collection is None
                or storage_collection is None
            ):
                msg = (
                    "Collections not initialized: call _initialize_collections() first"
                )
                raise BackendConnectionError(msg, backend_type="mongodb")
            collections = (queue_collection, set_collection, storage_collection)
        queue_collection, set_collection, storage_collection = collections
        queue_collection.create_index(
            [
                ("queue_name", ASCENDING),
                ("priority", ASCENDING),
                ("created_at", ASCENDING),
            ]
        )
        set_collection.create_index(
            [("set_name", ASCENDING), ("item_hash", ASCENDING)],
            unique=True,
        )
        storage_collection.create_index("key", unique=True)
        storage_collection.create_index("expireAt", expireAfterSeconds=0)

    def _generation_from_mirrors_locked(self) -> _MongoDBGeneration:
        """Build one immutable operation graph from the published mirrors."""
        client = self._client
        database = self._db
        queue_collection = self._queue_collection
        set_collection = self._set_collection
        storage_collection = self._storage_collection
        if (
            queue_collection is None
            or set_collection is None
            or storage_collection is None
        ):
            raise BackendConnectionError(
                "Not connected: call connect() first", backend_type="mongodb"
            )
        return _MongoDBGeneration(
            client,
            database,
            queue_collection,
            set_collection,
            storage_collection,
        )

    def _assert_connected(self) -> None:
        """Verify all operation collections are initialized."""
        if (
            self._queue_collection is None
            or self._set_collection is None
            or self._storage_collection is None
        ):
            raise BackendConnectionError(
                "Not connected: call connect() first", backend_type="mongodb"
            )

    def _current_generation_locked(self) -> _MongoDBGeneration:
        """Pin the current graph, including legacy private mirror injection."""
        generation = self._generation_from_mirrors_locked()
        self._generation = generation
        return generation

    @contextlib.contextmanager
    def _lease_generation(
        self, operation: str
    ) -> Generator[_MongoDBGeneration, None, None]:
        """Admit an operation to one pinned graph until its final SDK call exits."""
        token = object()
        previous_depth = int(getattr(self._lease_local, "depth", 0))
        try:
            with self._generation_condition:
                if self._disconnecting:
                    raise BackendConnectionError(
                        f"Cannot {operation} while MongoDB is disconnecting.",
                        backend_type="mongodb",
                    )
                self._assert_connected()
                generation = self._current_generation_locked()
                self._lease_tokens.add(token)
            self._lease_local.depth = previous_depth + 1
            yield generation
        finally:
            try:
                _release_lease_token(
                    self._generation_condition,
                    self._lease_tokens,
                    token,
                )
            finally:
                self._lease_local.depth = previous_depth

    @contextlib.contextmanager
    def _lease_existing_client(
        self,
    ) -> Generator[MongoClient[dict[str, Any]] | None, None, None]:
        """Lease the current client for a health check without connecting."""
        token = object()
        previous_depth = int(getattr(self._lease_local, "depth", 0))
        client: MongoClient[dict[str, Any]] | None = None
        try:
            with self._generation_condition:
                client = None if self._disconnecting else self._client
                if client is not None:
                    self._lease_tokens.add(token)
            if client is not None:
                self._lease_local.depth = previous_depth + 1
            yield client
        finally:
            try:
                if client is not None:
                    _release_lease_token(
                        self._generation_condition,
                        self._lease_tokens,
                        token,
                    )
            finally:
                if client is not None:
                    self._lease_local.depth = previous_depth

    def disconnect(self) -> None:
        """Reject admission, drain operations, detach, then close the client."""
        current_thread = threading.get_ident()
        if int(getattr(self._lease_local, "depth", 0)):
            raise BackendConnectionError(
                "Cannot disconnect MongoDB re-entrantly from an active operation.",
                backend_type="mongodb",
            )

        client: MongoClient[dict[str, Any]] | None = None
        close_failed = False
        pending_interrupt: BaseException | None = None
        owns_barrier = False
        try:
            with self._generation_condition:
                while self._disconnecting or self._connecting:
                    if self._disconnect_owner == current_thread:
                        raise BackendConnectionError(
                            "Cannot disconnect MongoDB re-entrantly.",
                            backend_type="mongodb",
                        )
                    if self._connect_owner == current_thread:
                        raise BackendConnectionError(
                            "Cannot disconnect MongoDB re-entrantly during connect.",
                            backend_type="mongodb",
                        )
                    self._generation_condition.wait()
                owns_barrier = True
                self._disconnect_owner = current_thread
                self._disconnecting = True
                while self._active_leases:
                    try:
                        self._generation_condition.wait()
                    except BaseException as error:
                        if pending_interrupt is None:
                            pending_interrupt = error
                generation = self._generation
                if generation is not None and generation.client is not None:
                    client = generation.client
                else:
                    client = self._client
                self._generation = None
                self._client = None
                self._db = None
                self._queue_collection = None
                self._set_collection = None
                self._storage_collection = None

            if client is not None:
                try:
                    client.close()
                except Exception:
                    close_failed = True
                except BaseException as error:
                    if pending_interrupt is None:
                        pending_interrupt = error
        finally:
            if owns_barrier:

                def clear_barrier() -> None:
                    with self._generation_condition:
                        if self._disconnect_owner == current_thread:
                            self._disconnecting = False
                            self._disconnect_owner = None
                            self._generation_condition.notify_all()

                cleanup_error = _run_bounded_cleanup(clear_barrier)
                if cleanup_error is not None and pending_interrupt is None:
                    pending_interrupt = cleanup_error
        if close_failed:
            self._log_cleanup_diagnostic()
        if pending_interrupt is not None:
            raise pending_interrupt

    @staticmethod
    def _ping_response_succeeded(result: object) -> bool:
        """Return whether a MongoDB ping command response proves liveness."""
        if result is None:
            return False
        result_type = type(result)
        if result_type is bool:
            return result is True
        if _is_mapping_like(result):
            ok = _mapping_get(result, "ok", _MISSING)
            if type(ok) is bool or type(ok) not in (int, float):
                return False
            try:
                return bool(math.isfinite(cast(float, ok)) and ok == 1)
            except Exception:
                return False
        if result_type in (int, float):
            try:
                return math.isfinite(cast(float, result)) and result != 0
            except Exception:
                return False
        return False

    def is_connected(self) -> bool:
        """Check the pinned current generation without racing client close."""
        with self._lease_existing_client() as client:
            if client is None:
                return False
            try:
                return self._ping_response_succeeded(client.admin.command("ping"))
            except Exception:
                return False

    def ping(self) -> bool:
        """Check MongoDB health.

        Returns:
            True if MongoDB responds to ping.
        """
        return self.is_connected()

    @property
    def backend_type(self) -> BackendType:
        """Return backend type.

        Returns:
            BackendType.MONGODB
        """
        return BackendType.MONGODB

    # QueueBackend implementation
    @queue_operation_error_boundary(
        "push",
        _MONGODB_QUEUE_PUSH_ERROR,
        validator=_validate_queue_push_arguments,
        handled_exception_types=(QueueError, BackendConnectionError),
    )
    def push(self, queue_name: str, item: bytes, priority: float = 0.0) -> None:
        """Push item to priority queue.

        Args:
            queue_name: Name of the queue.
            item: Item to push (bytes).
            priority: Priority value (higher = more urgent).

        Raises:
            TypeError: If item is not bytes.
            ValueError: If queue_name or priority is invalid.
            QueueError: If the push operation fails.
        """
        _validate_key_name(queue_name, "queue_name")
        doc = {
            "queue_name": queue_name,
            "item": item,
            "priority": -priority,  # Ascending sort returns higher priorities first.
            "created_at": datetime.now(tz=UTC),
        }
        try:
            with self._lease_generation("push") as generation:
                generation.queue_collection.insert_one(doc)
        except (PyMongoError, BSONError, OverflowError) as e:
            # The public boundary rebuilds this after the document and encoder
            # traceback have unwound, retaining only its static operation metadata.
            raise QueueError(_MONGODB_QUEUE_PUSH_ERROR, operation="push") from e

    @queue_operation_error_boundary(
        "pop",
        _MONGODB_QUEUE_POP_ERROR,
        validator=_validate_pop_arguments,
        handled_exception_types=(QueueError, BackendConnectionError),
    )
    def pop(self, queue_name: str, timeout: float = 0.0) -> bytes | None:
        """Atomically remove one eligible item in priority order.

        Args:
            queue_name: Exact, case-sensitive name of the queue.
            timeout: Validated for compatibility; never waits for arrivals.

        Returns:
            The popped bytes, or None if no eligible document matched.

        Raises:
            QueueError: If the pop operation fails.
            ValueError: If the queue name or timeout is invalid.
        """
        _validate_key_name(queue_name, "queue_name")
        try:
            # Select and delete in one command. Only decode the validated fields:
            # even an unrelated legacy timestamp can exceed Python's date range.
            with self._lease_generation("pop") as generation:
                result = generation.queue_collection.find_one_and_delete(
                    _active_queue_filter(queue_name),
                    sort=[("priority", ASCENDING), ("created_at", ASCENDING)],
                    collation=_IDENTIFIER_COLLATION,
                    projection={
                        "_id": 0,
                        "queue_name": 1,
                        "item": 1,
                        "priority": 1,
                        "created_at": 1,
                    },
                )
                if result is None:
                    return None
                if not _is_valid_queue_result(result, queue_name):
                    # A conforming server cannot return a non-matching document. Treat
                    # a driver/plugin contract violation as a static backend failure
                    # rather than indexing malformed data or exposing its diagnostics.
                    raise QueueError(
                        "MongoDB returned a malformed queue record.", operation="pop"
                    )
                payload = _coerce_bytes_like(_mapping_get(result, "item"))
                if payload is None:
                    raise QueueError(
                        "MongoDB returned a malformed queue record.", operation="pop"
                    )
                return payload
        except (PyMongoError, BSONError) as e:
            msg = "MongoDB atomic queue pop failed."
            raise QueueError(msg, operation="pop") from e

    @queue_operation_error_boundary(
        "pop",
        _MONGODB_QUEUE_POP_ERROR,
        validator=_validate_pop_arguments,
        handled_exception_types=(QueueError, BackendConnectionError),
    )
    def pop_with_ack(
        self, queue_name: str, timeout: float = 0.0
    ) -> tuple[bytes | None, None]:
        """Pop atomically without retaining the base-class operation frame."""
        return (self.pop(queue_name, timeout), None)

    @queue_operation_error_boundary(
        "queue_len",
        _MONGODB_QUEUE_LENGTH_ERROR,
        validator=_validate_queue_name_argument,
        handled_exception_types=(QueueError, BackendConnectionError),
    )
    def queue_len(self, queue_name: str) -> int:
        """Count eligible documents, stopping at 100,000 matches.

        The cap limits matches, not the number of documents examined. A result
        at the cap is a lower bound. Records skipped by pop are not counted.

        Args:
            queue_name: Name of the queue.

        Returns:
            Number of items in the queue (capped at 100000).

        Raises:
            QueueError: If the count request fails.
        """
        _validate_key_name(queue_name, "queue_name")
        try:
            with self._lease_generation("read queue length") as generation:
                result = generation.queue_collection.count_documents(
                    _active_queue_filter(queue_name),
                    limit=_COUNT_LIMIT,
                    collation=_IDENTIFIER_COLLATION,
                )
                if type(result) is not int or result < 0:
                    raise QueueError(_MONGODB_QUEUE_LENGTH_ERROR, operation="queue_len")
                return result
        except PyMongoError as e:
            msg = f"Failed to get queue length for {queue_name}: {e}"
            raise QueueError(msg, queue_name=queue_name, operation="queue_len") from e

    @queue_operation_error_boundary(
        "clear_queue",
        _MONGODB_QUEUE_CLEAR_ERROR,
        validator=_validate_queue_name_argument,
        handled_exception_types=(QueueError, BackendConnectionError),
    )
    def clear_queue(self, queue_name: str) -> None:
        """Delete even ineligible records with this exact scalar queue name.

        Args:
            queue_name: Name of the queue.

        Raises:
            ValueError: If queue_name contains invalid characters.
            QueueError: If the delete request fails.
        """
        _validate_key_name(queue_name, "queue_name")
        try:
            with self._lease_generation("clear queue") as generation:
                generation.queue_collection.delete_many(
                    _queue_owner_filter(queue_name), collation=_IDENTIFIER_COLLATION
                )
        except PyMongoError as e:
            msg = f"Failed to clear queue {queue_name}: {e}"
            raise QueueError(msg, queue_name=queue_name, operation="clear_queue") from e

    # SetBackend implementation
    @set_operation_error_boundary(
        _MONGODB_SET_ADD_ERROR,
        "mongodb",
        validator=_validate_set_name_argument,
    )
    def add(self, set_name: str, item: bytes) -> bool:
        """Add item to set.

        Args:
            set_name: Name of the set.
            item: Item to add (bytes).

        Returns:
            True if added, False if the primary confirms the exact member.

        Raises:
            ValueError: If set_name contains invalid characters.
            BackendConnectionError: If the insert fails or a conflict cannot be confirmed.
        """
        _validate_key_name(set_name, "set_name")
        item_hash = _hash_item(item)
        doc = {
            "set_name": set_name,
            "item_hash": item_hash,
            "item": item,
            "created_at": datetime.now(tz=UTC),
        }
        try:
            with self._lease_generation("add to set") as generation:
                collection = generation.set_collection
                try:
                    collection.insert_one(doc)
                except DuplicateKeyError:
                    pass
                else:
                    return True

                # Any unique index can reject an insert. Do not suppress a
                # request unless the primary confirms this exact member.
                primary = collection.with_options(
                    read_preference=ReadPreference.PRIMARY
                )
                if not _has_set_member(primary, set_name, item_hash):
                    raise BackendConnectionError(
                        _MONGODB_SET_ADD_ERROR, backend_type="mongodb"
                    )
                return False
        except (PyMongoError, BSONError) as e:
            raise BackendConnectionError(
                _MONGODB_SET_ADD_ERROR, backend_type="mongodb"
            ) from e

    @set_operation_error_boundary(
        _MONGODB_SET_REMOVE_ERROR,
        "mongodb",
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
        _validate_key_name(set_name, "set_name")
        try:
            with self._lease_generation("remove from set") as generation:
                result = generation.set_collection.delete_one(
                    _set_member_filter(set_name, _hash_item(item)),
                    collation=_IDENTIFIER_COLLATION,
                )
                deleted = _deleted_one_result(result)
        except PyMongoError as e:
            raise BackendConnectionError(
                f"MongoDB set remove failed for {set_name!r}: {e}",
                backend_type="mongodb",
            ) from e
        if deleted is None:
            raise BackendConnectionError(
                _MONGODB_SET_REMOVE_ERROR, backend_type="mongodb"
            )
        return deleted

    @set_operation_error_boundary(
        _MONGODB_SET_CONTAINS_ERROR,
        "mongodb",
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
        _validate_key_name(set_name, "set_name")
        try:
            with self._lease_generation("check set membership") as generation:
                return _has_set_member(
                    generation.set_collection, set_name, _hash_item(item)
                )
        except (PyMongoError, BSONError) as e:
            raise BackendConnectionError(
                _MONGODB_SET_CONTAINS_ERROR, backend_type="mongodb"
            ) from e

    @set_operation_error_boundary(
        _MONGODB_SET_LENGTH_ERROR,
        "mongodb",
        validator=_validate_set_name_argument,
    )
    def set_len(self, set_name: str) -> int:
        """Count scalar string fingerprints for this exact set name.

        At 100,000 matches the result is a lower bound. The cap does not
        bound the number of documents examined.
        """
        _validate_key_name(set_name, "set_name")
        try:
            with self._lease_generation("read set length") as generation:
                result = generation.set_collection.count_documents(
                    {
                        "set_name": _exact_string(set_name),
                        "item_hash": _scalar_type("string"),
                    },
                    limit=_COUNT_LIMIT,
                    collation=_IDENTIFIER_COLLATION,
                )
                if type(result) is not int or result < 0:
                    raise BackendConnectionError(
                        _MONGODB_SET_LENGTH_ERROR, backend_type="mongodb"
                    )
                return result
        except PyMongoError as e:
            raise BackendConnectionError(
                f"MongoDB set length failed for {set_name!r}: {e}",
                backend_type="mongodb",
            ) from e

    @set_operation_error_boundary(
        _MONGODB_SET_CLEAR_ERROR,
        "mongodb",
        validator=_validate_set_name_argument,
    )
    def clear_set(self, set_name: str) -> None:
        """Clear all items from set.

        Args:
            set_name: Name of the set.

        Raises:
            ValueError: If set_name contains invalid characters.
            BackendConnectionError: If not connected, or if the delete fails at the
                MongoDB layer (parity with add R-dupe-1 #38 + redis clear_set #71).
        """
        _validate_key_name(set_name, "set_name")
        try:
            with self._lease_generation("clear set") as generation:
                generation.set_collection.delete_many(
                    {"set_name": _exact_string(set_name)},
                    collation=_IDENTIFIER_COLLATION,
                )
        except PyMongoError as e:
            # R-rclears-mongo: wrap operational PyMongoError (parity with add
            # R-dupe-1 #38 + redis clear_set #71) so BackendDupeFilter's
            # graceful-degradation arm can fire; a raw leak crashes callers
            # expecting BackendError.
            raise BackendConnectionError(
                f"MongoDB set clear failed for {set_name!r}: {e}",
                backend_type="mongodb",
            ) from e

    # StorageBackend implementation
    @storage_operation_error_boundary(
        "store",
        _MONGODB_STORAGE_STORE_ERROR,
        "mongodb",
        validator=_validate_store_arguments,
    )
    def store(self, key: str, data: bytes, ttl: int | None = None) -> None:
        """Store data with key.

        Args:
            key: Storage key.
            data: Data to store (bytes).
            ttl: Optional time-to-live in seconds.

        Raises:
            BackendConnectionError: If not connected.
            ValueError: If key contains invalid characters.
            StorageError: On PyMongoError (was previously unwrapped, leaking
                ``pymongo.errors.PyMongoError`` to callers expecting
                ``except BackendError``).
        """
        _validate_key_name(key, "key")
        _validate_ttl(ttl)
        doc: dict[str, Any] = {
            "key": key,
            "data": data,
        }

        try:
            if ttl is not None:
                doc["expireAt"] = datetime.now(tz=UTC) + timedelta(seconds=ttl)
            with self._lease_generation("store") as generation:
                generation.storage_collection.replace_one(
                    {"key": _exact_string(key)},
                    doc,
                    upsert=True,
                    collation=_IDENTIFIER_COLLATION,
                )
        except (PyMongoError, BSONError, OverflowError) as e:
            msg = f"Failed to store key {key!r} in MongoDB: {e}"
            raise StorageError(msg, operation="store", key=key) from e

    @staticmethod
    def _remaining_storage_ttl(
        document: dict[str, Any], key: str, operation: str
    ) -> float | None:
        """Return seconds until ``document`` expires, or None without a TTL.

        A persisted ``expireAt`` that is not a date is corrupt storage metadata,
        not the permanent-value sentinel: fail with a typed
        :class:`StorageError` instead of leaking a datetime ``TypeError``.
        """
        raw_expiry = _mapping_get(document, "expireAt", _MISSING)
        if raw_expiry is _MISSING or raw_expiry is None:
            return None
        if raw_expiry is _MALFORMED or type(raw_expiry) is not datetime:
            raise StorageError(
                f"Corrupt MongoDB storage expiry for key {key!r}",
                operation=operation,
                key=key,
            )

        expire_at = raw_expiry
        try:
            # BSON datetimes are UTC, but PyMongo returns them without tzinfo unless
            # the client opts into tz-aware decoding.
            if expire_at.tzinfo is None:
                expire_at = expire_at.replace(tzinfo=UTC)
            return (expire_at - datetime.now(tz=UTC)).total_seconds()
        except Exception:
            raise StorageError(
                f"Corrupt MongoDB storage expiry for key {key!r}",
                operation=operation,
                key=key,
            ) from None

    def _lazy_reap_expired_storage(
        self,
        storage_collection: Collection[dict[str, Any]],
        document: dict[str, Any],
        key: str,
        operation: str,
    ) -> bool:
        """Conditionally reap an expired snapshot on its pinned collection."""
        remaining = self._remaining_storage_ttl(document, key, operation)
        if remaining is None or remaining > 0:
            return False

        reap_failed = False
        try:
            # The read snapshot may be stale: a concurrent store() can replace the
            # same key before this delete runs. Matching the observed expireAt makes
            # the cleanup a CAS, so a fresh replacement is not removed.
            observed_expiry = _mapping_get(document, "expireAt", _MISSING)
            if observed_expiry is _MISSING or observed_expiry is _MALFORMED:
                return True
            storage_collection.delete_one(
                {
                    "key": _exact_string(key),
                    "expireAt": {"$eq": observed_expiry, **_scalar_type("date")},
                },
                collation=_IDENTIFIER_COLLATION,
            )
        except PyMongoError:
            # The expired snapshot is already logically absent and the caught
            # ordinary delete failure is best-effort.  Keep diagnostics from changing
            # that result; direct control exceptions from ``delete_one`` are not
            # caught by this PyMongoError arm.
            reap_failed = True
        if reap_failed:
            # The cleanup handler has completed, so a custom logger cannot read the
            # raw PyMongo failure from ``sys.exc_info()``.
            try:
                logger.warning("Failed to reap expired MongoDB storage key")
            except BaseException:
                pass
        return True

    @storage_operation_error_boundary(
        "retrieve",
        _MONGODB_STORAGE_RETRIEVE_ERROR,
        "mongodb",
        validator=_validate_storage_key_argument,
    )
    def retrieve(self, key: str) -> bytes | None:
        """Retrieve current data by key.

        Args:
            key: Storage key.

        Returns:
            Stored data, or None if not found or expired.

        Raises:
            BackendConnectionError: If not connected.
            StorageError: On PyMongoError (was previously unwrapped).
        """
        _validate_key_name(key, "key")
        try:
            with self._lease_generation("retrieve") as generation:
                storage_collection = generation.storage_collection
                result = storage_collection.find_one(
                    {"key": _exact_string(key)}, collation=_IDENTIFIER_COLLATION
                )
                if result is None:
                    return None
                if not _is_mapping_like(result):
                    raise StorageError(
                        f"Corrupt MongoDB storage document for key {key!r}",
                        operation="retrieve",
                        key=key,
                    )
                if self._lazy_reap_expired_storage(
                    storage_collection, result, key, "retrieve"
                ):
                    return None
                data = _mapping_get(result, "data")
                payload = _coerce_bytes_like(data)
                if payload is None:
                    raise StorageError(
                        f"Corrupt MongoDB storage document for key {key!r}",
                        operation="retrieve",
                        key=key,
                    )
                return payload
        except PyMongoError as e:
            msg = f"Failed to retrieve key {key!r} from MongoDB: {e}"
            raise StorageError(msg, operation="retrieve", key=key) from e

    @storage_operation_error_boundary(
        "delete",
        _MONGODB_STORAGE_DELETE_ERROR,
        "mongodb",
        validator=_validate_storage_key_argument,
    )
    def delete(self, key: str) -> bool:
        """Delete data by key.

        Args:
            key: Storage key.

        Returns:
            True if deleted, False if didn't exist.

        Raises:
            BackendConnectionError: If not connected.
            StorageError: On PyMongoError (was previously unwrapped).
        """
        _validate_key_name(key, "key")
        try:
            with self._lease_generation("delete") as generation:
                result = generation.storage_collection.delete_one(
                    {"key": _exact_string(key)}, collation=_IDENTIFIER_COLLATION
                )
                deleted = _deleted_one_result(result)
        except PyMongoError as e:
            msg = f"Failed to delete key {key!r} in MongoDB: {e}"
            raise StorageError(msg, operation="delete", key=key) from e
        if deleted is None:
            raise StorageError(
                _MONGODB_STORAGE_DELETE_ERROR, operation="delete", key=key
            )
        return deleted

    @storage_operation_error_boundary(
        "exists",
        _MONGODB_STORAGE_EXISTS_ERROR,
        "mongodb",
        validator=_validate_storage_key_argument,
    )
    def exists(self, key: str) -> bool:
        """Check if key exists and has not expired.

        Args:
            key: Storage key.

        Returns:
            True if key exists and is current.

        Raises:
            BackendConnectionError: If not connected.
            StorageError: On PyMongoError (was previously unwrapped).
        """
        _validate_key_name(key, "key")
        try:
            with self._lease_generation("check storage existence") as generation:
                storage_collection = generation.storage_collection
                result = storage_collection.find_one(
                    {"key": _exact_string(key)},
                    {"_id": 1, "expireAt": 1},
                    collation=_IDENTIFIER_COLLATION,
                )
                if result is None:
                    return False
                if not _is_mapping_like(result):
                    raise StorageError(
                        f"Corrupt MongoDB storage document for key {key!r}",
                        operation="exists",
                        key=key,
                    )
                if self._lazy_reap_expired_storage(
                    storage_collection, result, key, "exists"
                ):
                    return False
                return True
        except PyMongoError as e:
            msg = f"Failed to check existence of key {key!r} in MongoDB: {e}"
            raise StorageError(msg, operation="exists", key=key) from e

    @storage_operation_error_boundary(
        "ttl",
        _MONGODB_STORAGE_TTL_ERROR,
        "mongodb",
        validator=_validate_storage_key_argument,
    )
    def ttl(self, key: str) -> int | None:
        """Get remaining time-to-live.

        Args:
            key: Storage key.

        Returns:
            Non-negative seconds remaining, or None if absent, permanent, or expired.

        Raises:
            BackendConnectionError: If not connected.
            StorageError: On PyMongoError (was previously unwrapped).
        """
        _validate_key_name(key, "key")
        try:
            with self._lease_generation("read storage TTL") as generation:
                storage_collection = generation.storage_collection
                result = storage_collection.find_one(
                    {"key": _exact_string(key)},
                    {"expireAt": 1},
                    collation=_IDENTIFIER_COLLATION,
                )
                if result is None:
                    return None
                if not _is_mapping_like(result):
                    raise StorageError(
                        f"Corrupt MongoDB storage document for key {key!r}",
                        operation="ttl",
                        key=key,
                    )
                remaining = self._remaining_storage_ttl(result, key, "ttl")
                if remaining is None:
                    return None
                if remaining <= 0:
                    self._lazy_reap_expired_storage(
                        storage_collection, result, key, "ttl"
                    )
                    return None
                return max(0, int(remaining))
        except PyMongoError as e:
            msg = f"Failed to read TTL of key {key!r} in MongoDB: {e}"
            raise StorageError(msg, operation="ttl", key=key) from e

    @storage_operation_error_boundary(
        "clear_storage",
        _MONGODB_STORAGE_CLEAR_ERROR,
        "mongodb",
        validator=_validate_storage_prefix_argument,
    )
    def clear_storage(self, prefix: str | None = None) -> None:
        """Clear all stored data, optionally filtered by prefix.

        Args:
            prefix: If provided, only clear keys starting with this prefix.
                   If None, clear all storage data.

        Raises:
            BackendConnectionError: If not connected.
            StorageError: On PyMongoError (was previously unwrapped).
        """
        if prefix is not None:
            _validate_key_name(prefix, "prefix")
        try:
            with self._lease_generation("clear storage") as generation:
                storage_collection = generation.storage_collection
                if prefix:
                    pattern = re.escape(prefix)
                    storage_collection.delete_many(
                        {"key": {"$regex": f"^{pattern}", **_scalar_type("string")}},
                        collation=_IDENTIFIER_COLLATION,
                    )
                else:
                    storage_collection.delete_many(
                        {"_id": {"$ne": _CAPABILITY_DOMAIN_MARKER_ID}}
                    )
        except PyMongoError as e:
            if prefix:
                msg = f"Failed to clear MongoDB storage (prefix={prefix!r}): {e}"
            else:
                msg = f"Failed to clear MongoDB storage: {e}"
            raise StorageError(msg, operation="clear_storage", key=None) from e
