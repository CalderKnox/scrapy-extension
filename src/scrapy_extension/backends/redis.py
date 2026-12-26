"""Redis backend implementation with multimode support.

This module provides a Redis-based implementation of the backend interfaces
for distributed crawling, supporting multiple deployment modes:
- Standalone: Single Redis instance
- Master-Slave: Deprecated primary-only compatibility alias
- Sentinel: High availability with automatic failover
- Cluster: Redis Cluster with automatic sharding
"""

from __future__ import annotations

import contextlib
import logging
import threading
import time
import uuid
import warnings
from collections.abc import Generator
from dataclasses import dataclass, field
from typing import Any, cast

from pydantic import TypeAdapter, ValidationError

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
from scrapy_extension.backends._redaction import _redact
from scrapy_extension.backends._untrusted import raw_bytes as _raw_bytes
from scrapy_extension.core._pop_budget import _PopBudget
from scrapy_extension.core.types import normalize_pop_timeout as _normalize_pop_timeout
from scrapy_extension.core.types import validate_key_name as _validate_key_name

try:
    from redis import Redis
    from redis.backoff import NoBackoff
    from redis.cluster import ClusterNode, RedisCluster
    from redis.exceptions import (
        ChildDeadlockedError,
        RedisClusterException,
        RedisError,
    )
    from redis.exceptions import TimeoutError as RedisTimeoutError
    from redis.retry import Retry
    from redis.sentinel import Sentinel
except ImportError as e:
    if not _is_missing_optional_dependency(e, "redis"):
        raise
    raise ImportError(
        f"Redis backend requires 'redis'. {_optional_dependency_install_hint('redis')}"
    ) from e

from scrapy_extension.backends._close import close_handles
from scrapy_extension.backends._json_codec import secret_value
from scrapy_extension.backends.base import (
    Backend,
    BackendType,
    QueueBackend,
    SetBackend,
    StorageBackend,
    _validate_binary_payload,
    _validate_priority,
    _validate_ttl,
)
from scrapy_extension.exceptions import (
    BackendConnectionError,
    ConfigurationError,
    QueueError,
    StorageError,
    backend_connection_error_boundary,
    configuration_error_boundary,
    queue_operation_error_boundary,
    set_operation_error_boundary,
    storage_operation_error_boundary,
)
from scrapy_extension.settings import RedisMode
from scrapy_extension.settings.redis import (
    RedisSettings,
    format_redis_endpoint,
    parse_redis_endpoint,
)

logger = logging.getLogger(__name__)

_REDIS_CONFIGURATION_SETTING_NAMES: frozenset[str] = frozenset(
    RedisSettings.model_fields
)
_REDIS_SAFE_CONFIGURATION_MESSAGES: frozenset[str] = frozenset(
    {"Unsupported Redis mode."}
)
_REDIS_SAFE_CONNECTION_MESSAGES: frozenset[str] = frozenset(
    {f"Failed to connect to Redis ({mode.value})" for mode in RedisMode}
    | {
        "Cannot connect to Redis re-entrantly while building a candidate.",
        "Cannot connect to Redis re-entrantly during disconnect.",
    }
)
_ORPHAN_LIMIT_MESSAGE = (
    "Redis queue orphan cleanup limit reached with members remaining."
)
_REDIS_SAFE_QUEUE_MESSAGES: frozenset[str] = frozenset(
    {
        _ORPHAN_LIMIT_MESSAGE,
        "Redis queue push failed.",
        "Redis queue pop failed.",
        "Redis disconnected while waiting to pop from a queue.",
        "Malformed Redis pop response.",
        "Redis pop payload has an invalid type.",
        "Redis pop reported structural corruption.",
        "Redis queue length read failed.",
        "Redis queue clear failed.",
    }
)
_REDIS_SAFE_STORAGE_MESSAGES: frozenset[str] = frozenset(
    {
        "Redis rejected a storage write.",
        "Redis storage read returned an invalid response type.",
    }
)
_REDIS_DIRECT_OPERATION_NAMES: frozenset[str] = frozenset(
    {
        "add to a set",
        "remove from a set",
        "check set membership",
        "read a set length",
        "clear a set",
        "store a value",
        "retrieve a value",
        "delete a value",
        "check value existence",
        "read a value TTL",
        "clear storage",
    }
)
_REDIS_SAFE_DIRECT_OPERATION_CONNECTION_MESSAGES: frozenset[str] = frozenset(
    _REDIS_SAFE_CONNECTION_MESSAGES
    | {"Cannot disconnect Redis re-entrantly from an active operation."}
    | {
        f"Cannot {operation} while Redis is disconnecting."
        for operation in _REDIS_DIRECT_OPERATION_NAMES
    }
    | {
        f"Redis connection changed while starting {operation}."
        for operation in _REDIS_DIRECT_OPERATION_NAMES
    }
)

_REDIS_FIELD_ADAPTERS: dict[str, TypeAdapter[Any]] = {
    name: TypeAdapter(field.rebuild_annotation())
    for name, field in RedisSettings.model_fields.items()
    if name != "masters"
}

_BLOCKING_POP_POLL_INTERVAL = 0.05
_SENTINEL_CONTROL_RETRIES = 1
_REDIS_EFFECTIVELY_UNBOUNDED_CONNECTIONS = 2**31
_REDIS_OPERATION_ERRORS = (
    RedisError,
    RedisClusterException,
    ChildDeadlockedError,
    OSError,
    OverflowError,
    TypeError,
    ValueError,
)


def _is_falsey_exact_builtin(value: object) -> bool:
    """Return whether ``value`` is an empty/zero reply of an exact builtin type.

    Driver replies are untrusted.  Inspecting only exact built-in types avoids
    invoking ``__bool__``/``__len__`` overrides on hostile result wrappers.
    """
    value_type = type(value)
    if value_type is int or value_type is float or value_type is complex:
        return value == 0
    if value_type in (
        str,
        bytes,
        bytearray,
        memoryview,
        list,
        tuple,
        dict,
        set,
        frozenset,
    ):
        return len(cast(Any, value)) == 0
    return False


_POP_LUA = """
-- Bound work on the shard even if the entire payload hash is missing.
local empty_status = 0
for attempt = 1, 16 do
  local popped = redis.call('ZPOPMIN', KEYS[1])
  if #popped == 0 then return {empty_status, false} end
  local member, score = popped[1], popped[2]
  local payload = redis.pcall('HGET', KEYS[2], member)
  if payload ~= false then
    if type(payload) == 'string' and redis.pcall('HDEL', KEYS[2], member) == 1 then
      return {1, payload}
    end
    -- A command error is not a missing field. Restore the original priority.
    redis.pcall('ZADD', KEYS[1], score, member)
    return {3, false}
  end
  empty_status = 2
end
-- Do not remove the next member merely to find out if the queue is empty.
if redis.call('ZCARD', KEYS[1]) == 0 then return {2, false} end
return {4, false}
"""

_PUSH_LUA = """
local counter = redis.call('INCR', KEYS[3])
local member = string.format('%020d:%s', counter, ARGV[1])
local added = redis.pcall('ZADD', KEYS[1], ARGV[2], member)
if type(added) == 'table' and added.err then
  redis.pcall('DECR', KEYS[3])
  return redis.error_reply(added.err)
end
local stored = redis.pcall('HSET', KEYS[2], member, ARGV[3])
if type(stored) == 'table' and stored.err then
  redis.pcall('ZREM', KEYS[1], member)
  redis.pcall('DECR', KEYS[3])
  return redis.error_reply(stored.err)
end
return member
"""


def _validate_queue_name_argument(
    _backend: object,
    queue_name: str,
    *_args: Any,
    **_kwargs: Any,
) -> None:
    """Validate one public Redis queue name before I/O can begin."""
    _validate_key_name(queue_name, "queue_name")


def _validate_queue_push_arguments(
    _backend: object,
    queue_name: str,
    item: bytes,
    priority: float = 0.0,
) -> None:
    """Validate queue push inputs before the queue error boundary and I/O."""
    _validate_key_name(queue_name, "queue_name")
    _validate_priority(priority)
    _validate_binary_payload(item, "item")


def _validate_pop_arguments(
    _backend: object,
    queue_name: str,
    timeout: float = 0.0,
    *_args: Any,
    **_kwargs: Any,
) -> None:
    """Preserve queue-name and finite timeout validation outside redaction."""
    _validate_key_name(queue_name, "queue_name")
    _normalize_pop_timeout(timeout)


def _validate_set_name_argument(
    _backend: object,
    set_name: str,
    *_args: Any,
    **_kwargs: Any,
) -> None:
    """Validate one public Redis set name before I/O can begin."""
    _validate_key_name(set_name, "set_name")


def _validate_set_item_arguments(
    _backend: object,
    set_name: str,
    item: bytes,
    *_args: Any,
    **_kwargs: Any,
) -> None:
    """Validate a Redis set member before it can be encoded or queried."""
    _validate_key_name(set_name, "set_name")
    _validate_binary_payload(item, "item")


def _validate_store_arguments(
    _backend: object,
    key: str,
    data: bytes,
    ttl: int | None = None,
    *_args: Any,
    **_kwargs: Any,
) -> None:
    """Validate Redis storage write inputs outside the terminal boundary."""
    _validate_key_name(key, "key")
    _validate_ttl(ttl)
    _validate_binary_payload(data, "data")


def _validate_storage_key_argument(
    _backend: object,
    key: str,
    *_args: Any,
    **_kwargs: Any,
) -> None:
    """Validate one public Redis storage key before I/O can begin."""
    _validate_key_name(key, "key")


def _validate_storage_prefix_argument(
    _backend: object,
    prefix: str | None = None,
    *_args: Any,
    **_kwargs: Any,
) -> None:
    """Validate an optional Redis storage prefix before I/O can begin."""
    if prefix is not None:
        _validate_key_name(prefix, "prefix")


def _delete_keys(client: Redis | RedisCluster, *keys: str | bytes) -> int:
    """Require a possible DEL count; missing or expired keys contribute zero."""
    count = client.delete(*keys)
    if type(count) is not int or not 0 <= count <= len(keys):
        raise ValueError("Invalid Redis deletion count.")
    return count


def _new_no_replay_retry() -> Retry:
    """Return a fresh SDK policy that cleans up failures without replaying."""
    return Retry(backoff=NoBackoff(), retries=0)


def _new_sentinel_control_retry(enabled: bool) -> Retry:
    """Return the timeout-only retry policy for Sentinel control requests."""
    retries = _SENTINEL_CONTROL_RETRIES if enabled else 0
    return Retry(
        backoff=NoBackoff(),
        retries=retries,
        supported_errors=(RedisTimeoutError, TimeoutError),
    )


class _RedisConnectCancelled(Exception):
    """Internal signal for a candidate fenced by lifecycle teardown."""


@dataclass(frozen=True, slots=True)
class _RedisConnectionSnapshot:
    """Validated non-secret values fixed for one Redis generation."""

    mode: RedisMode
    namespace: str
    host: str
    port: int
    db: int
    username: str | None
    socket_timeout: float | None
    socket_connect_timeout: float | None
    max_connections: int
    decode_responses: bool
    sentinel_nodes: tuple[tuple[str, int], ...]
    sentinel_master_name: str
    sentinel_username: str | None
    min_other_sentinels: int
    sentinel_retry_on_timeout: bool
    cluster_nodes: tuple[tuple[str, int], ...]
    cluster_skip_full_coverage_check: bool
    cluster_max_redirects: int
    ssl_enabled: bool
    ssl_cafile: str | None
    ssl_certfile: str | None
    ssl_keyfile: str | None
    ssl_check_hostname: bool


@dataclass(slots=True, eq=False)
class _RedisGeneration:
    """One atomically published Redis client set and immutable snapshot."""

    key: object
    client: Redis | RedisCluster
    master_client: Redis | None
    sentinel: Sentinel | None
    snapshot: _RedisConnectionSnapshot
    accepting: bool = True
    _active_lease_tokens: set[object] = field(default_factory=set)
    retired: threading.Event = field(default_factory=threading.Event)
    # Compiled Lua Script wrappers for this connection (P1-6/F8b): push/pop
    # previously constructed a fresh wrapper per operation. The generation IS
    # the connection identity, so retiring it drops the wrappers (and their
    # client references) with the client — no backend-side retention window.
    # The check-then-assign race is benign: both threads construct a valid
    # Script and one wins.
    scripts: dict[str, Any] = field(default_factory=dict)

    @property
    def can_poll(self) -> bool:
        """Disconnect revokes admission even if notifying waiters is interrupted."""
        return self.accepting and not self.retired.is_set()

    @property
    def active_leases(self) -> int:
        """Return the number of operation leases currently holding this generation."""
        return len(self._active_lease_tokens)


class RedisBackend(Backend, QueueBackend, SetBackend, StorageBackend):
    """Redis backend implementation with multimode support.

    Implements all backend interfaces using Redis data structures:
    - Queue: Redis Sorted Sets (atomic Lua scripts: ZADD push, ZPOPMIN pop)
    - Set: Redis Sets (SADD/SREM/SISMEMBER/SCARD/DEL)
    - Storage: Redis Strings with TTL (SET/GET/DEL/EXISTS/TTL)

    Logical names are mapped into disjoint physical domains below the configured
    namespace. For example, logical name ``crawl`` maps to separate
    ``<namespace>:queue:*``, ``<namespace>:set:crawl``, and
    ``<namespace>:storage:crawl`` keys. This prevents Redis WRONGTYPE failures
    and cross-interface deletion when one backend instance serves all roles.

    Supports standalone, Sentinel, and Cluster deployment modes. The historical
    master-slave spelling is a deprecated primary-only compatibility alias.

    Attributes:
        config: RedisSettings instance with connection parameters.
        _client: The Redis client instance (None until connected).
        _master_client: Compatibility reference to the primary/Sentinel master.
        _sentinel: Sentinel instance for sentinel mode.
    """

    _push_is_durable = True
    requires_ack = False
    supports_concurrent_ack = True

    def __init__(self, config: RedisSettings) -> None:
        """Initialize Redis backend.

        Args:
            config: Configuration for Redis connection.
        """
        self.config = config
        if "retry_on_timeout" in config.model_fields_set:
            warnings.warn(
                (
                    "RedisSettings.retry_on_timeout / "
                    "SCRAPY_REDIS_RETRY_ON_TIMEOUT is deprecated and ignored; Redis "
                    "data-plane SDK retries are disabled to prevent outcome-ambiguous "
                    "command replay."
                ),
                FutureWarning,
                # Keep attribution on this static library line. Python's default
                # warning renderer prints the attributed source line; pointing at a
                # caller that constructs RedisSettings inline could disclose literals.
                stacklevel=1,
            )
        self._master_slave_warning_emitted = False
        self._connect_lock = threading.Lock()
        self._connect_local = threading.local()
        self._generation_condition = threading.Condition()
        self._lease_local = threading.local()
        self._lifecycle_epoch = 0
        self._disconnecting = False
        self._disconnect_owner: int | None = None
        self._generation: _RedisGeneration | None = None
        # Compatibility/diagnostic mirrors. Internal operations use only the
        # authoritative generation captured by a lease.
        self._client: Redis | RedisCluster | None = None
        self._master_client: Redis | None = None
        self._sentinel: Sentinel | None = None

    @staticmethod
    def _generation_registered_script(generation: _RedisGeneration, source: str) -> Any:
        """Return the generation's compiled ``Script`` for ``source``.

        ``register_script`` only builds the client-side wrapper (the body is
        cached server-side via EVALSHA), but doing it per push/pop puts the
        construction on the hot path. The generation is the connection
        identity, so its ``scripts`` dict scopes the cache exactly: retiring
        the generation drops the wrappers — and their client references —
        with the client. The check-then-assign race is benign: both threads
        construct a valid ``Script`` and one wins.
        """
        script = generation.scripts.get(source)
        if script is None:
            script = RedisBackend._register_script(generation.client, source)
            generation.scripts[source] = script
        return script

    @staticmethod
    def _parse_nodes(
        values: tuple[str, ...], *, setting_name: str
    ) -> tuple[tuple[str, int], ...]:
        """Parse configured ``host:port`` values without exposing raw endpoints."""
        return tuple(
            parse_redis_endpoint(value, setting_name=setting_name, index=index)
            for index, value in enumerate(values)
        )

    @configuration_error_boundary(
        "Redis configuration is invalid.",
        _REDIS_CONFIGURATION_SETTING_NAMES,
        preserve_static_message=True,
        safe_messages=_REDIS_SAFE_CONFIGURATION_MESSAGES,
    )
    def _capture_connection_plan(
        self,
    ) -> tuple[_RedisConnectionSnapshot, Any, Any]:
        """Copy and revalidate every value consumed by one connect attempt."""
        raw_values = self.config.__dict__.copy()
        if raw_values.get("masters") is not None:
            raise ConfigurationError(
                "Redis setting 'masters' is unsupported; use cluster_startup_nodes.",
                setting_name="masters",
            )
        canonical_values: dict[str, Any] = {}
        invalid_setting: str | None = None
        for setting_name, adapter in _REDIS_FIELD_ADAPTERS.items():
            try:
                canonical_values[setting_name] = adapter.validate_python(
                    raw_values.get(setting_name), strict=True
                )
            except ValidationError:
                invalid_setting = setting_name
                break
        if invalid_setting is not None:
            raise ConfigurationError(
                f"Invalid Redis setting '{invalid_setting}'.",
                setting_name=invalid_setting,
            )

        validated: RedisSettings | None = None
        validation_setting: str | None = None
        try:
            validated = RedisSettings.model_validate(canonical_values, strict=True)
        except ConfigurationError as exc:
            validation_setting = exc.setting_name or "redis"
        except ValidationError as exc:
            errors = exc.errors()
            location = errors[0].get("loc", ()) if errors else ()
            validation_setting = str(location[0]) if location else "redis"
        if validation_setting is not None:
            raise ConfigurationError(
                f"Invalid Redis setting '{validation_setting}'.",
                setting_name=validation_setting,
            )
        assert validated is not None

        sentinel_nodes: tuple[tuple[str, int], ...] = ()
        if validated.mode == RedisMode.SENTINEL:
            sentinel_nodes = self._parse_nodes(
                tuple(validated.sentinels), setting_name="sentinels"
            )
        cluster_nodes: tuple[tuple[str, int], ...] = ()
        if validated.mode == RedisMode.CLUSTER:
            configured_nodes = tuple(validated.cluster_startup_nodes)
            if not configured_nodes:
                configured_nodes = (
                    format_redis_endpoint(validated.host, validated.port),
                )
            cluster_nodes = self._parse_nodes(
                configured_nodes, setting_name="cluster_startup_nodes"
            )

        snapshot = _RedisConnectionSnapshot(
            mode=validated.mode,
            namespace=validated.namespace,
            host=validated.host,
            port=validated.port,
            db=validated.db,
            username=validated.username,
            socket_timeout=validated.socket_timeout,
            socket_connect_timeout=validated.socket_connect_timeout,
            max_connections=(
                validated.max_connections
                if validated.max_connections is not None
                else _REDIS_EFFECTIVELY_UNBOUNDED_CONNECTIONS
            ),
            decode_responses=validated.decode_responses,
            sentinel_nodes=sentinel_nodes,
            sentinel_master_name=validated.sentinel_master_name,
            sentinel_username=validated.sentinel_username,
            min_other_sentinels=validated.min_other_sentinels,
            sentinel_retry_on_timeout=validated.sentinel_retry_on_timeout,
            cluster_nodes=cluster_nodes,
            cluster_skip_full_coverage_check=(
                validated.cluster_skip_full_coverage_check
            ),
            cluster_max_redirects=validated.cluster_max_redirects,
            ssl_enabled=validated.ssl_enabled,
            ssl_cafile=validated.ssl_cafile,
            ssl_certfile=validated.ssl_certfile,
            ssl_keyfile=validated.ssl_keyfile,
            ssl_check_hostname=validated.ssl_check_hostname,
        )
        return (
            snapshot,
            _redact(secret_value(validated.password)),
            _redact(secret_value(validated.sentinel_password)),
        )

    def _raise_if_connect_cancelled(self, request_epoch: int) -> None:
        """Stop a stale candidate before its next externally visible SDK step."""
        with self._generation_condition:
            if (
                request_epoch != self._lifecycle_epoch
                or self._disconnecting
                or self._generation is not None
            ):
                raise _RedisConnectCancelled

    def _warn_if_deprecated_mode(self, mode: RedisMode) -> None:
        """Warn once when a validated connection plan actually uses the alias."""
        if mode != RedisMode.MASTER_SLAVE or self._master_slave_warning_emitted:
            return
        warnings.warn(
            (
                "Redis master_slave mode is a deprecated primary-only compatibility "
                "alias; it provides no replica reads, discovery, or failover. Use "
                "standalone for a static primary or Sentinel for high availability."
            ),
            FutureWarning,
            # Static library attribution prevents inline endpoint/credential
            # literals from being rendered as warning source text.
            stacklevel=1,
        )
        self._master_slave_warning_emitted = True

    @staticmethod
    def _base_client_kwargs(
        snapshot: _RedisConnectionSnapshot, password: Any
    ) -> dict[str, Any]:
        """Return shared SDK kwargs for one validated candidate."""
        kwargs: dict[str, Any] = {
            "host": snapshot.host,
            "port": snapshot.port,
            "db": snapshot.db,
            "password": password,
            "username": snapshot.username,
            "socket_timeout": snapshot.socket_timeout,
            "socket_connect_timeout": snapshot.socket_connect_timeout,
            "retry": _new_no_replay_retry(),
            "max_connections": snapshot.max_connections,
            "decode_responses": snapshot.decode_responses,
        }
        kwargs.update(RedisBackend._response_decode_kwargs(snapshot))
        kwargs.update(RedisBackend._tls_client_kwargs(snapshot))
        return kwargs

    @staticmethod
    def _response_decode_kwargs(snapshot: _RedisConnectionSnapshot) -> dict[str, Any]:
        """Make opt-in response decoding lossless for byte-oriented contracts.

        Returned as a generic kwargs bag for ``**`` expansion into SDK factories;
        a concrete value type would be checked against every factory parameter.
        """
        return (
            {"encoding_errors": "surrogateescape"} if snapshot.decode_responses else {}
        )

    @staticmethod
    def _tls_client_kwargs(snapshot: _RedisConnectionSnapshot) -> dict[str, Any]:
        """Return TLS-only SDK kwargs, or no transport kwargs for plaintext."""
        if not snapshot.ssl_enabled:
            return {}
        return {
            "ssl": True,
            "ssl_ca_certs": snapshot.ssl_cafile,
            "ssl_certfile": snapshot.ssl_certfile,
            "ssl_keyfile": snapshot.ssl_keyfile,
            "ssl_cert_reqs": "required",
            "ssl_check_hostname": snapshot.ssl_check_hostname,
        }

    @staticmethod
    def _close_handles(
        client: Redis | RedisCluster | None,
        master_client: Redis | None,
        sentinel: Sentinel | None,
    ) -> None:
        """Best-effort close every distinct data/control-plane resource owner."""
        handles: list[Any] = [client, master_client]
        cleanup_failed = False
        control_error: BaseException | None = None
        if sentinel is not None:
            sentinel_close: object = None
            close_callable = False
            try:
                sentinel_close = getattr(sentinel, "close", None)
                close_callable = callable(sentinel_close)
            except Exception:
                cleanup_failed = True
            except BaseException as error:
                control_error = error
            if close_callable:
                handles.append(sentinel)
            else:
                controls: object = ()
                try:
                    controls = getattr(sentinel, "sentinels", ())
                except Exception:
                    cleanup_failed = True
                except BaseException as error:
                    if control_error is None:
                        control_error = error
                controls_type = type(controls)
                if controls_type is list or controls_type is tuple:
                    try:
                        handles.extend(
                            cast("list[object] | tuple[object, ...]", controls)
                        )
                    except Exception:
                        cleanup_failed = True
                    except BaseException as error:
                        if control_error is None:
                            control_error = error
        unique = {id(handle): handle for handle in handles if handle is not None}
        # P2-5: one shared outcome for driver-close failures — suppressed
        # ordinary errors surface a static diagnostic (redis was the silent
        # contextlib.suppress outlier), and the exact control exception is
        # re-raised after every handle has been attempted.
        failed, close_control_error = close_handles(*unique.values())
        if failed or cleanup_failed:
            try:
                logger.debug("Suppressed redis cleanup error")
            except BaseException:
                pass
        if control_error is None:
            control_error = close_control_error
        if control_error is not None:
            raise control_error

    def _build_and_publish_generation(
        self,
        snapshot: _RedisConnectionSnapshot,
        password: Any,
        sentinel_password: Any,
        request_epoch: int,
    ) -> _RedisGeneration:
        """Build privately, health-check, then atomically publish a candidate."""
        client: Redis | RedisCluster | None = None
        master_client: Redis | None = None
        sentinel: Sentinel | None = None
        published = False
        try:
            self._raise_if_connect_cancelled(request_epoch)
            if snapshot.mode in (RedisMode.STANDALONE, RedisMode.MASTER_SLAVE):
                client = Redis(**self._base_client_kwargs(snapshot, password))
                if snapshot.mode == RedisMode.MASTER_SLAVE:
                    master_client = client
                self._raise_if_connect_cancelled(request_epoch)
            elif snapshot.mode == RedisMode.SENTINEL:
                sentinel_kwargs: dict[str, Any] = {
                    "socket_timeout": snapshot.socket_timeout,
                    "socket_connect_timeout": snapshot.socket_connect_timeout,
                    "retry": _new_sentinel_control_retry(
                        snapshot.sentinel_retry_on_timeout
                    ),
                    "max_connections": snapshot.max_connections,
                }
                sentinel_kwargs.update(self._tls_client_kwargs(snapshot))
                if sentinel_password is not None:
                    sentinel_kwargs["password"] = sentinel_password
                if snapshot.sentinel_username is not None:
                    sentinel_kwargs["username"] = snapshot.sentinel_username
                sentinel = Sentinel(
                    list(snapshot.sentinel_nodes),
                    socket_timeout=snapshot.socket_timeout,
                    socket_connect_timeout=snapshot.socket_connect_timeout,
                    retry=_new_no_replay_retry(),
                    max_connections=snapshot.max_connections,
                    min_other_sentinels=snapshot.min_other_sentinels,
                    sentinel_kwargs=sentinel_kwargs,
                )
                self._raise_if_connect_cancelled(request_epoch)
                master_client = sentinel.master_for(
                    snapshot.sentinel_master_name,
                    db=snapshot.db,
                    password=password,
                    username=snapshot.username,
                    socket_timeout=snapshot.socket_timeout,
                    socket_connect_timeout=snapshot.socket_connect_timeout,
                    retry=_new_no_replay_retry(),
                    max_connections=snapshot.max_connections,
                    decode_responses=snapshot.decode_responses,
                    **self._response_decode_kwargs(snapshot),
                    **self._tls_client_kwargs(snapshot),
                )
                client = master_client
                self._raise_if_connect_cancelled(request_epoch)
            elif snapshot.mode == RedisMode.CLUSTER:
                nodes = [
                    ClusterNode(host=host, port=port)
                    for host, port in snapshot.cluster_nodes
                ]
                cluster_kwargs: dict[str, Any] = {
                    "startup_nodes": nodes,
                    "password": password,
                    "username": snapshot.username,
                    "socket_timeout": snapshot.socket_timeout,
                    "socket_connect_timeout": snapshot.socket_connect_timeout,
                    "retry": _new_no_replay_retry(),
                    "max_connections": snapshot.max_connections,
                    "decode_responses": snapshot.decode_responses,
                    "require_full_coverage": (
                        not snapshot.cluster_skip_full_coverage_check
                    ),
                }
                cluster_kwargs.update(self._response_decode_kwargs(snapshot))
                cluster_kwargs.update(self._tls_client_kwargs(snapshot))
                client = RedisCluster(**cluster_kwargs)
                if not hasattr(client, "RedisClusterRequestTTL"):
                    raise BackendConnectionError(
                        "Installed redis-py lacks the required Cluster redirect control.",
                        backend_type="redis",
                    )
                # redis-py's loop budget includes the initial command attempt. Keep
                # this override instance-local so independent backends cannot affect
                # each other, and do not touch the separate transport Retry policy.
                client.RedisClusterRequestTTL = snapshot.cluster_max_redirects + 1
                self._raise_if_connect_cancelled(request_epoch)
            else:  # pragma: no cover - RedisSettings validation owns this branch
                raise ConfigurationError("Unsupported Redis mode.", setting_name="mode")

            if client is None or not client.ping():
                raise BackendConnectionError(
                    "Redis health check returned false during connect",
                    backend_type="redis",
                )
            self._raise_if_connect_cancelled(request_epoch)
            candidate = _RedisGeneration(
                key=object(),
                client=client,
                master_client=master_client,
                sentinel=sentinel,
                snapshot=snapshot,
            )
            with self._generation_condition:
                if (
                    request_epoch != self._lifecycle_epoch
                    or self._disconnecting
                    or self._generation is not None
                ):
                    raise _RedisConnectCancelled
                try:
                    self._generation = candidate
                    self._client = candidate.client
                    self._master_client = candidate.master_client
                    self._sentinel = candidate.sentinel
                    self._generation_condition.notify_all()
                    published = True
                except BaseException:
                    published = False
                    if self._generation is candidate:
                        self._generation = None
                    if self._client is candidate.client:
                        self._client = None
                    if self._master_client is candidate.master_client:
                        self._master_client = None
                    if self._sentinel is candidate.sentinel:
                        self._sentinel = None
                    self._generation_condition.notify_all()
                    raise
            return candidate
        except BaseException:
            if not published:
                # A failed, unpublished candidate has no externally observable
                # ownership. Its cleanup must not replace the connection failure (in
                # particular a process-control signal from the health check). Public
                # disconnect deliberately retains _close_handles' BaseException
                # behavior for an already published generation.
                try:
                    self._close_handles(client, master_client, sentinel)
                except BaseException:
                    pass
            raise

    def _connect_for_epoch(self, request_epoch: int) -> bool:
        """Single-flight one candidate tied to the caller's lifecycle epoch."""
        previous_depth = int(getattr(self._connect_local, "depth", 0))
        if previous_depth:
            raise BackendConnectionError(
                "Cannot connect to Redis re-entrantly while building a candidate.",
                backend_type="redis",
            )
        try:
            self._connect_local.depth = previous_depth + 1
            with self._connect_lock:
                with self._generation_condition:
                    if request_epoch != self._lifecycle_epoch or self._disconnecting:
                        return False
                    if self._generation is not None:
                        return True
                snapshot, password, sentinel_password = self._capture_connection_plan()
                self._warn_if_deprecated_mode(snapshot.mode)
                startup_error: BackendConnectionError | None = None
                try:
                    self._build_and_publish_generation(
                        snapshot, password, sentinel_password, request_epoch
                    )
                except _RedisConnectCancelled:
                    return False
                except (BackendConnectionError, ConfigurationError):
                    with self._generation_condition:
                        if (
                            request_epoch != self._lifecycle_epoch
                            or self._disconnecting
                        ):
                            return False
                    raise
                except Exception:
                    with self._generation_condition:
                        if (
                            request_epoch != self._lifecycle_epoch
                            or self._disconnecting
                        ):
                            return False
                    startup_error = BackendConnectionError(
                        f"Failed to connect to Redis ({snapshot.mode.value})",
                        backend_type="redis",
                    )
                if startup_error is not None:
                    # Raise outside the driver exception handler so sanitized startup
                    # errors do not retain credentials/endpoints through __context__.
                    raise startup_error
                # Publication linearizes ownership of this generation. A third-party
                # logging handler is only success telemetry and must not turn a live
                # connection into a false failed connect (or surface a control signal).
                try:
                    logger.debug("Connected to Redis in %s mode", snapshot.mode.value)
                except BaseException:
                    pass
                return True
        finally:
            self._connect_local.depth = previous_depth

    @backend_connection_error_boundary(
        "Failed to connect to Redis.",
        "redis",
        safe_messages=_REDIS_SAFE_CONNECTION_MESSAGES,
    )
    @configuration_error_boundary(
        "Redis configuration is invalid.",
        _REDIS_CONFIGURATION_SETTING_NAMES,
        preserve_static_message=True,
        safe_messages=_REDIS_SAFE_CONFIGURATION_MESSAGES,
        pass_through_exception_types=(BackendConnectionError,),
    )
    def connect(self) -> None:
        """Privately build and atomically publish one Redis generation."""
        current_thread = threading.get_ident()
        with self._generation_condition:
            if self._disconnect_owner == current_thread:
                raise BackendConnectionError(
                    "Cannot connect to Redis re-entrantly during disconnect.",
                    backend_type="redis",
                )
            while self._disconnecting:
                if int(getattr(self._lease_local, "depth", 0)):
                    raise BackendConnectionError(
                        "Cannot connect to Redis re-entrantly during disconnect.",
                        backend_type="redis",
                    )
                self._generation_condition.wait()
            request_epoch = self._lifecycle_epoch
            if self._generation is not None:
                return
        self._connect_for_epoch(request_epoch)

    @contextlib.contextmanager
    def _lease_generation(
        self, operation: str
    ) -> Generator[_RedisGeneration, None, None]:
        """Lease one generation, lazily connecting once within the same epoch."""
        token = object()
        previous_depth = int(getattr(self._lease_local, "depth", 0))
        generation: _RedisGeneration | None = None
        try:
            with self._generation_condition:
                if self._disconnecting:
                    raise BackendConnectionError(
                        f"Cannot {operation} while Redis is disconnecting.",
                        backend_type="redis",
                    )
                candidate = self._generation
                request_epoch = self._lifecycle_epoch
                if candidate is not None and candidate.accepting:
                    generation = candidate
                    candidate._active_lease_tokens.add(token)
                    leased = True
                else:
                    leased = False

            if not leased:
                connected = self._connect_for_epoch(request_epoch)
                with self._generation_condition:
                    candidate = self._generation
                    if (
                        not connected
                        or request_epoch != self._lifecycle_epoch
                        or self._disconnecting
                        or candidate is None
                        or not candidate.accepting
                    ):
                        raise BackendConnectionError(
                            f"Redis connection changed while starting {operation}.",
                            backend_type="redis",
                        )
                    generation = candidate
                    candidate._active_lease_tokens.add(token)

            assert generation is not None  # narrowed by either successful lease path
            self._lease_local.depth = previous_depth + 1
            yield generation
        finally:
            try:
                if generation is not None:
                    _release_lease_token(
                        self._generation_condition,
                        generation._active_lease_tokens,
                        token,
                    )
            finally:
                self._lease_local.depth = previous_depth

    @contextlib.contextmanager
    def _lease_existing_generation(
        self,
    ) -> Generator[_RedisGeneration | None, None, None]:
        """Lease the current generation for a non-connecting health probe."""
        token = object()
        previous_depth = int(getattr(self._lease_local, "depth", 0))
        generation: _RedisGeneration | None = None
        try:
            with self._generation_condition:
                candidate = self._generation
                if (
                    not self._disconnecting
                    and candidate is not None
                    and candidate.accepting
                ):
                    generation = candidate
                    candidate._active_lease_tokens.add(token)
            if generation is not None:
                self._lease_local.depth = previous_depth + 1
            yield generation
        finally:
            try:
                if generation is not None:
                    _release_lease_token(
                        self._generation_condition,
                        generation._active_lease_tokens,
                        token,
                    )
            finally:
                if generation is not None:
                    self._lease_local.depth = previous_depth

    def disconnect(self) -> None:
        """Detach, drain, and close one Redis client generation."""
        if int(getattr(self._lease_local, "depth", 0)):
            raise BackendConnectionError(
                "Cannot disconnect Redis re-entrantly from an active operation.",
                backend_type="redis",
            )

        current_thread = threading.get_ident()
        pending_interrupt: BaseException | None = None
        owns_barrier = False
        generation: _RedisGeneration | None = None
        legacy_client: Redis | RedisCluster | None = None
        legacy_master: Redis | None = None
        legacy_sentinel: Sentinel | None = None
        try:
            with self._generation_condition:
                if self._disconnect_owner == current_thread:
                    return
                if self._disconnecting:
                    while self._disconnecting:
                        self._generation_condition.wait()
                    return
                owns_barrier = True
                self._disconnect_owner = current_thread
                self._disconnecting = True
                self._lifecycle_epoch += 1
                generation = self._generation
                legacy_client = self._client
                legacy_master = self._master_client
                legacy_sentinel = self._sentinel
                if generation is not None:
                    generation.accepting = False
                self._generation = None
                self._client = None
                self._master_client = None
                self._sentinel = None
                if generation is not None:
                    retirement_error = _run_bounded_cleanup(generation.retired.set)
                    if retirement_error is not None:
                        pending_interrupt = retirement_error
                while generation is not None and generation.active_leases:
                    try:
                        self._generation_condition.wait()
                    except BaseException as exc:
                        if pending_interrupt is None:
                            pending_interrupt = exc

            try:
                if generation is not None:
                    self._close_handles(
                        generation.client,
                        generation.master_client,
                        generation.sentinel,
                    )
                else:
                    # Preserve best-effort cleanup for legacy/test code that populated
                    # compatibility mirrors without an authoritative generation.
                    self._close_handles(legacy_client, legacy_master, legacy_sentinel)
            except BaseException as exc:
                if pending_interrupt is None:
                    pending_interrupt = exc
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
        """Return whether the current published generation responds to PING."""
        return self.ping()

    def ping(self) -> bool:
        """Probe one existing generation without triggering lazy connection."""
        try:
            with self._lease_existing_generation() as generation:
                if generation is None:
                    return False
                result = generation.client.ping()
                return result is True
        except BackendConnectionError:
            # A health callback can enter a package lifecycle guard (for example,
            # re-entrant disconnect while this probe owns a generation lease).  That
            # invariant must remain observable instead of being mistaken for a
            # transient driver failure.
            raise
        except Exception:
            return False

    @property
    def backend_type(self) -> BackendType:
        """Return backend type.

        Returns:
            BackendType.REDIS
        """
        return BackendType.REDIS

    @property
    def client(self) -> Redis | RedisCluster:
        """Return a point-in-time raw client, connecting if necessary.

        The returned SDK object is not leased after this property returns and may
        therefore be closed by a concurrent :meth:`disconnect`. Backend internals
        never use this escape hatch; each bundled operation holds a generation
        lease for its complete logical transaction.

        Returns:
            The Redis client instance.

        Raises:
            BackendConnectionError: If not connected and connection fails.
        """
        with self._lease_generation("access the raw Redis client") as generation:
            return generation.client

    @staticmethod
    def _register_script(client: Redis | RedisCluster, source: str) -> Any:
        """Compile ``source`` against the explicitly leased SDK client.

        Registration is cheap object construction; the script body is cached
        server-side via EVALSHA. RedisCluster exposes ``register_script`` at
        runtime although redis-py's stubs currently place it only on ``Redis``.
        """
        return cast("Redis", client).register_script(source)

    # QueueBackend implementation using Sorted Sets
    def _queue_key(self, queue_name: str, *, namespace: str | None = None) -> str:
        """Return the namespaced ZSET key for a logical queue.

        The complete queue identity is placed in a Redis Cluster hash tag. The
        item ZSET, payload hash, and FIFO counter therefore remain in one slot for
        Lua and transactional operations while other backend domains stay
        physically disjoint.
        """
        resolved_namespace = self.config.namespace if namespace is None else namespace
        return f"{{{resolved_namespace}:queue:{queue_name}}}:items"

    def _payload_key(self, queue_name: str, *, namespace: str | None = None) -> str:
        """Return the hash key used to store payloads for a queue.

        The key uses a Redis Cluster hash tag containing namespace, domain, and
        logical queue name so the ZSET, payload hash, and counter all land in the
        same cluster slot — required for Lua scripts and DELETE across all keys.

        Args:
            queue_name: Name of the queue.

        Returns:
            The Redis key for the payload hash, with hash tag.
        """
        resolved_namespace = self.config.namespace if namespace is None else namespace
        return f"{{{resolved_namespace}:queue:{queue_name}}}:payload"

    def _counter_key(self, queue_name: str, *, namespace: str | None = None) -> str:
        """Return the INCR counter key used to FIFO-order same-priority items.

        Args:
            queue_name: Name of the queue.

        Returns:
            The Redis key for the monotonic counter, with hash tag.
        """
        resolved_namespace = self.config.namespace if namespace is None else namespace
        return f"{{{resolved_namespace}:queue:{queue_name}}}:counter"

    def _set_key(self, set_name: str, *, namespace: str | None = None) -> str:
        """Return the namespaced physical key for a logical set."""
        resolved_namespace = self.config.namespace if namespace is None else namespace
        return f"{resolved_namespace}:set:{set_name}"

    def _storage_key(self, key: str, *, namespace: str | None = None) -> str:
        """Return the namespaced physical key for a logical storage key."""
        resolved_namespace = self.config.namespace if namespace is None else namespace
        return f"{resolved_namespace}:storage:{key}"

    @queue_operation_error_boundary(
        "push",
        "Redis queue push failed.",
        safe_messages=_REDIS_SAFE_QUEUE_MESSAGES,
        validator=_validate_queue_push_arguments,
    )
    def push(self, queue_name: str, item: bytes, priority: float = 0.0) -> None:
        """Push item to priority queue.

        Runs INCR + ZADD + HSET inside a single Lua ``EVAL``. The INCR counter
        prefixes the ZSET member (``{counter:020d}:{uuid}``) so that items with
        the same priority score pop in insertion order (FIFO) — without it,
        same-score items would pop in random uuid order. Hash-tagged keys
        ensure cluster slot affinity so the script is atomic on the owning
        shard.

        Args:
            queue_name: Name of the queue.
            item: Item to push (bytes).
            priority: Priority value (higher = more urgent).

        Raises:
            QueueError: If the push operation fails.
            TypeError: If item is not bytes.
            ValueError: If queue_name contains invalid characters.
        """
        _validate_key_name(queue_name, "queue_name")
        # The Redis client frames each argument using its length. Never pass
        # it a subclass whose length and exported contents can disagree.
        item = _raw_bytes(item)
        member_uuid = uuid.uuid4().hex
        with self._lease_generation("push to a queue") as generation:
            namespace = generation.snapshot.namespace
            queue_key = self._queue_key(queue_name, namespace=namespace)
            payload_key = self._payload_key(queue_name, namespace=namespace)
            counter_key = self._counter_key(queue_name, namespace=namespace)
            try:
                push_script = self._generation_registered_script(generation, _PUSH_LUA)
                push_script(
                    keys=[queue_key, payload_key, counter_key],
                    args=[member_uuid, -priority, item],
                )
            except _REDIS_OPERATION_ERRORS as e:
                raise QueueError(
                    "Redis queue push failed.",
                    queue_name=queue_name,
                    operation="push",
                ) from e

    @queue_operation_error_boundary(
        "pop",
        "Redis queue pop failed.",
        safe_messages=_REDIS_SAFE_QUEUE_MESSAGES,
        validator=_validate_pop_arguments,
    )
    def pop(self, queue_name: str, timeout: float = 0.0) -> bytes | None:
        """Pop highest priority item from queue.

        Every attempt runs ZPOPMIN + HGET + HDEL inside a single Lua ``EVAL``.
        This is fully atomic, with no crash window between ZSET removal and
        payload consumption. For ``timeout>0``, the same atomic attempt is polled
        against a monotonic deadline; using ``BZPOPMIN`` would remove the member
        before a separate payload read and could make the message unreachable if
        the worker exited between those operations.

        A missing payload does not mean the queue is empty. Each script checks
        up to 16 members in priority order, skipping stale entries and consuming
        at most one live payload. If all 16 are stale and members remain, raise
        ``QueueError`` rather than report an empty queue or block the shard
        with an unbounded scan. A failed hash command is not a missing field.

        Args:
            queue_name: Name of the queue.
            timeout: Seconds for polling. Zero makes one non-blocking probe.
                Setup and previous probes reduce the next wait (at most 50 ms).
                The deadline cannot cancel a synchronous Redis command.

        Returns:
            The popped item (including empty bytes), or None if the last probe
            found no members left after cleanup.

        Raises:
            QueueError: If the pop fails, the cleanup limit leaves unexamined
                members, or the response is corrupt.
            ValueError: If queue_name contains invalid characters, or timeout is
                not a finite, non-negative number.
        """
        _validate_key_name(queue_name, "queue_name")
        budget = _PopBudget(_normalize_pop_timeout(timeout), time.monotonic)
        with self._lease_generation("pop from a queue") as generation:
            namespace = generation.snapshot.namespace
            queue_key = self._queue_key(queue_name, namespace=namespace)
            payload_key = self._payload_key(queue_name, namespace=namespace)
            try:
                pop_script = self._generation_registered_script(generation, _POP_LUA)
            except _REDIS_OPERATION_ERRORS as e:
                raise QueueError(
                    "Redis queue pop failed.",
                    queue_name=queue_name,
                    operation="pop",
                ) from e

            # An admitted one-shot operation drains normally. A timed poll
            # checks retirement after setup and again after each timed wait.
            timed = budget.timeout > 0.0
            while not timed or generation.can_poll:
                item = self._atomic_pop_once(
                    queue_name, queue_key, payload_key, pop_script
                )
                # A successful destructive probe has already consumed the item.
                if item is not None or not timed:
                    return item
                remaining = budget.remaining()
                if not generation.can_poll:
                    break
                if remaining <= 0:
                    return None
                if generation.retired.wait(min(_BLOCKING_POP_POLL_INTERVAL, remaining)):
                    break
            raise QueueError(
                "Redis disconnected while waiting to pop from a queue.",
                queue_name=queue_name,
                operation="pop",
            )

    @queue_operation_error_boundary(
        "pop",
        "Redis queue pop failed.",
        safe_messages=_REDIS_SAFE_QUEUE_MESSAGES,
        validator=_validate_pop_arguments,
    )
    def pop_with_ack(
        self, queue_name: str, timeout: float = 0.0
    ) -> tuple[bytes | None, None]:
        """Pop atomically without retaining the base-class operation frame.

        Redis consumes a message in the pop transaction, so there is no deferred
        acknowledgement token.  This explicit override is intentionally not the
        inherited ``QueueBackend.pop_with_ack`` implementation: a terminal
        ``QueueError`` raised through that base frame could retain the backend,
        queue name, and payload arguments in its traceback.
        """
        return (self.pop(queue_name, timeout), None)

    def _atomic_pop_once(
        self,
        queue_name: str,
        queue_key: str,
        payload_key: str,
        pop_script: Any,
    ) -> bytes | None:
        """Atomically consume at most one payload, skipping stale members."""
        try:
            result = pop_script(keys=[queue_key, payload_key])
        except _REDIS_OPERATION_ERRORS as e:
            raise QueueError(
                "Redis queue pop failed.",
                queue_name=queue_name,
                operation="pop",
            ) from e
        # Only a two-field reply [status, detail] can authorize another
        # destructive probe. The status distinguishes payloads from control data.
        if type(result) is not list or len(result) != 2:
            raise QueueError(
                "Malformed Redis pop response.",
                queue_name=queue_name,
                operation="pop",
            )
        status, detail = result
        if type(status) is not int:
            raise QueueError(
                "Redis pop reported structural corruption.",
                queue_name=queue_name,
                operation="pop",
            )
        if status == 0:
            # Lua false may arrive as null or False, not a falsey payload.
            if detail is not None and detail is not False:
                raise QueueError(
                    "Malformed Redis pop response.",
                    queue_name=queue_name,
                    operation="pop",
                )
            return None
        if status == 1:
            # decode_responses=True returns str; normalize to bytes for the queue contract.
            if type(detail) is str:
                try:
                    return str.encode(detail, "utf-8", errors="surrogateescape")
                except UnicodeEncodeError as e:
                    raise QueueError(
                        "Redis pop payload has an invalid type.",
                        queue_name=queue_name,
                        operation="pop",
                    ) from e
            if type(detail) is bytes:
                return detail
            if type(detail) is bytearray:
                return bytes(detail)
            raise QueueError(
                "Redis pop payload has an invalid type.",
                queue_name=queue_name,
                operation="pop",
            )
        if status == 2:
            try:
                logger.debug("Redis queue empty after discarding orphaned members.")
            except BaseException:
                # Diagnostics cannot change a committed cleanup result.
                pass
            return None
        if status == 4:
            raise QueueError(
                _ORPHAN_LIMIT_MESSAGE, queue_name=queue_name, operation="pop"
            )
        # status == 3 (or any unexpected status) is structural corruption.
        raise QueueError(
            "Redis pop reported structural corruption.",
            queue_name=queue_name,
            operation="pop",
        )

    @queue_operation_error_boundary(
        "queue_len",
        "Redis queue length read failed.",
        safe_messages=_REDIS_SAFE_QUEUE_MESSAGES,
        validator=_validate_queue_name_argument,
    )
    def queue_len(self, queue_name: str) -> int:
        """Get queue length.

        Args:
            queue_name: Name of the queue.

        Returns:
            Number of items in the queue.

        Raises:
            ValueError: If queue_name contains invalid characters.
        """
        _validate_key_name(queue_name, "queue_name")
        with self._lease_generation("read a queue length") as generation:
            queue_key = self._queue_key(
                queue_name, namespace=generation.snapshot.namespace
            )
            try:
                # redis-py's shared sync/async stubs type zcard() as ResponseT
                # (Awaitable[Any] | int); the sync client returns int at runtime.
                result = cast(  # type: ignore[redundant-cast]
                    "int", generation.client.zcard(queue_key)
                )
            except _REDIS_OPERATION_ERRORS as e:
                # Do not conflate an empty queue with a backend failure. The scheduler
                # trusts this result for pending-work and backpressure decisions.
                raise QueueError(
                    "Redis queue length read failed.",
                    queue_name=queue_name,
                    operation="queue_len",
                ) from e
            if type(result) is not int or result < 0:
                raise QueueError(
                    "Redis queue length read failed.",
                    queue_name=queue_name,
                    operation="queue_len",
                )
            return result

    @queue_operation_error_boundary(
        "clear_queue",
        "Redis queue clear failed.",
        safe_messages=_REDIS_SAFE_QUEUE_MESSAGES,
        validator=_validate_queue_name_argument,
    )
    def clear_queue(self, queue_name: str) -> None:
        """Clear all items from queue.

        Removes the ZSET (priority queue), its sidecar payload hash, and the
        FIFO counter. All three keys share a cluster slot via hash tags.

        Args:
            queue_name: Name of the queue.

        Raises:
            ValueError: If queue_name contains invalid characters.
            QueueError: If the delete fails at the Redis layer.
        """
        _validate_key_name(queue_name, "queue_name")
        with self._lease_generation("clear a queue") as generation:
            namespace = generation.snapshot.namespace
            queue_key = self._queue_key(queue_name, namespace=namespace)
            payload_key = self._payload_key(queue_name, namespace=namespace)
            counter_key = self._counter_key(queue_name, namespace=namespace)
            try:
                _delete_keys(generation.client, queue_key, payload_key, counter_key)
            except _REDIS_OPERATION_ERRORS as e:
                raise QueueError(
                    "Redis queue clear failed.",
                    queue_name=queue_name,
                    operation="clear_queue",
                ) from e

    # SetBackend implementation using Redis Sets
    @set_operation_error_boundary(
        "Redis set add failed.",
        "redis",
        safe_messages=_REDIS_SAFE_DIRECT_OPERATION_CONNECTION_MESSAGES,
        validator=_validate_set_item_arguments,
    )
    def add(self, set_name: str, item: bytes) -> bool:
        """Add item to set.

        Args:
            set_name: Name of the set.
            item: Item to add (bytes).

        Returns:
            True if added, False if already existed.

        Raises:
            TypeError: If item is not bytes.
            ValueError: If set_name contains invalid characters.
        """
        _validate_key_name(set_name, "set_name")
        item = _raw_bytes(item)
        with self._lease_generation("add to a set") as generation:
            set_key = self._set_key(set_name, namespace=generation.snapshot.namespace)
            try:
                reply = generation.client.sadd(set_key, item)
            except _REDIS_OPERATION_ERRORS as e:
                # Wrap so BackendDupeFilter can degrade to not-seen during an outage.
                raise BackendConnectionError(
                    "Redis set add failed.", backend_type="redis"
                ) from e
            if type(reply) is not int or (reply != 0 and reply != 1):
                raise BackendConnectionError(
                    "Redis set add failed.", backend_type="redis"
                )
            return reply == 1

    @set_operation_error_boundary(
        "Redis set remove failed.",
        "redis",
        safe_messages=_REDIS_SAFE_DIRECT_OPERATION_CONNECTION_MESSAGES,
        validator=_validate_set_item_arguments,
    )
    def remove(self, set_name: str, item: bytes) -> bool:
        """Remove item from set.

        Args:
            set_name: Name of the set.
            item: Item to remove.

        Returns:
            True if removed, False if didn't exist.

        Raises:
            TypeError: If item is not bytes.
            ValueError: If set_name contains invalid characters.
            BackendConnectionError: If Redis cannot remove the item.
        """
        _validate_key_name(set_name, "set_name")
        item = _raw_bytes(item)
        with self._lease_generation("remove from a set") as generation:
            set_key = self._set_key(set_name, namespace=generation.snapshot.namespace)
            try:
                reply = generation.client.srem(set_key, item)
            except _REDIS_OPERATION_ERRORS as e:
                raise BackendConnectionError(
                    "Redis set remove failed.",
                    backend_type="redis",
                ) from e
            if type(reply) is not int or (reply != 0 and reply != 1):
                raise BackendConnectionError(
                    "Redis set remove failed.",
                    backend_type="redis",
                )
            return reply == 1

    @set_operation_error_boundary(
        "Redis set membership check failed.",
        "redis",
        safe_messages=_REDIS_SAFE_DIRECT_OPERATION_CONNECTION_MESSAGES,
        validator=_validate_set_item_arguments,
    )
    def contains(self, set_name: str, item: bytes) -> bool:
        """Check if item is in set.

        Args:
            set_name: Name of the set.
            item: Item to check.

        Returns:
            True if item exists in the set.

        Raises:
            TypeError: If item is not bytes.
            ValueError: If set_name contains invalid characters.
            BackendConnectionError: If Redis cannot check membership.
        """
        _validate_key_name(set_name, "set_name")
        item = _raw_bytes(item)
        with self._lease_generation("check set membership") as generation:
            set_key = self._set_key(set_name, namespace=generation.snapshot.namespace)
            try:
                result = generation.client.sismember(set_key, cast("str", item))
            except _REDIS_OPERATION_ERRORS as e:
                raise BackendConnectionError(
                    "Redis set membership check failed.",
                    backend_type="redis",
                ) from e
            if result is True or result is False:
                return result
            if type(result) is int and (result == 0 or result == 1):
                return result == 1
            raise BackendConnectionError(
                "Redis set membership check failed.",
                backend_type="redis",
            )

    @set_operation_error_boundary(
        "Redis set length read failed.",
        "redis",
        safe_messages=_REDIS_SAFE_DIRECT_OPERATION_CONNECTION_MESSAGES,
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
            BackendConnectionError: If Redis cannot read the set size.
        """
        _validate_key_name(set_name, "set_name")
        with self._lease_generation("read a set length") as generation:
            set_key = self._set_key(set_name, namespace=generation.snapshot.namespace)
            try:
                result = cast(  # type: ignore[redundant-cast]
                    "int", generation.client.scard(set_key)
                )
            except _REDIS_OPERATION_ERRORS as e:
                raise BackendConnectionError(
                    "Redis set length read failed.",
                    backend_type="redis",
                ) from e
            if type(result) is not int or result < 0:
                raise BackendConnectionError(
                    "Redis set length read failed.",
                    backend_type="redis",
                )
            return result

    @set_operation_error_boundary(
        "Redis set clear failed.",
        "redis",
        safe_messages=_REDIS_SAFE_DIRECT_OPERATION_CONNECTION_MESSAGES,
        validator=_validate_set_name_argument,
    )
    def clear_set(self, set_name: str) -> None:
        """Clear all items from set.

        Args:
            set_name: Name of the set.

        Raises:
            ValueError: If set_name contains invalid characters.
            BackendConnectionError: If the delete fails at the Redis layer (parity
                with add, R-dupe-1 #38).
        """
        _validate_key_name(set_name, "set_name")
        with self._lease_generation("clear a set") as generation:
            set_key = self._set_key(set_name, namespace=generation.snapshot.namespace)
            try:
                _delete_keys(generation.client, set_key)
            except _REDIS_OPERATION_ERRORS as e:
                # A swallowed clear hides a failed dedup reset and stale fingerprints.
                raise BackendConnectionError(
                    "Redis set clear failed.",
                    backend_type="redis",
                ) from e

    # StorageBackend implementation using Redis Strings
    @storage_operation_error_boundary(
        "store",
        "Redis storage write failed.",
        "redis",
        safe_messages=_REDIS_SAFE_STORAGE_MESSAGES,
        safe_connection_messages=_REDIS_SAFE_DIRECT_OPERATION_CONNECTION_MESSAGES,
        validator=_validate_store_arguments,
    )
    def store(self, key: str, data: bytes, ttl: int | None = None) -> None:
        """Store data with key.

        Args:
            key: Storage key.
            data: Data to store (bytes).
            ttl: Optional time-to-live in seconds.

        Raises:
            TypeError: If data is not bytes.
            ValueError: If key contains invalid characters.
            StorageError: If the Redis write fails (R-store). Was previously
                silently swallowed (warn + normal return), masking data loss in
                the item pipeline; mirrors the mongodb/elasticsearch/memcached/
                dynamodb ``store()`` contracts (all raise ``StorageError``).
        """
        _validate_key_name(key, "key")
        _validate_ttl(ttl)
        data = _raw_bytes(data)
        with self._lease_generation("store a value") as generation:
            storage_key = self._storage_key(
                key, namespace=generation.snapshot.namespace
            )
            stored: bool | str | bytes | None
            try:
                if ttl is not None:
                    stored = generation.client.setex(storage_key, ttl, data)
                else:
                    stored = generation.client.set(storage_key, data)
            except _REDIS_OPERATION_ERRORS as e:
                # Do not swallow: the pipeline must count and escalate storage loss.
                # Client-side argument encoding errors (for example an oversized TTL
                # hitting Python's int-to-str digit limit) also arrive as
                # OverflowError/ValueError and stay inside the typed contract.
                raise StorageError(
                    "Redis storage write failed.",
                    operation="store",
                    key=key,
                ) from e
            if stored is False or stored is None or _is_falsey_exact_builtin(stored):
                raise StorageError(
                    "Redis rejected a storage write.",
                    operation="store",
                    key=key,
                )

    @storage_operation_error_boundary(
        "retrieve",
        "Redis storage read failed.",
        "redis",
        safe_messages=_REDIS_SAFE_STORAGE_MESSAGES,
        safe_connection_messages=_REDIS_SAFE_DIRECT_OPERATION_CONNECTION_MESSAGES,
        validator=_validate_storage_key_argument,
    )
    def retrieve(self, key: str) -> bytes | None:
        """Retrieve data by key.

        Args:
            key: Storage key.

        Returns:
            Stored data, or None if not found.

        Raises:
            ValueError: If key contains invalid characters.
            StorageError: If the Redis read fails.
        """
        _validate_key_name(key, "key")
        with self._lease_generation("retrieve a value") as generation:
            storage_key = self._storage_key(
                key, namespace=generation.snapshot.namespace
            )
            try:
                result = generation.client.get(storage_key)
            except _REDIS_OPERATION_ERRORS as e:
                raise StorageError(
                    "Redis storage read failed.", operation="retrieve", key=key
                ) from e
            if result is None:
                return None
            if type(result) is bytes:
                return result
            if type(result) is str:
                try:
                    return str.encode(result, "utf-8", errors="surrogateescape")
                except UnicodeEncodeError as e:
                    raise StorageError(
                        "Redis storage read returned an invalid response type.",
                        operation="retrieve",
                        key=key,
                    ) from e
            raise StorageError(
                "Redis storage read returned an invalid response type.",
                operation="retrieve",
                key=key,
            )

    @storage_operation_error_boundary(
        "delete",
        "Redis storage delete failed.",
        "redis",
        safe_connection_messages=_REDIS_SAFE_DIRECT_OPERATION_CONNECTION_MESSAGES,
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
            StorageError: If the Redis delete fails.
        """
        _validate_key_name(key, "key")
        with self._lease_generation("delete a value") as generation:
            storage_key = self._storage_key(
                key, namespace=generation.snapshot.namespace
            )
            try:
                return _delete_keys(generation.client, storage_key) == 1
            except _REDIS_OPERATION_ERRORS as e:
                raise StorageError(
                    "Redis storage delete failed.", operation="delete", key=key
                ) from e

    @storage_operation_error_boundary(
        "exists",
        "Redis storage existence check failed.",
        "redis",
        safe_connection_messages=_REDIS_SAFE_DIRECT_OPERATION_CONNECTION_MESSAGES,
        validator=_validate_storage_key_argument,
    )
    def exists(self, key: str) -> bool:
        """Check if key exists.

        Args:
            key: Storage key.

        Returns:
            True if key exists.

        Raises:
            ValueError: If key contains invalid characters.
            StorageError: If the Redis existence check fails.
        """
        _validate_key_name(key, "key")
        with self._lease_generation("check value existence") as generation:
            storage_key = self._storage_key(
                key, namespace=generation.snapshot.namespace
            )
            try:
                reply = generation.client.exists(storage_key)
            except _REDIS_OPERATION_ERRORS as e:
                raise StorageError(
                    "Redis storage existence check failed.", operation="exists", key=key
                ) from e
            if type(reply) is not int or (reply != 0 and reply != 1):
                raise StorageError(
                    "Redis storage existence check failed.", operation="exists", key=key
                )
            return reply == 1

    @storage_operation_error_boundary(
        "ttl",
        "Redis storage TTL read failed.",
        "redis",
        safe_connection_messages=_REDIS_SAFE_DIRECT_OPERATION_CONNECTION_MESSAGES,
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
            StorageError: If the Redis TTL query fails.
        """
        _validate_key_name(key, "key")
        with self._lease_generation("read a value TTL") as generation:
            storage_key = self._storage_key(
                key, namespace=generation.snapshot.namespace
            )
            try:
                result = cast(  # type: ignore[redundant-cast]
                    "int", generation.client.ttl(storage_key)
                )
            except _REDIS_OPERATION_ERRORS as e:
                raise StorageError(
                    "Redis storage TTL read failed.", operation="ttl", key=key
                ) from e
            if type(result) is not int:
                raise StorageError(
                    "Redis storage TTL read returned an invalid response type.",
                    operation="ttl",
                    key=key,
                )
            # -2 = no key, -1 = no TTL, >= 0 = remaining seconds.
            if result < -2:
                raise StorageError(
                    "Redis storage TTL read returned an invalid response type.",
                    operation="ttl",
                    key=key,
                )
            return None if result < 0 else result

    @storage_operation_error_boundary(
        "clear_storage",
        "Redis storage clear failed and may be partially complete.",
        "redis",
        safe_connection_messages=_REDIS_SAFE_DIRECT_OPERATION_CONNECTION_MESSAGES,
        validator=_validate_storage_prefix_argument,
    )
    def clear_storage(self, prefix: str | None = None) -> None:
        """Clear all stored data, optionally filtered by prefix.

        This always scans only the configured namespace's storage domain. It never
        uses ``FLUSHDB``/``FLUSHALL``, because a Redis database may be shared with
        queues, deduplication sets, or unrelated applications. In cluster mode,
        redis-py's cluster ``scan_iter`` scans all nodes. An unexpected key stops
        the clear before that key is deleted. SCAN is not a transactional snapshot;
        concurrent writers can be missed and earlier deletes are not rolled back.

        Args:
            prefix: If provided, only clear logical storage keys starting with this
                   prefix. If None, clear all storage keys owned by this namespace.

        Raises:
            ValueError: If prefix contains invalid characters.
            StorageError: If the clear fails at the Redis layer (parity with store
                R-store #59 and mongodb/memcached/dynamodb clear_storage). Earlier
                deletes are not rolled back, so a failure may be partial.
        """
        if prefix is not None:
            _validate_key_name(prefix, "prefix")
        with self._lease_generation("clear storage") as generation:
            domain = self._storage_key("", namespace=generation.snapshot.namespace)
            expected = domain + (prefix or "")
            try:
                for physical_key in generation.client.scan_iter(match=f"{expected}*"):
                    # MATCH narrows the scan; it cannot establish ownership. Only
                    # delete keys that store() could write in this exact scope.
                    key = (
                        physical_key.decode("ascii")
                        if type(physical_key) is bytes
                        else physical_key
                    )
                    if type(key) is not str or not key.startswith(expected):
                        raise ValueError("Unexpected Redis storage scan result.")
                    _validate_key_name(key[len(domain) :], "key")
                    _delete_keys(generation.client, physical_key)
            except _REDIS_OPERATION_ERRORS as e:
                raise StorageError(
                    "Redis storage clear failed and may be partially complete.",
                    operation="clear_storage",
                    key=None,
                ) from e
