"""RabbitMQ backend implementation with multi-mode support.

This module provides a RabbitMQ-based implementation of QueueBackend,
supporting multiple deployment modes:
- Standalone: Single RabbitMQ node
- Cluster: Multi-node RabbitMQ cluster
- Mirrored Queues: Cluster with HA queues

Note: RabbitMQ does not support SetBackend or StorageBackend operations.
"""

from __future__ import annotations

import logging
import ssl
import threading
import time
from collections.abc import Callable, Generator
from contextlib import contextmanager
from dataclasses import dataclass
from functools import wraps
from typing import Any, Literal, cast

from scrapy_extension.backends._optional import (
    _is_missing_optional_dependency,
    _optional_dependency_install_hint,
)
from scrapy_extension.core.types import normalize_pop_timeout
from scrapy_extension.core.types import validate_key_name as _validate_key_name

try:
    import pika
    from pika.adapters.blocking_connection import BlockingChannel
    from pika.exceptions import AMQPError
except ImportError as e:
    if not _is_missing_optional_dependency(e, "pika"):
        raise
    raise ImportError(
        "RabbitMQ backend requires 'pika'. "
        f"{_optional_dependency_install_hint('rabbitmq')}"
    ) from e

from scrapy_extension.backends._generation import (
    GenerationLeaseGate,
    GenerationRecord,
    GenerationUnavailable,
)
from scrapy_extension.backends._json_codec import secret_value
from scrapy_extension.backends._redaction import _diagnostic_repr, _redact
from scrapy_extension.backends.base import (
    Backend,
    BackendType,
    QueueBackend,
    _DurablePushRequired,
    _QueuePushReceipt,
    _validate_priority,
)
from scrapy_extension.exceptions import (
    BackendConnectionError,
    ConfigurationError,
    QueueError,
    backend_connection_error_boundary,
    configuration_error_boundary,
    queue_operation_error_boundary,
)
from scrapy_extension.settings import RabbitMQMode, RabbitMQSettings
from scrapy_extension.settings.rabbitmq import (
    validate_rabbitmq_connection,
    validate_rabbitmq_prefetch_size,
    validate_rabbitmq_standalone_cluster_nodes,
    validate_rabbitmq_virtual_host,
)

logger = logging.getLogger(__name__)

_RABBITMQ_CONFIGURATION_SETTING_NAMES: frozenset[str] = frozenset(
    RabbitMQSettings.model_fields
)
_RABBITMQ_SAFE_CONFIGURATION_MESSAGES: frozenset[str] = frozenset(
    {
        "Unsupported RabbitMQ mode.",
        "RabbitMQ's guest user is restricted to loopback endpoints.",
        (
            "RabbitMQ does not implement byte-based prefetch; "
            "prefetch_size must be 0. A nonzero value is rejected by "
            "the broker and closes the channel at connect."
        ),
        (
            "RabbitMQ cluster_nodes require mode='cluster' or mode='mirrored_queues'. "
            "STANDALONE mode connects to a single host:port and would silently "
            "ignore the configured nodes, so they are rejected rather than "
            "ignored — remove cluster_nodes or switch the mode."
        ),
        "RabbitMQ HA settings require mode='mirrored_queues'.",
    }
)
_RABBITMQ_SAFE_CONNECTION_MESSAGES: frozenset[str] = frozenset(
    {f"Failed to connect to RabbitMQ ({mode.value})" for mode in RabbitMQMode}
)
_RABBITMQ_SAFE_QUEUE_MESSAGES: frozenset[str] = frozenset(
    {
        "Not connected to RabbitMQ",
        "RabbitMQ publish was not confirmed.",
        "RabbitMQ connection changed while waiting for a message",
        "RabbitMQ connection changed during publish.",
        "Cannot clear RabbitMQ queue while deliveries are in-flight.",
    }
)

# R14-E: cap on the diagnostic in-flight ack-token set. Each unacked pop
# adds one entry; without a cap a long-running process with slow acks (or a
# bug that never acks) grows the set unbounded. We warn-once on overflow and
# STOP adding (the set is diagnostic — ack correctness lives in the broker's
# delivery-tag state, not in this set; dropping the entry loses only the leak
# signal, never the ack state). 10k is generous for normal CONCURRENT_REQUESTS
# backpressure and tight enough to flag a real leak.
_MAX_IN_FLIGHT = 10_000


def _validate_queue_name_argument(
    _backend: object,
    queue_name: str,
    *_args: Any,
    **_kwargs: Any,
) -> None:
    """Validate public queue names before a terminal error boundary."""
    _validate_key_name(queue_name, "queue_name")


def _validate_queue_push_arguments(
    _backend: object,
    queue_name: str,
    item: bytes,
    priority: float = 0.0,
    *_args: Any,
    **_kwargs: Any,
) -> None:
    """Validate queue push inputs before the push lock or driver I/O."""
    _validate_key_name(queue_name, "queue_name")
    del item
    _validate_priority(priority)


def _validate_pop_arguments(
    _backend: object,
    queue_name: str,
    timeout: float = 0.0,
    *_args: Any,
    **_kwargs: Any,
) -> None:
    """Reject a non-finite wait before the deadline loop can run forever."""
    _validate_key_name(queue_name, "queue_name")
    normalize_pop_timeout(timeout)


def _rabbitmq_durable_push_error_boundary(
    function: Callable[..., _QueuePushReceipt],
) -> Callable[..., _QueuePushReceipt]:
    """Redact direct durable-push failures without hiding policy rejections.

    The public :meth:`RabbitMQBackend.push` has a terminal queue boundary, but
    the connection manager calls :meth:`_push_with_durability` directly. This
    boundary mirrors the public queue contract while passing through the
    package-private ``_DurablePushRequired`` policy exception unchanged.
    """

    @wraps(function)
    def wrapped(*args: Any, **kwargs: Any) -> _QueuePushReceipt:
        caught_error: Exception | None = None
        try:
            _validate_queue_push_arguments(*args, **kwargs)
            return function(*args, **kwargs)
        except _DurablePushRequired:
            del args, kwargs
            raise
        except Exception as error:
            caught_error = error
        except BaseException:
            del args, kwargs
            raise

        replacement_message = "Failed to push RabbitMQ message."
        raw_args: object = None
        if type(caught_error) is QueueError:
            raw_args = caught_error.args
            if (
                type(raw_args) is tuple
                and len(raw_args) == 1
                and type(raw_args[0]) is str
                and raw_args[0] in _RABBITMQ_SAFE_QUEUE_MESSAGES
            ):
                replacement_message = raw_args[0]
        sanitized_error = QueueError(replacement_message, operation="push")
        del args, kwargs, caught_error, raw_args, replacement_message
        raise sanitized_error

    return wrapped


class _RabbitMQAckToken:
    """Opaque acknowledgement token for one channel-scoped delivery tag.

    RabbitMQ delivery tags are scoped to a channel and may restart from the
    same integer after reconnecting. The channel generation prevents a late
    completion from an old channel from acknowledging an unrelated delivery
    on the current channel.
    """

    __slots__ = (
        "_completed",
        "_settlement_in_progress",
        "channel_generation",
        "delivery_tag",
        "generation_key",
        "queue_name",
    )

    def __init__(
        self,
        delivery_tag: int,
        channel_generation: int,
        queue_name: str | None = None,
        *,
        generation_key: object | None = None,
    ) -> None:
        """Initialize a token for ``delivery_tag`` in one channel generation.

        ``generation_key`` is the opaque identity of the published admission
        generation. ``None`` preserves compatibility for manually constructed
        tokens, which settle against the current generation.
        """
        self.delivery_tag = delivery_tag
        self.channel_generation = channel_generation
        self.queue_name = queue_name
        self.generation_key = generation_key
        self._completed = False
        self._settlement_in_progress = False

    def __eq__(self, other: object) -> bool:
        if type(other) is not _RabbitMQAckToken:
            return NotImplemented
        return (
            self.delivery_tag == other.delivery_tag
            and self.channel_generation == other.channel_generation
            and self.queue_name == other.queue_name
            and self.generation_key is other.generation_key
        )

    def __hash__(self) -> int:
        return hash(
            (
                self.delivery_tag,
                self.channel_generation,
                self.queue_name,
                id(self.generation_key),
            )
        )

    def __repr__(self) -> str:
        # Queue identities are caller-controlled and can contain URI-like or
        # credential-shaped text when tokens are captured by diagnostics.
        return (
            f"_RabbitMQAckToken(delivery_tag={self.delivery_tag}, "
            f"channel_generation={self.channel_generation}, "
            f"queue_name={_diagnostic_repr(self.queue_name)})"
        )


@dataclass(slots=True, eq=False)
class _RabbitMQGenerationHandles:
    """Exact channel/connection state retained by admitted operations."""

    connection: pika.BlockingConnection
    channel: BlockingChannel
    channel_generation: int
    snapshot: _RabbitMQConnectionSnapshot | None
    declared_queues: set[str]
    in_flight_tags: set[_RabbitMQAckToken]
    pending_deliveries: dict[str, int]
    last_delivery_tag: int | None = None
    last_delivery_queue: str | None = None
    in_flight_overflow_warned: bool = False


@dataclass(frozen=True)
class _RabbitMQConnectionSnapshot:
    """One validated, repr-safe set of values used by a connect attempt."""

    mode: RabbitMQMode
    host: str
    port: int
    cluster_nodes: tuple[tuple[str, int], ...]
    username: str
    password: str
    virtual_host: str
    ssl_enabled: bool
    ssl_cafile: str | None
    ssl_certfile: str | None
    ssl_keyfile: str | None
    ssl_verify_mode: str
    heartbeat: int
    blocked_connection_timeout: int
    connection_attempts: int
    retry_delay: int
    prefetch_count: int
    prefetch_size: int
    durable: bool
    auto_delete: bool
    exclusive: bool
    max_priority: int
    delivery_mode: Literal[1, 2]
    ha_mode: str | None
    ha_params: str | None
    ha_sync_mode: str


@dataclass(frozen=True)
class _RabbitMQCandidate:
    """A fully prepared connection generation that is not yet published."""

    connection: pika.BlockingConnection
    channel: BlockingChannel
    snapshot: _RabbitMQConnectionSnapshot


class RabbitMQBackend(Backend, QueueBackend):
    """RabbitMQ backend implementation with multi-mode support.

    Implements QueueBackend using RabbitMQ message queues with priority support.
    Supports standalone, cluster, and mirrored_queues deployment modes.
    Does NOT implement SetBackend or StorageBackend.

    Ack capability: ``requires_ack=True``, ``supports_concurrent_ack=True``.
    Pops carry an ack token containing the RabbitMQ delivery tag and channel
    generation. :meth:`ack` confirms the specific current-channel tag. N pops
    before any ack no longer overwrite a single slot, and reconnects cannot
    redirect a stale token to a new channel.

    Attributes:
        config: RabbitMQSettings instance with connection parameters.
        _connection: The RabbitMQ connection instance.
        _channel: The RabbitMQ channel instance.
    """

    requires_ack = True
    supports_concurrent_ack = True

    def __init__(self, config: RabbitMQSettings) -> None:
        """Initialize RabbitMQ backend.

        Args:
            config: Configuration for RabbitMQ connection.
        """
        self.config = config
        self._connect_lock = threading.Lock()
        # Serializes retirement of published handles with the next publication.
        # Private candidate construction remains outside this lock, so disconnect
        # never waits for an unbounded network connect attempt.
        self._retirement_lock = threading.RLock()
        self._connection: pika.BlockingConnection | None = None
        self._channel: BlockingChannel | None = None
        self._connection_snapshot: _RabbitMQConnectionSnapshot | None = None
        self._channel_generation = 0
        self._generation_gate: GenerationLeaseGate[_RabbitMQGenerationHandles] = (
            GenerationLeaseGate()
        )
        # Captured when connect() is entered, before waiting for the single-flight
        # lock. disconnect() advances it at its retirement linearization point so
        # both an in-progress candidate and already-queued intents are fenced.
        self._lifecycle_epoch = 0
        # Ack operations use this immutable snapshot instead of ``_channel`` so
        # a reconnect between validation and the broker call cannot redirect an
        # old token to the new channel.
        self._channel_session: tuple[int, BlockingChannel] | None = None
        # Pika's BlockingConnection/channel are not thread-safe. This lock also
        # linearizes basic_get/settlement/purge so clear cannot race a newly issued
        # delivery between its local in-flight check and the broker purge.
        self._delivery_lock = threading.RLock()
        self._declared_queues: set[str] = set()
        # Legacy single-slot for the ``ack(token=None)`` fallback path. Kept so
        # external callers that pop() then ack() without a token still work.
        self._last_delivery_tag: int | None = None
        self._last_delivery_queue: str | None = None
        # In-flight ack tokens for correctness under CONCURRENT_REQUESTS>1.
        # Every pop_with_ack adds its token here; ack(token) basic_acks the
        # specific tag and removes it. Without this, N pops before any ack
        # overwrite _last_delivery_tag and only the last-popped message is
        # ackable — silent at-least-once violation.
        self._in_flight_tags: set[_RabbitMQAckToken] = set()
        # Exact O(number-of-queues) accounting for clear safety. Unlike the
        # diagnostic token set, this counter is never capped: a clear must not
        # forget deliveries that can be nacked/requeued after purge.
        self._pending_deliveries: dict[str, int] = {}
        self._ssl_warning_emitted: bool = False
        # R14-E: one-shot guard for the in-flight-set-overflow warning.
        self._in_flight_overflow_warned: bool = False

    def _publish_generation_locked(self) -> None:
        """Publish the fully installed channel generation."""
        if self._channel is None or self._connection is None:
            return
        if self._generation_gate.current is not None:
            return
        self._generation_gate.publish(
            _RabbitMQGenerationHandles(
                connection=self._connection,
                channel=self._channel,
                channel_generation=self._channel_generation,
                snapshot=self._connection_snapshot,
                declared_queues=self._declared_queues,
                in_flight_tags=self._in_flight_tags,
                pending_deliveries=self._pending_deliveries,
                last_delivery_tag=self._last_delivery_tag,
                last_delivery_queue=self._last_delivery_queue,
                in_flight_overflow_warned=self._in_flight_overflow_warned,
            )
        )

    @contextmanager
    def _lease_generation(
        self, operation: str, queue_name: str | None = None
    ) -> Generator[GenerationRecord[_RabbitMQGenerationHandles] | None, None, None]:
        """Lease one exact channel generation for the complete SDK operation."""
        with self._delivery_lock:
            current = self._generation_gate.current
            if current is not None and not self._handles_are_healthy(current.value):
                current = None
            elif current is None and self._session_is_healthy_locked():
                self._publish_generation_locked()
                current = self._generation_gate.current
            if current is not None:
                # Keep the private compatibility seams (tests and older callers
                # may assign these mirrors) coherent at admission time. Once a
                # record is retired its containers are never rebound here.
                handles = current.value
                if handles.declared_queues is not self._declared_queues:
                    handles.declared_queues = self._declared_queues
                if handles.in_flight_tags is not self._in_flight_tags:
                    handles.in_flight_tags = self._in_flight_tags
                if handles.pending_deliveries is not self._pending_deliveries:
                    handles.pending_deliveries = self._pending_deliveries
                handles.last_delivery_tag = self._last_delivery_tag
                handles.last_delivery_queue = self._last_delivery_queue
                handles.in_flight_overflow_warned = self._in_flight_overflow_warned
        if current is None:
            yield None
            return
        try:
            with self._generation_gate.lease(
                operation, queue_name=queue_name
            ) as record:
                # A reconnect can finish after the health check but before
                # admission. Never use the replacement's legacy tag or channel.
                if record is current:
                    yield record
                    return
        except GenerationUnavailable:
            pass
        raise QueueError(
            "RabbitMQ connection changed while waiting for a message",
            queue_name=queue_name,
            operation=operation,
        )

    @staticmethod
    def _generation_is_current(
        generation: GenerationRecord[_RabbitMQGenerationHandles],
    ) -> bool:
        return generation.accepting and generation.value.channel is not None

    def _session_is_healthy_locked(self) -> bool:
        """Return whether the atomically published channel session is usable."""
        session = self._channel_session
        if session is None:
            return False
        _generation, session_channel = session
        try:
            if (
                self._connection is not None
                and self._connection.is_open
                and session_channel is not None
                and self._channel is session_channel
                and getattr(session_channel, "is_open", False)
            ):
                return True
            return False
        except Exception:
            return False

    @staticmethod
    def _handles_are_healthy(handles: _RabbitMQGenerationHandles) -> bool:
        """Return whether an admitted generation's exact client handles are open."""
        try:
            return bool(
                getattr(handles.connection, "is_open", False)
                and getattr(handles.channel, "is_open", False)
            )
        except Exception:
            return False

    def _mirrors_belong_to_handles_locked(
        self, handles: _RabbitMQGenerationHandles
    ) -> bool:
        """Return whether the live mirrors still describe ``handles``."""
        session = self._channel_session
        if session is not None:
            return (
                session[0] == handles.channel_generation
                and session[1] is handles.channel
            )
        return (
            self._channel is handles.channel
            and self._connection is handles.connection
            and self._channel is not None
        )

    def _capture_connect_intent(self) -> tuple[int, bool]:
        """Capture teardown epoch before waiting for the connect single-flight."""
        with self._delivery_lock:
            return self._lifecycle_epoch, self._session_is_healthy_locked()

    @staticmethod
    def _close_handles(
        channel: BlockingChannel | None,
        connection: pika.BlockingConnection | None,
        *,
        keep_channel: BlockingChannel | None = None,
        keep_connection: pika.BlockingConnection | None = None,
    ) -> None:
        """Best-effort close a detached or losing connection generation."""
        primary_error: BaseException | None = None
        channel_close_failed = False
        if channel is not None and channel is not keep_channel:
            try:
                channel.close()
            except Exception:
                channel_close_failed = True
            except BaseException as exc:
                primary_error = exc
        connection_close_failed = False
        if connection is not None and connection is not keep_connection:
            try:
                connection.close()
            except Exception:
                connection_close_failed = True
            except BaseException as exc:
                if primary_error is None:
                    primary_error = exc
        if primary_error is not None:
            raise primary_error
        if channel_close_failed:
            try:
                logger.debug("Ignoring RabbitMQ channel-close failure")
            except BaseException:
                pass
        if connection_close_failed:
            try:
                logger.debug("Ignoring RabbitMQ connection-close failure")
            except BaseException:
                pass

    def _publish_handles_locked(
        self,
        connection: pika.BlockingConnection,
        channel: BlockingChannel,
        *,
        snapshot: _RabbitMQConnectionSnapshot | None,
    ) -> tuple[
        BlockingChannel | None,
        pika.BlockingConnection | None,
    ]:
        """Install one complete session while holding ``_delivery_lock``."""
        old_channel = self._channel
        old_connection = self._connection
        # Never mutate the retired generation's bookkeeping objects: an admitted
        # operation may still be using them after the mirrors are replaced.
        self._declared_queues = set()
        self._last_delivery_tag = None
        self._last_delivery_queue = None
        self._in_flight_tags = set()
        self._in_flight_overflow_warned = False
        self._pending_deliveries = {}
        self._channel_generation += 1
        self._connection = connection
        self._channel = channel
        self._connection_snapshot = snapshot
        # Publish the complete ack session last. Readers see either the old
        # generation or this fully installed channel, never a mixed pair.
        self._channel_session = (self._channel_generation, channel)
        self._publish_generation_locked()
        return old_channel, old_connection

    def _detach_handles_locked(
        self,
    ) -> tuple[
        BlockingChannel | None,
        pika.BlockingConnection | None,
    ]:
        """Detach one published generation while holding ``_delivery_lock``."""
        channel = self._channel
        connection = self._connection
        self._channel_session = None
        self._channel = None
        self._connection = None
        self._connection_snapshot = None
        # Replace, rather than clear, these containers so a retired operation
        # cannot write into a replacement channel's state.
        self._declared_queues = set()
        self._last_delivery_tag = None
        self._last_delivery_queue = None
        self._in_flight_tags = set()
        self._in_flight_overflow_warned = False
        self._pending_deliveries = {}
        return channel, connection

    @configuration_error_boundary(
        "RabbitMQ configuration is invalid.",
        _RABBITMQ_CONFIGURATION_SETTING_NAMES,
        preserve_static_message=True,
        safe_messages=_RABBITMQ_SAFE_CONFIGURATION_MESSAGES,
    )
    def _capture_connection_snapshot(self) -> _RabbitMQConnectionSnapshot:
        """Capture and revalidate every value consumed by one connect attempt."""
        mode = self.config.mode
        if type(mode) is not RabbitMQMode or mode not in (
            RabbitMQMode.STANDALONE,
            RabbitMQMode.CLUSTER,
            RabbitMQMode.MIRRORED_QUEUES,
        ):
            raise ConfigurationError(
                "Unsupported RabbitMQ mode.",
                setting_name="mode",
            )

        host = self.config.host
        port = self.config.port
        raw_nodes = self.config.cluster_nodes
        if type(raw_nodes) not in (list, tuple):
            raise ConfigurationError(
                "RabbitMQ cluster_nodes must be a list or tuple of host:port values.",
                setting_name="cluster_nodes",
            )
        try:
            raw_cluster_nodes = tuple(raw_nodes)
        except TypeError:
            raise ConfigurationError(
                "RabbitMQ cluster_nodes must be an iterable of host values.",
                setting_name="cluster_nodes",
            ) from None
        validate_rabbitmq_standalone_cluster_nodes(mode, raw_cluster_nodes)
        username = self.config.username
        raw_password = secret_value(self.config.password)
        virtual_host = self.config.virtual_host
        ssl_enabled = self.config.ssl_enabled
        ssl_cafile = self.config.ssl_cafile
        ssl_certfile = self.config.ssl_certfile
        ssl_keyfile = self.config.ssl_keyfile
        ssl_verify_mode = self.config.ssl_verify_mode
        heartbeat = self.config.heartbeat
        blocked_connection_timeout = self.config.blocked_connection_timeout
        connection_attempts = self.config.connection_attempts
        retry_delay = self.config.retry_delay
        prefetch_count = self.config.prefetch_count
        prefetch_size = self.config.prefetch_size
        durable = self.config.durable
        auto_delete = self.config.auto_delete
        exclusive = self.config.exclusive
        max_priority = self.config.max_priority
        delivery_mode = self.config.delivery_mode
        ha_mode = self.config.ha_mode
        ha_params = self.config.ha_params
        ha_sync_mode = self.config.ha_sync_mode

        normalized_host, cluster_nodes = validate_rabbitmq_connection(
            host=host,
            port=port,
            cluster_nodes=raw_cluster_nodes,
            username=username,
            password=raw_password,
            ssl_enabled=ssl_enabled,
            ssl_cafile=ssl_cafile,
            ssl_certfile=ssl_certfile,
            ssl_keyfile=ssl_keyfile,
            ssl_verify_mode=ssl_verify_mode,
        )
        if mode == RabbitMQMode.CLUSTER and not cluster_nodes:
            raise ConfigurationError(
                "RabbitMQ CLUSTER mode requires at least one cluster node.",
                setting_name="cluster_nodes",
            )
        if mode != RabbitMQMode.MIRRORED_QUEUES and (
            ha_mode is not None
            or ha_params is not None
            or type(ha_sync_mode) is not str
            or ha_sync_mode != "automatic"
        ):
            off_mode_setting = (
                "ha_mode"
                if ha_mode is not None
                else "ha_params"
                if ha_params is not None
                else "ha_sync_mode"
            )
            raise ConfigurationError(
                "RabbitMQ HA settings require mode='mirrored_queues'.",
                setting_name=off_mode_setting,
            )
        if mode == RabbitMQMode.MIRRORED_QUEUES and (
            type(ha_mode) is not str or not ha_mode.strip()
        ):
            raise ConfigurationError(
                "RabbitMQ MIRRORED_QUEUES mode requires ha_mode.",
                setting_name="ha_mode",
            )
        validate_rabbitmq_virtual_host(virtual_host)
        integer_bounds = (
            ("heartbeat", heartbeat, 0),
            ("blocked_connection_timeout", blocked_connection_timeout, 0),
            ("connection_attempts", connection_attempts, 1),
            ("retry_delay", retry_delay, 0),
            ("prefetch_count", prefetch_count, 0),
            ("prefetch_size", prefetch_size, 0),
        )
        for setting_name, value, minimum in integer_bounds:
            if type(value) is not int or value < minimum:
                raise ConfigurationError(
                    f"RabbitMQ {setting_name} must be an integer >= {minimum}.",
                    setting_name=setting_name,
                )
        validate_rabbitmq_prefetch_size(prefetch_size)
        if heartbeat > 65535:
            raise ConfigurationError(
                "RabbitMQ heartbeat must be an integer between 0 and 65535.",
                setting_name="heartbeat",
            )
        for setting_name, value in (
            ("durable", durable),
            ("auto_delete", auto_delete),
            ("exclusive", exclusive),
        ):
            if type(value) is not bool:
                raise ConfigurationError(
                    f"RabbitMQ {setting_name} must be a boolean.",
                    setting_name=setting_name,
                )
        if type(max_priority) is not int or not 1 <= max_priority <= 255:
            raise ConfigurationError(
                "RabbitMQ max_priority must be an integer between 1 and 255.",
                setting_name="max_priority",
            )
        if type(delivery_mode) is not int or delivery_mode not in (1, 2):
            raise ConfigurationError(
                "RabbitMQ delivery_mode must be either 1 or 2.",
                setting_name="delivery_mode",
            )

        return _RabbitMQConnectionSnapshot(
            mode=mode,
            host=normalized_host,
            port=port,
            cluster_nodes=cluster_nodes,
            username=username,
            password=cast(str, _redact(raw_password)),
            virtual_host=virtual_host,
            ssl_enabled=ssl_enabled,
            ssl_cafile=ssl_cafile,
            ssl_certfile=ssl_certfile,
            ssl_keyfile=ssl_keyfile,
            ssl_verify_mode=ssl_verify_mode,
            heartbeat=heartbeat,
            blocked_connection_timeout=blocked_connection_timeout,
            connection_attempts=connection_attempts,
            retry_delay=retry_delay,
            prefetch_count=prefetch_count,
            prefetch_size=prefetch_size,
            durable=durable,
            auto_delete=auto_delete,
            exclusive=exclusive,
            max_priority=max_priority,
            delivery_mode=cast(Literal[1, 2], delivery_mode),
            ha_mode=ha_mode,
            ha_params=ha_params,
            ha_sync_mode=ha_sync_mode,
        )

    @backend_connection_error_boundary(
        "Failed to connect to RabbitMQ.",
        "rabbitmq",
        safe_messages=_RABBITMQ_SAFE_CONNECTION_MESSAGES,
    )
    @configuration_error_boundary(
        "RabbitMQ configuration is invalid.",
        _RABBITMQ_CONFIGURATION_SETTING_NAMES,
        preserve_static_message=True,
        safe_messages=_RABBITMQ_SAFE_CONFIGURATION_MESSAGES,
        pass_through_exception_types=(BackendConnectionError,),
    )
    def connect(self) -> None:
        """Establish connection to RabbitMQ based on deployment mode.

        Creates RabbitMQ connection and channel with mode-specific configuration.

        Raises:
            BackendConnectionError: If the connection cannot be established.
            ConfigurationError: If the configuration is invalid for the mode.
        """
        request_epoch, already_connected = self._capture_connect_intent()
        if already_connected:
            return
        with self._connect_lock:
            with self._retirement_lock:
                with self._delivery_lock:
                    if request_epoch != self._lifecycle_epoch:
                        return
                    if self._session_is_healthy_locked():
                        return
                    retired_generation = self._generation_gate.retire()
                    old_channel, old_connection = self._detach_handles_locked()
                # Retire an unhealthy generation before creating a replacement. This
                # lets the broker recover its unacknowledged deliveries before another
                # consumer generation becomes visible.
                control_error = self._generation_gate.drain(
                    retired_generation,
                    lambda: self._close_handles(old_channel, old_connection),
                )
                if control_error is not None:
                    raise control_error
            with self._delivery_lock:
                if request_epoch != self._lifecycle_epoch:
                    return
                if self._session_is_healthy_locked():
                    return
            snapshot = self._capture_connection_snapshot()
            if not snapshot.ssl_enabled and not self._ssl_warning_emitted:
                # This is advisory only.  A custom logging handler must not prevent a
                # legitimate loopback connection from being attempted.
                try:
                    logger.warning(
                        "RabbitMQ loopback connection is using plaintext transport. "
                        "Remote endpoints require verified TLS. (warning emitted once per "
                        "backend instance)"
                    )
                except BaseException:
                    pass
                self._ssl_warning_emitted = True
            candidate: _RabbitMQCandidate | None = None
            published = False
            candidate_close_started = False
            startup_error: BackendConnectionError | None = None
            try:
                if snapshot.mode == RabbitMQMode.STANDALONE:
                    candidate = self._connect_standalone(snapshot)
                elif snapshot.mode == RabbitMQMode.CLUSTER:
                    candidate = self._connect_cluster(snapshot)
                else:
                    candidate = self._connect_mirrored_queues(snapshot)
            except ConfigurationError:
                raise
            except Exception:
                with self._delivery_lock:
                    if request_epoch != self._lifecycle_epoch:
                        return
                startup_error = BackendConnectionError(
                    f"Failed to connect to RabbitMQ ({snapshot.mode.value})",
                    backend_type="rabbitmq",
                )

            if startup_error is not None:
                # Raise outside the driver exception handler so endpoint/credential
                # text cannot survive through ``__cause__`` or ``__context__``.
                raise startup_error

            try:
                with self._retirement_lock:
                    with self._delivery_lock:
                        cancelled = request_epoch != self._lifecycle_epoch
                        peer_published = self._session_is_healthy_locked()
                        if not cancelled and not peer_published:
                            assert candidate is not None  # build try above assigned it
                            old_channel, old_connection = self._publish_handles_locked(
                                candidate.connection,
                                candidate.channel,
                                snapshot=candidate.snapshot,
                            )
                            published = True
                        else:
                            old_channel = None
                            old_connection = None
                            published = False
                if not published:
                    assert candidate is not None  # build try above assigned it
                    candidate_close_started = True
                    self._close_handles(candidate.channel, candidate.connection)
                    return
                assert candidate is not None  # build try above assigned it
                self._close_handles(
                    old_channel,
                    old_connection,
                    keep_channel=candidate.channel,
                    keep_connection=candidate.connection,
                )
            except BaseException:
                # R17-B/R18-C: a Ctrl+C/SystemExit in the candidate→publish window must not
                # leak the off-instance candidate — a pika BlockingConnection spawns a
                # background heartbeat/I/O thread + holds a TCP FD that survive to
                # interpreter shutdown. Close it ONLY when it is not already the live
                # session: ``_publish_handles_locked`` installs the candidate as
                # ``self._connection``/``self._channel`` as a side-effect BEFORE it
                # returns, so the ``published`` flag (set after the call returns) lags
                # the actual publish by ~1 opcode — a Ctrl+C in that window would see
                # ``published`` still False while the candidate IS live, closing the
                # just-published session. The identity guard reads actual post-publish
                # state, so a published candidate (``self._connection is
                # candidate.connection``) is never closed. Resource leak, not wedge:
                # the candidate never reaches instance state on the un-published path,
                # so ``is_connected()`` stays truthful. Mirrors the R16-A kafka/rocketmq
                # connect() abort contract.
                if (
                    candidate is not None
                    and not published
                    and not candidate_close_started
                    and self._connection is not candidate.connection
                ):
                    # The candidate-construction/publish failure is the causal error.
                    # Cleanup remains best effort here only: _close_handles deliberately
                    # re-raises BaseException for direct retirement callers, but a close
                    # failure must not replace the original aborted-connect signal.
                    try:
                        self._close_handles(candidate.channel, candidate.connection)
                    except BaseException:
                        pass
                raise
            # Publication is the connection linearization point.  A custom logging
            # handler is pure telemetry and must not make a fully published session
            # look like a failed connect to the caller.
            try:
                logger.debug("Connected to RabbitMQ in %s mode", snapshot.mode.value)
            except BaseException:
                pass

    def _get_ssl_verify_mode(self, mode: str | None = None) -> ssl.VerifyMode:
        """Get SSL verification mode from config.

        Returns:
            ssl.CERT_NONE, ssl.CERT_OPTIONAL, or ssl.CERT_REQUIRED.
        """
        if mode is None:
            mode = self.config.ssl_verify_mode
        if type(mode) is not str:
            return ssl.CERT_REQUIRED
        if mode == "CERT_NONE":
            return ssl.CERT_NONE
        if mode == "CERT_OPTIONAL":
            return ssl.CERT_OPTIONAL
        # Default to CERT_REQUIRED for security
        return ssl.CERT_REQUIRED

    def _build_common_parameters(
        self,
        host: str | None = None,
        port: int | None = None,
        *,
        snapshot: _RabbitMQConnectionSnapshot | None = None,
    ) -> pika.ConnectionParameters:
        """Build common RabbitMQ connection parameters.

        Args:
            host: Optional hostname override.
            port: Optional port override.

        Returns:
            ConnectionParameters with common settings.

        Raises:
            ConfigurationError: If the captured connection policy is invalid.
        """
        if snapshot is None:
            snapshot = self._capture_connection_snapshot()
        connection_host = snapshot.host if host is None else host
        connection_port = snapshot.port if port is None else port
        credentials = pika.PlainCredentials(
            snapshot.username,
            snapshot.password,
        )

        # Build SSL options if enabled
        ssl_options = None
        if snapshot.ssl_enabled:
            ssl_context = ssl.create_default_context(cafile=snapshot.ssl_cafile)
            if snapshot.ssl_certfile and snapshot.ssl_keyfile:
                ssl_context.load_cert_chain(
                    certfile=snapshot.ssl_certfile,
                    keyfile=snapshot.ssl_keyfile,
                )

            verify_mode = self._get_ssl_verify_mode(snapshot.ssl_verify_mode)
            ssl_context.verify_mode = verify_mode
            ssl_context.check_hostname = True
            ssl_options = pika.SSLOptions(ssl_context, connection_host)

        return pika.ConnectionParameters(
            host=connection_host,
            port=connection_port,
            virtual_host=snapshot.virtual_host,
            credentials=credentials,
            heartbeat=snapshot.heartbeat,
            blocked_connection_timeout=snapshot.blocked_connection_timeout,
            connection_attempts=snapshot.connection_attempts,
            retry_delay=snapshot.retry_delay,
            ssl_options=ssl_options,
        )

    def _connect_standalone(
        self, snapshot: _RabbitMQConnectionSnapshot | None = None
    ) -> _RabbitMQCandidate:
        """Build a fully prepared standalone candidate without publishing it."""
        if snapshot is None:
            snapshot = self._capture_connection_snapshot()
        parameters = self._build_common_parameters(snapshot=snapshot)
        connection = pika.BlockingConnection(parameters)
        channel = self._open_prepared_channel(connection, snapshot=snapshot)
        return _RabbitMQCandidate(connection, channel, snapshot)

    def _connect_cluster(
        self, snapshot: _RabbitMQConnectionSnapshot | None = None
    ) -> _RabbitMQCandidate:
        """Build a prepared cluster candidate without publishing it."""
        if snapshot is None:
            snapshot = self._capture_connection_snapshot()
        if snapshot.cluster_nodes:
            parameters = [self._build_common_parameters(snapshot=snapshot)]

            for host, port in snapshot.cluster_nodes:
                parameters.append(
                    self._build_common_parameters(
                        host=host, port=port, snapshot=snapshot
                    )
                )

            # Endpoint values are private configuration, but the bounded node count
            # still distinguishes a clustered connect from the single-node path.
            try:
                logger.debug(
                    "Connecting to RabbitMQ cluster with %d configured node(s).",
                    len(parameters),
                )
            except BaseException:
                pass
            connection_parameters: (
                pika.ConnectionParameters | list[pika.ConnectionParameters]
            ) = parameters
        else:
            # This branch's endpoint diagnostic is likewise non-causal.
            try:
                logger.debug("Connecting to RabbitMQ cluster.")
            except BaseException:
                pass
            connection_parameters = self._build_common_parameters(snapshot=snapshot)

        connection = pika.BlockingConnection(connection_parameters)
        channel = self._open_prepared_channel(connection, snapshot=snapshot)
        return _RabbitMQCandidate(connection, channel, snapshot)

    def _open_prepared_channel(
        self,
        connection: pika.BlockingConnection,
        *,
        snapshot: _RabbitMQConnectionSnapshot | None = None,
    ) -> BlockingChannel:
        """Open and initialize a channel, closing local handles on failure."""
        channel: BlockingChannel | None = None
        try:
            channel = connection.channel()
            self._prepare_channel(channel, snapshot=snapshot)
            return channel
        except BaseException:
            # R17-B: catch BaseException (not just Exception) so a Ctrl+C during the
            # AMQP channel-open/confirm_delivery handshake still closes the connection
            # built by the caller before re-raising — otherwise the BlockingConnection
            # (background heartbeat/I/O thread + TCP FD) leaks. Mirror the R16-A
            # kafka/rocketmq connect() abort contract.
            try:
                self._close_handles(channel, connection)
            except BaseException:
                # Cleanup must not replace the channel-open/prepare primary.
                pass
            raise

    def _activate_channel(
        self,
        connection: pika.BlockingConnection,
        channel: BlockingChannel,
    ) -> None:
        """Publish prepared handles through the test-compatibility seam."""
        with self._retirement_lock:
            with self._delivery_lock:
                retired_generation = self._generation_gate.retire()
                old_channel, old_connection = self._detach_handles_locked()
            control_error = self._generation_gate.drain(
                retired_generation,
                lambda: self._close_handles(
                    old_channel,
                    old_connection,
                    keep_channel=channel,
                    keep_connection=connection,
                ),
            )
            if control_error is not None:
                raise control_error
            with self._delivery_lock:
                self._publish_handles_locked(
                    connection,
                    channel,
                    snapshot=None,
                )

    def _connect_mirrored_queues(
        self, snapshot: _RabbitMQConnectionSnapshot | None = None
    ) -> _RabbitMQCandidate:
        """Connect to RabbitMQ with mirrored queues (HA).

        Classic mirrored-queue HA policy (``ha-mode`` / ``ha-params`` /
        ``ha-sync-mode``) is NOT applied via AMQP by this client — setting it
        requires the RabbitMQ management API or ``rabbitmqctl set_policy``
        (out-of-band), and classic mirroring itself is deprecated in modern
        RabbitMQ (prefer quorum queues). An operator who configured these
        values is warned so they don't operate under the false impression
        that this client applied the policy (#34 — previously the dict was
        built into a local ``definition`` and only logged at DEBUG as
        "Configured", which was misleading and left the policy unset).
        """
        # First connect like cluster mode.
        if snapshot is None:
            snapshot = self._capture_connection_snapshot()
        candidate = self._connect_cluster(snapshot)
        if snapshot.ha_mode:
            try:
                logger.warning(
                    "RabbitMQ mirrored-queues HA policy is configured but NOT applied via AMQP by this "
                    "client — set it out-of-band via `rabbitmqctl set_policy` or the "
                    "management API. Classic mirroring is deprecated in modern RabbitMQ; "
                    "consider quorum queues for HA."
                )
            except BaseException:
                # The policy warning is pure telemetry.  The cluster helper has
                # already returned a valid private candidate, which the caller will
                # publish or retire under its normal lifecycle fence; a logging
                # handler must not close that candidate or turn connect() into a
                # false failure.
                pass
        return candidate

    def _setup_qos(self) -> None:
        """Set up QoS (Quality of Service) settings on the current channel.

        Kept for backward-compat with external callers / tests that invoke the
        instance method directly. Internal connect paths use
        :meth:`_apply_qos` on a local channel so QoS runs BEFORE the channel
        is committed to ``self._channel`` (R14-E null-on-failure cleanup).
        """
        if self._channel is not None:
            self._apply_qos(self._channel)

    def _prepare_channel(
        self,
        channel: BlockingChannel,
        *,
        snapshot: _RabbitMQConnectionSnapshot | None = None,
    ) -> None:
        """Apply consumer QoS and enable synchronous publisher confirms.

        A channel is not published to instance state until both steps succeed.
        With confirm mode enabled, ``BlockingChannel.basic_publish`` waits for a
        broker ack and can report unroutable mandatory messages or broker nacks.

        Args:
            channel: Freshly opened channel that has not been activated yet.

        Raises:
            AMQPError: If QoS or publisher-confirm setup fails.
        """
        self._apply_qos(channel, snapshot=snapshot)
        channel.confirm_delivery()

    def _apply_qos(
        self,
        channel: BlockingChannel,
        *,
        snapshot: _RabbitMQConnectionSnapshot | None = None,
    ) -> None:
        """Apply QoS (prefetch) settings to ``channel``.

        R14-E: extracted from :meth:`_setup_qos` so the connect paths can call
        it on a freshly-opened LOCAL channel (not yet committed to
        ``self._channel``). On :class:`AMQPError` the caller is responsible
        for closing the channel/connection and nulling instance state — this
        method re-raises unchanged so the cleanup arm in each connect path
        fires.

        Args:
            channel: The freshly-opened channel to apply QoS to.

        Raises:
            AMQPError: If ``basic_qos`` fails at the AMQP layer.
        """
        prefetch_count = (
            self.config.prefetch_count if snapshot is None else snapshot.prefetch_count
        )
        prefetch_size = (
            self.config.prefetch_size if snapshot is None else snapshot.prefetch_size
        )
        if prefetch_count > 0 or prefetch_size > 0:
            channel.basic_qos(
                prefetch_count=prefetch_count,
                prefetch_size=prefetch_size,
            )
            # QoS has already succeeded on the private candidate. A custom logging
            # handler is pure telemetry, so it must not make this healthy candidate
            # look like a failed prepare and trigger its abort cleanup.
            try:
                logger.debug(
                    "Set QoS: prefetch_count=%d, prefetch_size=%d",
                    prefetch_count,
                    prefetch_size,
                )
            except BaseException:
                pass

    def disconnect(self) -> None:
        """Retire a channel generation, drain SDK calls, then close its handles."""
        with self._retirement_lock:
            detach_error: BaseException | None = None
            with self._delivery_lock:
                self._lifecycle_epoch += 1
                retired = self._generation_gate.retire()
                generation_handles = retired.value if retired is not None else None
                channel = (
                    generation_handles.channel
                    if generation_handles is not None
                    else self._channel
                )
                connection = (
                    generation_handles.connection
                    if generation_handles is not None
                    else self._connection
                )
                try:
                    self._detach_handles_locked()
                except BaseException as error:
                    detach_error = error
                    # An interrupt during mirror teardown must not lose the
                    # detached handles or leave a replacement generation able to
                    # observe stale mirrors. Finish clearing them, then drain and
                    # close the exact handles this teardown owns.
                    try:
                        self._detach_handles_locked()
                    except BaseException:
                        for attribute, value in (
                            ("_channel_session", None),
                            ("_channel", None),
                            ("_connection", None),
                            ("_connection_snapshot", None),
                            ("_declared_queues", set()),
                            ("_last_delivery_tag", None),
                            ("_last_delivery_queue", None),
                            ("_in_flight_tags", set()),
                            ("_in_flight_overflow_warned", False),
                            ("_pending_deliveries", {}),
                        ):
                            object.__setattr__(self, attribute, value)

            cleanup_error: BaseException | None = None

            def finalize() -> None:
                nonlocal cleanup_error
                try:
                    self._close_handles(channel, connection)
                except BaseException as error:
                    cleanup_error = error

            control_error = self._generation_gate.drain(retired, finalize)
            if control_error is not None:
                raise control_error
            if detach_error is not None:
                raise detach_error
            # A same-thread reentrant teardown defers this finalizer until the SDK
            # callback releases its lease. It must not inject a late close error into
            # that callback, so only synchronous cleanup errors are propagated here.
            if cleanup_error is not None:
                raise cleanup_error

    def is_connected(self) -> bool:
        """Check if RabbitMQ is connected.

        Returns:
            True if connection is available.
        """
        with self._delivery_lock:
            return self._session_is_healthy_locked()

    def ping(self) -> bool:
        """Check RabbitMQ health.

        Uses connection-level is_open check (heartbeat is already configured
        in ConnectionParameters). No channel creation needed, avoiding
        resource leaks from repeated channel allocation.
        """
        return self.is_connected()

    def _queue_policy_locked(
        self,
        snapshot: _RabbitMQConnectionSnapshot | None = None,
    ) -> tuple[bool, bool, bool, int, Literal[1, 2]]:
        """Return queue policy frozen for one channel generation."""
        snapshot = self._connection_snapshot if snapshot is None else snapshot
        if snapshot is not None:
            return (
                snapshot.durable,
                snapshot.auto_delete,
                snapshot.exclusive,
                snapshot.max_priority,
                snapshot.delivery_mode,
            )
        # ``_activate_channel`` remains as a test/private compatibility seam. Such
        # synthetic sessions have no validated connect snapshot, so retain the
        # historical settings fallback for them.
        delivery_mode: Literal[1, 2] = 1 if self.config.delivery_mode == 1 else 2
        return (
            self.config.durable,
            self.config.auto_delete,
            self.config.exclusive,
            self.config.max_priority,
            delivery_mode,
        )

    @property
    def backend_type(self) -> BackendType:
        """Return backend type.

        Returns:
            BackendType.RABBITMQ
        """
        return BackendType.RABBITMQ

    def _ensure_queue_exists(
        self,
        queue_name: str,
        *,
        channel: BlockingChannel | None = None,
        snapshot: _RabbitMQConnectionSnapshot | None = None,
        declared_queues: set[str] | None = None,
        generation: GenerationRecord[_RabbitMQGenerationHandles] | None = None,
        operation: str = "declare",
    ) -> None:
        """Ensure RabbitMQ queue exists.

        Declares the queue idempotently. After the first successful declare
        in a session, subsequent calls are skipped — re-declaring with
        different arguments (e.g. ``x-max-priority``) raises
        ``PRECONDITION_FAILED`` and kills the channel.

        Args:
            queue_name: Name of the queue.

        Raises:
            QueueError: If queue declaration fails. The message includes
                recovery guidance when ``PRECONDITION_FAILED`` is detected.
        """
        _validate_key_name(queue_name, "queue_name")
        target_channel = self._channel if channel is None else channel
        target_declared = (
            self._declared_queues if declared_queues is None else declared_queues
        )
        if target_channel is None:
            msg = "Not connected to RabbitMQ"
            raise QueueError(
                msg,
                queue_name=queue_name,
                operation="declare",
            )
        if queue_name in target_declared:
            return
        durable, auto_delete, exclusive, max_priority, _delivery_mode = (
            self._queue_policy_locked(snapshot)
        )
        try:
            target_channel.queue_declare(
                queue=queue_name,
                durable=durable,
                auto_delete=auto_delete,
                exclusive=exclusive,
                arguments={"x-max-priority": max_priority},
            )
        except AMQPError as e:
            error_text = str(e)
            if "PRECONDITION_FAILED" in error_text or "PRECONDITION" in error_text:
                msg = (
                    f"Queue {queue_name} exists with incompatible arguments: {e}. "
                    f"Drop the queue first or align config "
                    f"(durable={durable}, "
                    f"auto_delete={auto_delete}, "
                    f"exclusive={exclusive}, "
                    f"x-max-priority={max_priority})."
                )
            else:
                msg = f"Failed to declare queue {queue_name}: {e}"
            raise QueueError(
                msg,
                queue_name=queue_name,
                operation="declare",
            ) from e
        if generation is not None and not self._generation_is_current(generation):
            raise QueueError(
                "RabbitMQ connection changed during publish.",
                queue_name=queue_name,
                operation=operation,
            )
        target_declared.add(queue_name)

    # QueueBackend implementation
    @queue_operation_error_boundary(
        "push",
        "Failed to push RabbitMQ message.",
        safe_messages=_RABBITMQ_SAFE_QUEUE_MESSAGES,
        validator=_validate_queue_push_arguments,
    )
    def push(self, queue_name: str, item: bytes, priority: float = 0.0) -> None:
        """Push item to priority queue.

        Args:
            queue_name: Name of the queue.
            item: Item to push (bytes).
            priority: Priority value (higher = more urgent, max 255).

        Raises:
            QueueError: If the push operation fails.
            ValueError: If queue_name contains invalid characters.
        """
        self._push_with_durability(queue_name, item, priority)

    @_rabbitmq_durable_push_error_boundary
    def _push_with_durability(
        self,
        queue_name: str,
        item: bytes,
        priority: float = 0.0,
        *,
        require_durable: bool = False,
    ) -> _QueuePushReceipt:
        """Publish and classify durability under one delivery-session lock.

        Publisher confirmation proves broker acceptance, not persistence.  A
        worker-crash durable receipt additionally requires the exact connected
        generation to use a durable, non-auto-delete, non-exclusive queue and
        persistent messages.  Synthetic/private sessions without a validated
        connection snapshot are therefore always classified as volatile.
        """
        _validate_key_name(queue_name, "queue_name")
        with self._lease_generation("push", queue_name) as generation:
            if generation is None:
                raise QueueError(
                    "Not connected to RabbitMQ",
                    queue_name=queue_name,
                    operation="push",
                )
            handles = generation.value
            with self._delivery_lock:
                snapshot = handles.snapshot
                durable = (
                    snapshot is not None
                    and snapshot.durable is True
                    and snapshot.auto_delete is False
                    and snapshot.exclusive is False
                    and snapshot.delivery_mode == 2
                )
                if require_durable and not durable:
                    raise _DurablePushRequired
                channel = handles.channel
                try:
                    self._ensure_queue_exists(
                        queue_name,
                        channel=channel,
                        snapshot=snapshot,
                        declared_queues=handles.declared_queues,
                        generation=generation,
                        operation="push",
                    )
                    _durable, _auto_delete, _exclusive, max_priority, delivery_mode = (
                        self._queue_policy_locked(snapshot)
                    )
                    clamped_priority = max(0, min(int(priority), max_priority))
                    properties = pika.BasicProperties(
                        priority=clamped_priority,
                        delivery_mode=delivery_mode,
                    )
                    confirmed: object = channel.basic_publish(
                        exchange="",
                        routing_key=queue_name,
                        body=item,
                        properties=properties,
                        mandatory=True,
                    )
                    # A teardown callback may have retired this channel after the
                    # SDK returned. Never report that ambiguous result as success.
                    if not self._generation_is_current(generation):
                        raise QueueError(
                            "RabbitMQ connection changed during publish.",
                            queue_name=queue_name,
                            operation="push",
                        )
                    if confirmed is False:
                        raise QueueError(
                            "RabbitMQ publish was not confirmed.",
                            queue_name=queue_name,
                            operation="push",
                        )
                except AMQPError as e:
                    msg = f"Failed to push to queue {queue_name}: {e}"
                    raise QueueError(
                        msg,
                        queue_name=queue_name,
                        operation="push",
                    ) from e
                return _QueuePushReceipt(worker_crash_durable=durable)

    @queue_operation_error_boundary(
        "pop",
        "Failed to pop RabbitMQ message.",
        safe_messages=_RABBITMQ_SAFE_QUEUE_MESSAGES,
        validator=_validate_pop_arguments,
    )
    def pop(self, queue_name: str, timeout: float = 0.0) -> bytes | None:
        """Pop highest priority item from queue.

        Tracks the popped delivery tag in ``_last_delivery_tag`` for the
        legacy ``ack(token=None)`` path. Prefer :meth:`pop_with_ack` under
        ``CONCURRENT_REQUESTS > 1`` — that path tracks every popped delivery
        tag in the in-flight set so ack(token) acks the *specific* message,
        not merely the last-popped one.

        Args:
            queue_name: Name of the queue.
            timeout: Seconds to wait for an item (0 = non-blocking). While
                waiting, the queue is polled in ~50ms slices until the
                deadline elapses or an item arrives.

        Returns:
            The popped item, or None if queue is empty.

        Raises:
            QueueError: If the pop operation fails.
        """
        body, _token = self._basic_get(queue_name, timeout=timeout)
        return body

    @queue_operation_error_boundary(
        "pop",
        "Failed to pop RabbitMQ message.",
        safe_messages=_RABBITMQ_SAFE_QUEUE_MESSAGES,
        validator=_validate_pop_arguments,
    )
    def pop_with_ack(
        self, queue_name: str, timeout: float = 0.0
    ) -> tuple[bytes | None, _RabbitMQAckToken | None]:
        """Pop an item together with a channel-scoped ack token.

        Records the delivery tag in the in-flight set so :meth:`ack` can
        ``basic_ack`` the specific message — correct under
        ``CONCURRENT_REQUESTS > 1`` (no single-slot overwrite, no message
        lost/skipped).

        Args:
            queue_name: Name of the queue.
            timeout: Seconds to wait for an item (0 = non-blocking). While
                waiting, the queue is polled in ~50ms slices until the
                deadline elapses or an item arrives.

        Returns:
            ``(body, token)`` where ``token`` carries the AMQP delivery tag and
            channel generation, or ``(None, None)`` when the queue is empty.

        Raises:
            QueueError: If the pop operation fails.
        """
        body, token = self._basic_get(queue_name, timeout=timeout, track_in_flight=True)
        return (body, token)

    def _track_in_flight(
        self,
        token: _RabbitMQAckToken,
        *,
        in_flight_tags: set[_RabbitMQAckToken] | None = None,
        handles: _RabbitMQGenerationHandles | None = None,
    ) -> None:
        """Add ``token`` to the diagnostic in-flight set, bounded.

        R14-E: the in-flight set is diagnostic (the broker tracks delivery
        tags — ack correctness does not depend on this set). It grows one
        entry per unacked pop, so a long-running process with slow acks (or a
        bug that never acks) would grow it unbounded. We cap it at
        :data:`_MAX_IN_FLIGHT` and warn-once on overflow. The POP ITSELF is
        never dropped — the caller still receives the message and the broker
        still tracks its delivery tag for ack.

        Args:
            token: The channel-scoped acknowledgement token to track.
        """
        with self._delivery_lock:
            target = self._in_flight_tags if in_flight_tags is None else in_flight_tags
            warned = (
                self._in_flight_overflow_warned
                if handles is None
                else handles.in_flight_overflow_warned
            )
            if len(target) < _MAX_IN_FLIGHT:
                target.add(token)
                return
            if not warned:
                if handles is None:
                    self._in_flight_overflow_warned = True
                else:
                    handles.in_flight_overflow_warned = True
                    self._in_flight_overflow_warned = True
                # The message and its broker-side acknowledgement state are already
                # established. This is diagnostics only: a broken log handler must
                # not turn a successfully claimed delivery into a failed pop.
                try:
                    logger.warning(
                        "RabbitMQ in-flight ack set at cap (%d) — further unacked pops "
                        "will not be tracked in the diagnostic set. This indicates slow "
                        "acks or an ack leak; the broker still tracks delivery tags so "
                        "ack correctness is unaffected.",
                        _MAX_IN_FLIGHT,
                    )
                except BaseException:
                    pass

    def _record_pending_delivery(
        self,
        queue_name: str,
        pending_deliveries: dict[str, int] | None = None,
    ) -> None:
        """Record one broker-unacked delivery while holding the lock."""
        target = (
            self._pending_deliveries
            if pending_deliveries is None
            else pending_deliveries
        )
        target[queue_name] = target.get(queue_name, 0) + 1

    def _settle_pending_delivery(
        self,
        queue_name: str | None,
        pending_deliveries: dict[str, int] | None = None,
    ) -> None:
        """Release one queue barrier count after a confirmed settlement."""
        if queue_name is None:
            return
        target = (
            self._pending_deliveries
            if pending_deliveries is None
            else pending_deliveries
        )
        pending = target.get(queue_name, 0)
        if pending <= 1:
            target.pop(queue_name, None)
        else:
            target[queue_name] = pending - 1

    def _basic_get(
        self,
        queue_name: str,
        *,
        timeout: float = 0.0,
        track_in_flight: bool = False,
    ) -> tuple[bytes | None, _RabbitMQAckToken | None]:
        """Fetch one message via ``basic_get(auto_ack=False)``.

        Shared by :meth:`pop` and :meth:`pop_with_ack` so channel validation,
        queue declaration, and error wrapping live in one place.

        Args:
            queue_name: Name of the queue.
            track_in_flight: When True (pop_with_ack path), add the delivery
                token to the in-flight set so ack(token) can ack it. When False
                (legacy pop path), only set ``_last_delivery_tag``.

        Returns:
            ``(body, token)``. ``body`` is ``None`` when the queue is empty.

        Raises:
            QueueError: If the get fails at the AMQP layer.
        """
        _validate_key_name(queue_name, "queue_name")
        timeout = normalize_pop_timeout(timeout)
        deadline = time.monotonic() + timeout if timeout > 0 else None
        with self._lease_generation("pop", queue_name) as generation:
            if generation is None:
                raise QueueError(
                    "Not connected to RabbitMQ",
                    queue_name=queue_name,
                    operation="pop",
                )
            handles = generation.value
            channel_generation = handles.channel_generation
            channel = handles.channel
            try:
                while True:
                    with self._delivery_lock:
                        if not self._generation_is_current(generation):
                            raise QueueError(
                                "RabbitMQ connection changed while waiting for a message",
                                queue_name=queue_name,
                                operation="pop",
                            )
                        self._ensure_queue_exists(
                            queue_name,
                            channel=channel,
                            snapshot=handles.snapshot,
                            declared_queues=handles.declared_queues,
                            generation=generation,
                            operation="pop",
                        )
                        method_frame, _header_frame, body = channel.basic_get(
                            queue=queue_name,
                            auto_ack=False,
                        )
                        if method_frame:
                            delivery_tag = method_frame.delivery_tag
                            # A decoded Basic.GetOk always carries a delivery
                            # tag; the stub only exposes it as optional.
                            assert delivery_tag is not None
                            token = _RabbitMQAckToken(
                                delivery_tag,
                                channel_generation,
                                queue_name,
                                generation_key=generation.key,
                            )
                            self._record_pending_delivery(
                                queue_name, handles.pending_deliveries
                            )
                            if track_in_flight:
                                self._track_in_flight(
                                    token,
                                    in_flight_tags=handles.in_flight_tags,
                                    handles=handles,
                                )
                            else:
                                handles.last_delivery_tag = delivery_tag
                                handles.last_delivery_queue = queue_name
                            if not self._generation_is_current(generation):
                                raise QueueError(
                                    "RabbitMQ connection changed while waiting for a message",
                                    queue_name=queue_name,
                                    operation="pop",
                                )
                            # Keep compatibility mirrors coherent only while this
                            # exact generation still owns the live mirrors.
                            if self._mirrors_belong_to_handles_locked(handles):
                                self._last_delivery_tag = handles.last_delivery_tag
                                self._last_delivery_queue = handles.last_delivery_queue
                            return (body, token)
                    if deadline is None:
                        return (None, None)
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return (None, None)
                    with self._delivery_lock:
                        if not self._generation_is_current(generation):
                            raise QueueError(
                                "RabbitMQ connection changed while waiting for a message",
                                queue_name=queue_name,
                                operation="pop",
                            )
                        handles.connection.process_data_events(
                            time_limit=min(0.05, remaining)
                        )
            except AMQPError as e:
                msg = f"Failed to pop from queue {queue_name}: {e}"
                raise QueueError(
                    msg,
                    queue_name=queue_name,
                    operation="pop",
                ) from e

    @queue_operation_error_boundary(
        "ack",
        "Failed to ack RabbitMQ message.",
        safe_messages=_RABBITMQ_SAFE_QUEUE_MESSAGES,
    )
    def ack(self, queue_name: str, *, token: Any | None = None) -> None:
        """Ack a popped message via ``basic_ack``.

        With a current-generation token (the scheduler path under
        ``CONCURRENT_REQUESTS > 1``), acknowledge the specific message and
        remove it from the in-flight set. Tokens from a closed channel are
        ignored because delivery tags may be reused by the next channel.

        Without a ``token`` (legacy single-pop caller): ``basic_ack`` the
        tracked ``_last_delivery_tag``. Only correct for
        ``CONCURRENT_REQUESTS=1``.

        Idempotent: clears the tracked tag after acking so duplicate ack
        calls on the legacy path are safe (calling ``basic_ack`` with an
        already-acked tag raises a channel error).

        Args:
            queue_name: Queue name used for error context. A token remains bound to
                the queue from which it was issued.
            token: An opaque token from :meth:`pop_with_ack`, or ``None`` for
                the legacy last-tag path. Unknown or stale tokens are ignored.

        Raises:
            QueueError: If ``basic_ack`` fails at the AMQP layer.
        """
        if token is not None and type(token) is not _RabbitMQAckToken:
            return
        with self._lease_generation("ack", queue_name) as generation:
            if generation is None:
                return
            handles = generation.value
            with self._delivery_lock:
                if token is not None:
                    if (
                        token._completed
                        or token._settlement_in_progress
                        or token.channel_generation != handles.channel_generation
                        or (
                            token.generation_key is not None
                            and token.generation_key is not generation.key
                        )
                    ):
                        return
                    token._settlement_in_progress = True
                    try:
                        try:
                            handles.channel.basic_ack(
                                delivery_tag=token.delivery_tag, multiple=False
                            )
                        except AMQPError as e:
                            msg = f"Failed to ack RabbitMQ message: {e}"
                            raise QueueError(
                                msg, queue_name=queue_name, operation="ack"
                            ) from e
                        token._completed = True
                        handles.in_flight_tags.discard(token)
                        self._settle_pending_delivery(
                            token.queue_name, handles.pending_deliveries
                        )
                    finally:
                        token._settlement_in_progress = False
                    if not self._generation_is_current(generation):
                        raise QueueError(
                            "RabbitMQ connection changed during publish.",
                            queue_name=queue_name,
                            operation="ack",
                        )
                    return
                tag = handles.last_delivery_tag
                if tag is None:
                    return
                try:
                    handles.channel.basic_ack(delivery_tag=tag)
                except AMQPError as e:
                    msg = f"Failed to ack RabbitMQ message: {e}"
                    raise QueueError(msg, queue_name=queue_name, operation="ack") from e
                self._settle_pending_delivery(
                    handles.last_delivery_queue, handles.pending_deliveries
                )
                handles.last_delivery_tag = None
                handles.last_delivery_queue = None
                if self._mirrors_belong_to_handles_locked(handles):
                    self._last_delivery_tag = None
                    self._last_delivery_queue = None
                if not self._generation_is_current(generation):
                    raise QueueError(
                        "RabbitMQ connection changed during publish.",
                        queue_name=queue_name,
                        operation="ack",
                    )

    @queue_operation_error_boundary(
        "nack",
        "Failed to nack RabbitMQ message.",
        safe_messages=_RABBITMQ_SAFE_QUEUE_MESSAGES,
    )
    def nack(self, queue_name: str, *, token: Any | None = None) -> None:
        """Nack a popped message; requeue it for retry.

        With a current-generation token, negatively acknowledge the specific
        message. Tokens from a closed channel are ignored. Without a token,
        nack the tracked last-popped tag (legacy).

        Args:
            queue_name: Queue name used for error context. A token remains bound to
                the queue from which it was issued.
            token: An opaque token from :meth:`pop_with_ack`, or ``None``.

        Raises:
            QueueError: If ``basic_nack`` fails at the AMQP layer.
        """
        if token is not None and type(token) is not _RabbitMQAckToken:
            return
        with self._lease_generation("nack", queue_name) as generation:
            if generation is None:
                return
            handles = generation.value
            with self._delivery_lock:
                if token is not None:
                    if (
                        token._completed
                        or token._settlement_in_progress
                        or token.channel_generation != handles.channel_generation
                        or (
                            token.generation_key is not None
                            and token.generation_key is not generation.key
                        )
                    ):
                        return
                    token._settlement_in_progress = True
                    try:
                        try:
                            handles.channel.basic_nack(
                                delivery_tag=token.delivery_tag, requeue=True
                            )
                        except AMQPError as e:
                            msg = f"Failed to nack RabbitMQ message: {e}"
                            raise QueueError(
                                msg, queue_name=queue_name, operation="nack"
                            ) from e
                        token._completed = True
                        handles.in_flight_tags.discard(token)
                        self._settle_pending_delivery(
                            token.queue_name, handles.pending_deliveries
                        )
                    finally:
                        token._settlement_in_progress = False
                    if not self._generation_is_current(generation):
                        raise QueueError(
                            "RabbitMQ connection changed during publish.",
                            queue_name=queue_name,
                            operation="nack",
                        )
                    return
                tag = handles.last_delivery_tag
                if tag is None:
                    return
                try:
                    handles.channel.basic_nack(delivery_tag=tag, requeue=True)
                except AMQPError as e:
                    msg = f"Failed to nack RabbitMQ message: {e}"
                    raise QueueError(
                        msg, queue_name=queue_name, operation="nack"
                    ) from e
                self._settle_pending_delivery(
                    handles.last_delivery_queue, handles.pending_deliveries
                )
                handles.last_delivery_tag = None
                handles.last_delivery_queue = None
                if self._mirrors_belong_to_handles_locked(handles):
                    self._last_delivery_tag = None
                    self._last_delivery_queue = None
                if not self._generation_is_current(generation):
                    raise QueueError(
                        "RabbitMQ connection changed during publish.",
                        queue_name=queue_name,
                        operation="nack",
                    )

    @queue_operation_error_boundary(
        "queue_len",
        "Failed to get queue length.",
        safe_messages=_RABBITMQ_SAFE_QUEUE_MESSAGES,
        validator=_validate_queue_name_argument,
    )
    def queue_len(self, queue_name: str) -> int:
        """Get queue length.

        Args:
            queue_name: Name of the queue.

        Returns:
            Number of messages in the queue.

        Raises:
            QueueError: If the queue_len operation fails.
        """
        _validate_key_name(queue_name, "queue_name")
        with self._lease_generation("queue_len", queue_name) as generation:
            if generation is None:
                raise QueueError(
                    "Not connected to RabbitMQ",
                    queue_name=queue_name,
                    operation="queue_len",
                )
            handles = generation.value
            with self._delivery_lock:
                channel = handles.channel
                try:
                    self._ensure_queue_exists(
                        queue_name,
                        channel=channel,
                        snapshot=handles.snapshot,
                        declared_queues=handles.declared_queues,
                        generation=generation,
                        operation="queue_len",
                    )
                    result = channel.queue_declare(queue=queue_name, passive=True)
                    if not self._generation_is_current(generation):
                        raise QueueError(
                            "RabbitMQ connection changed while waiting for a message",
                            queue_name=queue_name,
                            operation="queue_len",
                        )
                except AMQPError as e:
                    msg = f"Failed to get queue length for {queue_name}: {e}"
                    raise QueueError(
                        msg, queue_name=queue_name, operation="queue_len"
                    ) from e
                return cast(int, result.method.message_count)

    @queue_operation_error_boundary(
        "clear_queue",
        "Failed to clear RabbitMQ queue.",
        safe_messages=_RABBITMQ_SAFE_QUEUE_MESSAGES,
        validator=_validate_queue_name_argument,
    )
    def clear_queue(self, queue_name: str) -> None:
        """Purge a queue only when no local delivery can resurrect old work.

        RabbitMQ's queue purge removes ready messages but not unacknowledged
        deliveries. A later nack would requeue such a pre-clear message. The
        per-queue pending counter therefore acts as a fail-closed lifecycle
        barrier: callers must settle those deliveries, or disconnect so the broker
        requeues them and then clear after reconnecting.

        Args:
            queue_name: Name of the queue.

        Raises:
            QueueError: If local deliveries are still in flight or the purge fails
                at the AMQP layer.
        """
        _validate_key_name(queue_name, "queue_name")
        with self._lease_generation("clear_queue", queue_name) as generation:
            if generation is None:
                raise QueueError(
                    "Not connected to RabbitMQ",
                    queue_name=queue_name,
                    operation="clear_queue",
                )
            handles = generation.value
            with self._delivery_lock:
                pending = handles.pending_deliveries.get(queue_name, 0)
                if pending:
                    raise QueueError(
                        "Cannot clear RabbitMQ queue while deliveries are in-flight.",
                        queue_name=queue_name,
                        operation="clear_queue",
                    )
                try:
                    self._ensure_queue_exists(
                        queue_name,
                        channel=handles.channel,
                        snapshot=handles.snapshot,
                        declared_queues=handles.declared_queues,
                        generation=generation,
                        operation="clear_queue",
                    )
                    handles.channel.queue_purge(queue=queue_name)
                    if not self._generation_is_current(generation):
                        raise QueueError(
                            "RabbitMQ connection changed while waiting for a message",
                            queue_name=queue_name,
                            operation="clear_queue",
                        )
                except AMQPError as e:
                    msg = f"Failed to clear queue {queue_name}: {e}"
                    raise QueueError(
                        msg,
                        queue_name=queue_name,
                        operation="clear_queue",
                    ) from e
