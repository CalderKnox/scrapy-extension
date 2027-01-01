"""Queue component for scrapy-extension.

This module provides a Scrapy queue component that uses backend queue interfaces.
"""

from __future__ import annotations

import base64
import binascii
import inspect
import logging
import math
import sys
import threading
import time
import warnings
from collections import deque
from collections.abc import Callable
from functools import cached_property
from typing import TYPE_CHECKING, Any, Never, cast

from scrapy.http import FormRequest, JsonRequest, Request, XmlRpcRequest

from scrapy_extension.backends._untrusted import bounded_bytes
from scrapy_extension.backends.base import JSONSerializer, QueueBackend
from scrapy_extension.core.types import (
    _safe_class_name,
    _safe_type_name,
    validate_item_byte_limit,
)
from scrapy_extension.core.types import validate_key_name as _validate_key_name
from scrapy_extension.exceptions import (
    QueueError,
    SerializationError,
    serialization_error_boundary,
)
from scrapy_extension.monitor import (
    DEFAULT_POP_RATE_WINDOW_S,
    Monitor,
    NullMonitor,
    ScrapyStatsMonitor,
)
from scrapy_extension.queue.snapshot import (
    DEFAULT_SNAPSHOT_CHUNK_BYTES,
    DEFAULT_SNAPSHOT_MAX_BYTES,
    MAX_SNAPSHOT_CHUNK_BYTES,
    MAX_SNAPSHOT_CHUNKS,
    SnapshotRepository,
    SnapshotRepositoryError,
)
from scrapy_extension.queue.strategies.base import (
    QueueStrategy,
    _BoundQueueAckToken,
    _PreparedQueuePush,
    _QueueAckToken,
    normalize_queue_timeout,
)
from scrapy_extension.queue.strategies.passthrough import PassthroughQueueStrategy
from scrapy_extension.utils._crawler_compat import crawler_late_attr
from scrapy_extension.utils._drain import bounded_drain_wait
from scrapy_extension.utils.identity import (
    DEFAULT_PROJECT_NAME,
    project_name_from_spider,
)
from scrapy_extension.utils.reactor import (
    DEFAULT_REACTOR_IO_TIMEOUT_S,
    defer_to_thread_ordered,
    reactor_is_running,
)

if TYPE_CHECKING:
    from scrapy import Spider

    from scrapy_extension.backends.connectors import ConnectionManager

logger = logging.getLogger(__name__)

#: Default serialized request limit for both push and pop (1 MiB).
DEFAULT_QUEUE_MAX_ITEM_BYTES = 1_048_576

_QUEUE_PUSH_SERIALIZATION_FAILURE = "Failed to serialize request."
_QUEUE_POP_SERIALIZATION_FAILURE = "Failed to deserialize request."
_QUEUE_PUSH_MONITOR_FAILURE = "Queue push serialization failed."
_QUEUE_POP_MONITOR_FAILURE = "Queue pop deserialization failed."
_ENVELOPE_PROJECT_FIELD = "_scrapy_extension_project"
_ENVELOPE_SPIDER_FIELD = "_scrapy_extension_spider"


class _EnvelopeIdentityMismatch(QueueError):
    """A valid request envelope belongs to another project/spider."""


class _EnvelopeIdentityUnavailable(QueueError):
    """The queue cannot read its own spider identity for envelope routing."""


_STRATEGY_CLEANUP_NOT_STARTED = "not-started"
_STRATEGY_CLEANUP_STARTED = "started"
_STRATEGY_CLEANUP_SUCCEEDED = "succeeded"
_STRATEGY_CLEANUP_FAILED = "failed"
_STRATEGY_CLEANUP_INDETERMINATE = "indeterminate"

#: R25-B/R26-A: ceiling (bytes) for a restored strategy snapshot. A corrupt or
#: malicious multi-GB blob at the snapshot key would OOM-kill worker startup
#: (``bytes(state)`` copy + ``json.loads`` full materialization) before the
#: ``except`` in :meth:`BackendQueue._restore_snapshot` can recover. 128 MiB
#: sits well above any legitimate in-process strategy state (a delay heap at
#: the ``queue_delay_max_held`` default of 100k items x ~2.7 KB/entry tops out
#: around 270 MB only when completely full; realistic held sets are far
#: smaller) and well below the memory danger zone; mirrors the push-path
#: ``max_item_bytes`` guard. R26-A raised this from the original 16 MiB, which
#: silently dropped legitimate large delay-heap snapshots on restart (persist
#: was uncapped, restore was capped → asymmetric data-loss trap).
_MAX_SNAPSHOT_BYTES = DEFAULT_SNAPSHOT_MAX_BYTES

#: Opaque payload for the private key that fences an eligible legacy snapshot
#: during an empty-state transition. Presence of the separate key, not this
#: value, is authoritative so arbitrary strategy snapshot bytes stay valid.
_EMPTY_SNAPSHOT_TOMBSTONE_MARKER = b"1"

#: Meta key carrying the backend ack token from pop → request → response → ack.
#: Atomic-pop backends set this to ``None`` (harmless); message-queue backends
#: set it to an opaque token bound to the issuing backend incarnation and
#: physical queue so the scheduler can ack the *specific* message that produced
#: this request — correct across concurrency and manager replacement.
BACKEND_ACK_TOKEN_META_KEY = "_backend_ack_token"  # noqa: S105  # nosec B105

#: Transient scheduler controls excluded from persisted envelopes and dropped
#: from wire payloads before a live request is returned.
_TRANSIENT_META_KEYS = frozenset(
    {BACKEND_ACK_TOKEN_META_KEY, "delay", "source", "skip_dupefilter_once"}
)

#: Version marker separating current base64 bodies from legacy raw UTF-8 bodies.
_BODY_CODEC_FIELD = "_scrapy_extension_body_codec"
_BODY_CODEC_BASE64_V1 = "base64-v1"

# Fixed classes only: never pass a queue-controlled dotted path to Scrapy's
# dynamic ``load_object`` request reconstruction path.
_REQUEST_CLASSES: dict[str, type[Request]] = {
    f"{request_cls.__module__}.{request_cls.__name__}": request_cls
    for request_cls in (Request, FormRequest, JsonRequest, XmlRpcRequest)
}


class _CloseOwnerToken:
    """Invocation-scoped close ownership reclaimable after its frame unwinds."""

    __slots__ = ("thread_id",)

    def __init__(self) -> None:
        self.thread_id = threading.get_ident()

    @property
    def active(self) -> bool:
        try:
            frame = sys._current_frames().get(self.thread_id)  # noqa: SLF001
        except Exception:  # noqa: BLE001 - stale close ownership is retryable
            return False
        while frame is not None:
            try:
                if frame.f_locals.get("owner_token") is self:
                    return True
            except Exception:  # noqa: BLE001 - fail toward bounded reclamation
                return False
            frame = frame.f_back
        return False


def _invalid_routing_value_description(value: object) -> str:
    """Describe invalid input without invoking an arbitrary or unbounded ``repr``."""
    return f"<{_safe_type_name(value)}>"


class BackendQueue:
    """Scrapy queue implementation using backend queue interface.

    This class wraps a QueueBackend to provide Scrapy-compatible
    queue operations for requests.

    Attributes:
        connection_manager: The connection manager for backend access.
        queue_name: The name of the queue.
        serializer: Serializer for encoding/decoding requests.
        spider: Optional spider reference for callback/errback resolution during deserialization.
    """

    #: Default depth-sampling window (U4 — see ``__init__`` depth_sample_every).
    DEFAULT_DEPTH_SAMPLE_EVERY = 100

    def __init__(
        self,
        connection_manager: ConnectionManager,
        queue_name: str,
        *,
        spider: Spider | None = None,
        project_name: str | None = None,
        allow_cross_spider: bool = False,
        legacy_body_format: str = "auto",
        queue_strategy: QueueStrategy | None = None,
        max_item_bytes: int = DEFAULT_QUEUE_MAX_ITEM_BYTES,
        monitor: Monitor | None = None,
        depth_sample_every: int = DEFAULT_DEPTH_SAMPLE_EVERY,
        pop_rate_window_s: float = DEFAULT_POP_RATE_WINDOW_S,
        wall_clock: Callable[[], float] = time.time,
        snapshot_owner: str | None = None,
        snapshot_connection_manager: ConnectionManager | None = None,
        snapshot_max_bytes: int | None = None,
        snapshot_chunk_bytes: int = DEFAULT_SNAPSHOT_CHUNK_BYTES,
        reactor_io_timeout: float = DEFAULT_REACTOR_IO_TIMEOUT_S,
    ) -> None:
        """Initialize the backend queue.

        Args:
            connection_manager: Connection manager for backend access.
            queue_name: Name of the queue.
            spider: Optional spider reference for restoring callback/errback
                functions during request deserialization.
            project_name: Project identity stamped into request envelopes. When
                omitted, Scrapy's ``BOT_NAME`` is read from the spider crawler.
            allow_cross_spider: Explicit opt-in for a deliberately shared legacy
                queue. When false, stamped envelopes for another identity are
                rejected and left available for the owning consumer.
            legacy_body_format: Interpret unmarked bodies as auto, utf8 or base64.
            queue_strategy: Optional queue-semantics strategy. When ``None``
                (default), a ``PassthroughQueueStrategy`` delegates push/pop to the
                QueueBackend unchanged — preserving the pre-strategy behavior.
            max_item_bytes: Positive built-in integer limiting each serialized
                request on push and pop. Oversize payloads raise
                ``SerializationError`` before publication or deserialization.
            monitor: Optional observability monitor. When ``None`` (default),
                resolved default-on: if ``spider.crawler.stats`` is reachable a
                :class:`~scrapy_extension.monitor.ScrapyStatsMonitor` is wired;
                otherwise a :class:`~scrapy_extension.monitor.NullMonitor` (no-op,
                no crash). Emitted hooks are additive — existing stat keys are
                unchanged.
            depth_sample_every: U4 perf — only probe real backend depth
                (``queue_len`` / ZCARD) once every N calls while the cached depth
                is non-zero; in between, return the cached depth. Default ``100``
                cuts ~25% off pop-path RTT (depth changes slowly vs pop rate; 1/100
                sampling keeps variance ~1%). ``1`` preserves the pre-U4 behavior
                (probe every call). Emptiness is always fresh: when the cached
                depth is ``0`` (or unknown) every call re-probes for real, so the
                drain surfaces on the very next call and Scrapy idle detection
                stays correct — sampling only amortizes the RPC while the queue is
                observably non-empty (the active-crawl steady state).
            pop_rate_window_s: U2 operability — rolling window (seconds) over
                which the ``queue/pop_rate_1m`` gauge is computed. Default
                :data:`~scrapy_extension.monitor.base.DEFAULT_POP_RATE_WINDOW_S`
                (60.0). Round-14 R14-C: threaded via
                ``BackendScheduler.from_settings`` so the window is tunable
                without code changes (round-12 U2 left it stuck at the default).
                This event-sampled gauge may freeze when no further pops occur;
                use ``queue/last_pop_epoch`` to derive external liveness age.
            wall_clock: Wall-clock epoch source for ``queue/last_pop_epoch``.
                Injectable for deterministic tests; defaults to :func:`time.time`.
            snapshot_owner: Optional stable worker identity used to isolate
                in-process strategy snapshots in multi-worker deployments. When
                omitted, a delimiter-safe v3 spider+queue key is used. A missing
                v3 checkpoint falls back only for a safely attributable unscoped
                pre-v3 key, then retires it after the next successful clean
                checkpoint. Multi-worker callers should keep this value stable
                across restarts and unique per worker.
            snapshot_connection_manager: Optional storage-capable connection manager
                used only to restore and persist in-process strategy snapshots.
                Queue operations continue to use ``connection_manager``. The
                caller retains ownership of this manager and must release its
                acquire after :meth:`close` completes.
            snapshot_max_bytes: Maximum logical strategy snapshot size accepted on
                both commit and restore. Defaults to 128 MiB.
            snapshot_chunk_bytes: Maximum immutable generation chunk size. Defaults
                to and cannot exceed the universal backend-safe cap of 256 KiB;
                it also must not exceed ``snapshot_max_bytes``.
            reactor_io_timeout: Caller-visible wait budget for reactor-safe
                replacement acknowledgements and bounded close drains.
                Synchronous queue operations remain synchronous when no reactor
                is running.
        """
        validate_item_byte_limit(max_item_bytes)
        self.connection_manager = connection_manager
        self.queue_name = queue_name
        self._spider = spider
        if project_name is not None and type(project_name) is not str:
            raise ValueError("project_name must be a string.")
        self._project_name = project_name or project_name_from_spider(spider)
        self._allow_cross_spider = allow_cross_spider
        if type(legacy_body_format) is not str or legacy_body_format not in (
            "auto",
            "utf8",
            "base64",
        ):
            raise ValueError("legacy_body_format must be auto, utf8 or base64.")
        self._legacy_body_format = legacy_body_format
        self.max_item_bytes = max_item_bytes
        self.depth_sample_every = max(1, depth_sample_every)
        self._pop_rate_window_s = pop_rate_window_s
        self._wall_clock = wall_clock
        if snapshot_owner is not None:
            _validate_key_name(snapshot_owner, "snapshot_owner")
        self._snapshot_owner = snapshot_owner
        self._snapshot_connection_manager = snapshot_connection_manager
        # Set when startup could not read an eligible legacy checkpoint. Until a
        # successful replacement commit, close must keep that legacy state reachable.
        self._defer_legacy_retirement = False
        # Set only after a safely attributable legacy checkpoint was restored. An
        # empty transition for a fresh queue needs no migration tombstone; an
        # empty transition after legacy restore must fence that old value before
        # any cleanup attempt.
        self._legacy_snapshot_retirement_pending = False
        # A current-format manifest is the authoritative checkpoint. If its
        # storage cannot be resolved at startup, or its manifest or chunks
        # cannot be read, a clean-start snapshot is not safe to publish: it
        # could overwrite the only recoverable copy. The fence remains set
        # until an operator explicitly authorizes a replacement via
        # ``reset_snapshot``.
        self._snapshot_persistence_fenced = False
        resolved_snapshot_max_bytes = (
            _MAX_SNAPSHOT_BYTES if snapshot_max_bytes is None else snapshot_max_bytes
        )
        resolved_snapshot_chunk_bytes = snapshot_chunk_bytes
        if (
            type(resolved_snapshot_max_bytes) is not int
            or resolved_snapshot_max_bytes < 1
            or type(resolved_snapshot_chunk_bytes) is not int
        ):
            raise ValueError("Invalid snapshot size limits.")
        if (
            snapshot_max_bytes is None
            and resolved_snapshot_chunk_bytes > resolved_snapshot_max_bytes
        ):
            resolved_snapshot_chunk_bytes = resolved_snapshot_max_bytes
        minimum_snapshot_chunk_bytes = (
            resolved_snapshot_max_bytes + MAX_SNAPSHOT_CHUNKS - 1
        ) // MAX_SNAPSHOT_CHUNKS
        if (
            resolved_snapshot_chunk_bytes < minimum_snapshot_chunk_bytes
            or resolved_snapshot_chunk_bytes > resolved_snapshot_max_bytes
            or resolved_snapshot_chunk_bytes > MAX_SNAPSHOT_CHUNK_BYTES
        ):
            raise ValueError("Invalid snapshot size limits.")
        self._snapshot_max_bytes = resolved_snapshot_max_bytes
        self._snapshot_chunk_bytes = resolved_snapshot_chunk_bytes
        self._strategy: QueueStrategy = (
            queue_strategy
            if queue_strategy is not None
            else PassthroughQueueStrategy(connection_manager)
        )
        # In-process strategies own one logical queue's state. Bind before
        # restore so a shared strategy cannot load one snapshot key and later
        # deliver those items through a different BackendQueue.
        bind_strategy = getattr(self._strategy, "bind", None)
        if callable(bind_strategy):
            bind_strategy(queue_name)
        # One BackendQueue instance represents one lifecycle generation. Closing
        # permanently stops admission on this instance; a scheduler reopen builds a
        # fresh BackendQueue around the reopened strategy.
        self._operation_gate = threading.Condition()
        # P2-3: per-thread lease accounting lives UNDER the gate (the
        # generation-gate reconcile pattern) — the previous thread-local
        # counter was released in a separate step from the shared counter and
        # an interrupt between the steps desynchronized them, wedging close.
        self._active_operation_threads: dict[int, int] = {}
        self._operation_context = threading.local()
        self._accepting_operations = True
        self._active_operations = 0
        self._close_complete = False
        self._close_in_progress = False
        self._close_attempt = 0
        self._close_owner_token: _CloseOwnerToken | None = None
        # Retain an attempt outcome until every caller that observed that exact
        # attempt has consumed it. Per-caller tokens make registration and
        # idempotent cleanup safe when process-control exceptions interrupt either.
        self._close_attempt_outcomes: dict[int, bool] = {}
        self._close_attempt_terminal: dict[int, bool] = {}
        self._close_attempt_waiters: dict[int, set[object]] = {}
        self._reactor_io_timeout = reactor_io_timeout
        self._pending_replacement_settlements: set[Any] = set()
        self._begin_close_complete = False
        self._checkpoint_complete = False
        # Destructive strategy cleanup is at-most-once. ``started`` is published
        # before invoking extension code; every later state is terminal, including
        # ``indeterminate`` when process control interrupts the call boundary.
        self._strategy_cleanup_state = _STRATEGY_CLEANUP_NOT_STARTED
        self._monitor: Monitor = (
            monitor if monitor is not None else self._resolve_monitor(spider)
        )
        # R21-B: forward the monitor to strategies that own operability gauges
        # (DelayQueueStrategy emits queue/delay_depth). Without this the strategy
        # keeps its NullMonitor default and the gauge is silently dead in
        # production. Generic getattr form (mirrors BackendPipeline) so strategies
        # without a set_monitor hook (passthrough/round_robin/throttle/...) are
        # unaffected.
        strategy_set_monitor = getattr(self._strategy, "set_monitor", None)
        if callable(strategy_set_monitor):
            strategy_set_monitor(self._monitor)
        # U4 depth-sampling state — see ``_probe_depth``. ``None`` forces the next
        # probe through to the backend; a real ``0`` is always cached verbatim so
        # emptiness is never masked by a stale non-zero value.
        self._cached_depth: int | None = None
        self._depth_probe_counter = 0
        # U2 rolling pop-rate state. A deque of ``time.monotonic()`` timestamps,
        # one per pop, evicted from the left on every pop to drop entries older
        # than ``_pop_rate_window_s``. Cheap: each pop is an append + amortized
        # popleft (older entries batch-evict only when the window advances). The
        # rate itself is only computed + emitted on the same sampling cadence as
        # the depth probe (``depth_sample_every``) — keeps the hot path O(1) and
        # avoids per-pop stat RPCs, mirroring the U4 perf discipline. ``deque``
        # is thread-safe for append/popleft at the CPython level (GIL-protected),
        # matching the existing single-thread-per-worker Scrapy engine model; the
        # scheduler drives pop serially per worker.
        # ``_pop_rate_window_s`` is set from the constructor kwarg (R14-C thread).
        # Pop monitoring runs after the operation lease is released, so
        # concurrent pop callers can execute it simultaneously. Serialize the
        # rolling-window deque, cadence counter, and rate snapshot with a
        # dedicated lock (never held across a monitor callback).
        self._pop_rate_lock = threading.Lock()
        self._pop_timestamps: deque[float] = deque()
        # U2 pop-rate sampling counter — independent of ``_depth_probe_counter``
        # (which resets on every real probe, so it can't be reused to gate the
        # rate emission). Counts pops since the last rate emission; emits once
        # per ``depth_sample_every`` pops, aligned to the same perf cadence as
        # the depth probe so both operability signals ride the same sampling.
        self._pop_rate_counter = 0
        # Initiative #3: restore in-process strategy state (e.g. Delay's held
        # heap) from a prior-shutdown snapshot. Best-effort — storage-incapable
        # backends and missing snapshots are silent no-ops; failures log + start
        # clean rather than crash startup.
        open_strategy = getattr(self._strategy, "open", None)
        if callable(open_strategy):
            open_strategy()
        self._restore_snapshot()

    @property
    def spider(self) -> Spider | None:
        """Optional spider reference for callback/errback resolution during
        deserialization.

        Matches the class ``Attributes`` contract. ``None`` when the queue was
        constructed without a spider (settings-driven early setup); envelope
        fencing and callback/errback resolution then degrade exactly as they
        do for a spider-less constructor call. Read-only.
        """
        return self._spider

    @property
    def serializer(self) -> JSONSerializer:
        """Serializer for encoding/decoding requests.

        Lazy-initialized on first access (same cached instance the queue's
        own push/pop paths use) and read-only.
        """
        return self._serializer

    def set_monitor(
        self, monitor: Monitor, *, pop_rate_window_s: float | None = None
    ) -> None:
        """Replace the queue monitor and forward it to monitor-aware strategies.

        Args:
            monitor: New monitor instance for this queue.
            pop_rate_window_s: Optional replacement rolling window (seconds)
                for the ``queue/pop_rate_1m`` gauge. ``None`` (default) keeps
                the construction-time window so every existing caller is
                unaffected. Passing a value applies it with the same semantics
                as the constructor (plain assignment; validation happens
                upstream at setting-parse time). R141-F10: without this knob,
                the early-setup NullMonitor -> ScrapyStatsMonitor upgrade left
                the window frozen at the constructor default, making
                ``SCRAPY_MONITOR_POP_RATE_WINDOW_S`` dead on that path.
        """
        self._monitor = monitor
        if pop_rate_window_s is not None:
            self._pop_rate_window_s = pop_rate_window_s
        strategy_set_monitor = getattr(self._strategy, "set_monitor", None)
        if callable(strategy_set_monitor):
            strategy_set_monitor(monitor)

    @cached_property
    def _serializer(self) -> JSONSerializer:
        """Lazy-initialized JSON serializer."""
        return JSONSerializer()

    def _request_to_dict(self, request: Request) -> dict[str, Any]:
        """Convert a Request to a dictionary.

        The body is base64-encoded (pure ASCII) so binary POST bodies round-trip
        losslessly through JSON + UTF-8. The previous UTF-8/latin-1 fallback
        corrupted non-ASCII bodies because Scrapy's request_from_dict re-encodes
        the string as UTF-8 — different bytes than the original latin-1 decode.

        Args:
            request: The Request to convert.

        Returns:
            Dictionary representation of the request.
        """
        # Scrapy's public conversion is the source of truth for callback/errback
        # resolution and the ``_class`` discriminator used by request subclasses.
        # It fails fast when a callback is not an instance method of ``self._spider``
        # instead of enqueueing a payload that can only fail during pop.
        request_dict = request.to_dict(spider=self._spider)
        request_class = request_dict.get("_class")
        if request_class is not None and request_class not in _REQUEST_CLASSES:
            raise ValueError(f"Unsupported queued request class: {request_class!r}")
        # Mirror the pop-side dunder/empty rejection so push fails fast instead
        # of enqueueing a payload that can only be rejected (and poison-dropped)
        # during deserialization.
        for field in ("callback", "errback"):
            method_name = request_dict.get(field)
            if isinstance(method_name, str):
                if method_name.startswith("__"):
                    raise ValueError(
                        f"Request {field} {method_name!r} must not be a dunder method"
                    )
                if not method_name:
                    raise ValueError(
                        f"Request {field} must not be an empty method name"
                    )

        # Strip transient scheduler controls from the serialized meta. Ack tokens
        # are opaque and often non-JSON-serializable; delay/source are consumed by
        # push and must not reappear after a persisted queue round-trip, otherwise
        # retries re-apply the original routing policy. This copy is non-mutating:
        # push consumes delay/source from the live request after serialization, and
        # the live ack token remains available to the response signal handlers.
        serialized_meta = {
            k: v for k, v in request.meta.items() if k not in _TRANSIENT_META_KEYS
        }

        # ``Headers.to_unicode_dict`` joins repeated values with commas. That is
        # irreversible for headers such as Set-Cookie, whose values must remain
        # separate. Header names are ASCII by the HTTP grammar; values stay bytes
        # and are handled losslessly by JSONSerializer's tagged-bytes codec.
        request_dict["headers"] = {
            name.decode("ascii"): list(values)
            for name, values in request.headers.items()
        }
        request_dict["meta"] = serialized_meta
        # Push/pop parity: never enqueue a request whose own fields are
        # deterministically rejected as malformed wire types during pop (for
        # example a bool priority or non-boolean dont_filter accepted by Scrapy's
        # permissive Request constructor). Body is still raw bytes here; it is
        # base64-encoded only after validation passes.
        self._validate_request_dict(request_dict)

        body_value = None
        if request.body:
            body_value = base64.b64encode(request.body).decode("ascii")
        request_dict["body"] = body_value
        spider_name = getattr(self._spider, "name", None)
        if isinstance(spider_name, str) and spider_name:
            request_dict[_ENVELOPE_PROJECT_FIELD] = self._project_name
            request_dict[_ENVELOPE_SPIDER_FIELD] = spider_name
        if body_value is not None:
            request_dict[_BODY_CODEC_FIELD] = _BODY_CODEC_BASE64_V1
        return request_dict

    @serialization_error_boundary(
        _QUEUE_PUSH_SERIALIZATION_FAILURE,
        serializer="json",
    )
    def push(self, request: Request, priority: float = 0.0) -> None:
        """Push a request to the queue.

        .. breaking:: R14-F (retry + delay/source storm prevention)
            The ``delay`` and ``source`` keys are read from ``request.meta`` and
            then **popped** (consumed) after the queue strategy accepts the item.
            Pre-fix they were read but left in place, so when Scrapy's retry
            middleware re-queued the *same* request object (carrying the same
            meta), the original delay was re-applied — potentially forever
            (retry + delay storm), and the source tag was pinned to the retry
            (defeating round-robin fairness on the retry path).

            **Migration:** callers that push the same request object more than
            once AND want ``delay`` / ``source`` to apply on each push must
            re-set ``request.meta['delay']`` / ``request.meta['source']``
            between pushes. The common case (push once, retry middleware owns
            the re-push) is fixed for free by this consumption.

        Args:
            request: The Scrapy request to push.
            priority: Priority of the request (higher = more urgent).

        Raises:
            SerializationError: If the request cannot be serialized.
        """
        try:
            self._push_with_durability(request, priority)
        except BaseException:
            request = None  # type: ignore[assignment]
            priority = 0.0
            raise

    # Preserve the stable public hook identity so scheduler dispatch cannot
    # bypass a direct class-level monkeypatch of ``BackendQueue.push``.
    _scheduler_protocol_push = push

    @serialization_error_boundary(
        _QUEUE_PUSH_SERIALIZATION_FAILURE,
        serializer="json",
        monitor_operation="push",
        monitor_messages=(_QUEUE_PUSH_MONITOR_FAILURE,),
        logger=logger,
    )
    def _push_with_durability(
        self,
        request: Request,
        priority: float = 0.0,
        *,
        _preserve_post_commit_marker: bool = False,
    ) -> bool:
        """Push and report durability to the bundled scheduler.

        ``push`` intentionally retains its stable ``None`` return contract. This
        package-private extension lets :class:`BackendScheduler` decide whether a
        persistent dedup marker is safe after a strategy accepts into process-local
        state.
        """
        contexts = getattr(self._operation_context, "push_commits", None)
        if contexts is None:
            contexts = []
            self._operation_context.push_commits = contexts
        if not contexts:
            self._operation_context.post_commit_push = False
        context_depth = len(contexts)
        post_commit_interruption = False
        try:
            # Append inside the protected region and reconcile by depth so a
            # control-flow interruption during publication cannot strand a stale
            # context entry for the next operation on this thread.
            contexts.append(False)
            self._begin_operation("push")
            try:
                result = self._push(request, priority)
            finally:
                self._end_operation()
            self._emit_push_monitor(priority)
            return result
        except BaseException as error:
            if len(contexts) > context_depth and contexts[-1]:
                post_commit_interruption = True
                if _preserve_post_commit_marker:
                    self._operation_context.post_commit_push = True
            # Mirror the pop seam (R144 P2-4) at this shared commit boundary:
            # the scheduler invokes this method directly, so counting push
            # failures here covers both entrypoints exactly once. Deserialization
            # failures keep their own redacted monitor signal.
            if isinstance(error, Exception) and not isinstance(
                error, SerializationError
            ):
                self._notify_operation_error("push", error)
            request = None  # type: ignore[assignment]
            priority = 0.0
            result = False
            raise
        finally:
            if len(contexts) > context_depth:
                contexts.pop()
            if not contexts and not (
                _preserve_post_commit_marker and post_commit_interruption
            ):
                self._operation_context.post_commit_push = False

    def _push(self, request: Request, priority: float) -> bool:
        """Execute an admitted push operation."""
        try:
            replacement_ack_token = request.meta.get(BACKEND_ACK_TOKEN_META_KEY)
            raw_delay = request.meta.get("delay", 0.0)
            try:
                delay_type_valid = not isinstance(raw_delay, bool) and isinstance(
                    raw_delay, (int, float)
                )
            except Exception:
                delay_type_valid = False
            if not delay_type_valid:
                error = QueueError(
                    "Invalid queue delay "
                    f"{_invalid_routing_value_description(raw_delay)}: expected a finite number >= 0",
                    queue_name=self.queue_name,
                    operation="push",
                )
                self._terminate_invalid_replacement(request, replacement_ack_token)
                raise error
            delay = 0.0
            delay_error: Exception | None = None
            try:
                delay = float(raw_delay or 0.0)
            except Exception as caught_error:
                # Finish this exception suite before acknowledging/logging the rejected
                # replacement. Either hook can be application-provided and must not
                # observe the conversion failure through ``sys.exc_info()``. Catch the
                # full Exception range because a numeric subclass hook (__float__,
                # __bool__) may raise anything, not only builtin conversion errors.
                delay_error = caught_error
            if delay_error is not None:
                error = QueueError(
                    "Invalid queue delay "
                    f"{_invalid_routing_value_description(raw_delay)}: expected a finite number >= 0",
                    queue_name=self.queue_name,
                    operation="push",
                )
                self._terminate_invalid_replacement(request, replacement_ack_token)
                del delay_error
                raise error from None
            if not math.isfinite(delay) or delay < 0:
                error = QueueError(
                    "Invalid queue delay "
                    f"{_invalid_routing_value_description(raw_delay)}: expected a finite number >= 0",
                    queue_name=self.queue_name,
                    operation="push",
                )
                self._terminate_invalid_replacement(request, replacement_ack_token)
                raise error
            try:
                valid_priority = (
                    not isinstance(priority, bool)
                    and isinstance(priority, (int, float))
                    and math.isfinite(priority)
                )
            except Exception:
                # User-defined numeric subclasses may raise arbitrary exceptions from
                # float conversion inside math.isfinite; classify them as invalid.
                valid_priority = False
            if not valid_priority:
                error = QueueError(
                    "Invalid queue priority "
                    f"{_invalid_routing_value_description(priority)}: expected a finite number",
                    queue_name=self.queue_name,
                    operation="push",
                )
                self._terminate_invalid_replacement(request, replacement_ack_token)
                raise error
            raw_source = request.meta.get("source", "default")
            source = ""
            source_error: Exception | None = None
            try:
                source = str(raw_source or "default")
            except Exception as caught_error:
                # See the delay-normalization path above: external cleanup must run
                # only after the raw conversion failure has unwound from this frame.
                source_error = caught_error
            if source_error is not None:
                error = QueueError(
                    f"Invalid queue source of type {_safe_type_name(raw_source)}",
                    queue_name=self.queue_name,
                    operation="push",
                )
                self._terminate_invalid_replacement(request, replacement_ack_token)
                del source_error
                raise error from None
            if isinstance(self._strategy, QueueStrategy):
                prepared_push = self._strategy._prepare_push(
                    self.queue_name,
                    priority=priority,
                    delay=delay,
                    source=source,
                )
            else:
                # Legacy duck-typed strategies remain usable for ordinary pushes, but
                # their historical ``is_push_durable`` claim is not commit evidence.
                def publish_legacy(item: bytes) -> None:
                    try:
                        self._strategy.push(
                            self.queue_name,
                            item,
                            priority=priority,
                            delay=delay,
                            source=source,
                        )
                    except BaseException:
                        item = b""
                        raise

                prepared_push = _PreparedQueuePush.local(
                    queue_name=self.queue_name,
                    strategy_name=_safe_type_name(self._strategy),
                    publish=publish_legacy,
                )

            if replacement_ack_token is not None and not prepared_push.backend_route:
                # A source delivery can be terminated only after its replacement crosses
                # a crash-durable boundary. Delay/time-wheel holding state, round-robin
                # deques, and ring buffers are process-local; accepting into them and then
                # acking the broker source creates a deterministic hard-crash loss window.
                # Fail closed before serialization or strategy mutation. The scheduler
                # keeps the source token unresolved, rolls back any dedup reservation, and
                # broker redelivery can retry under a durable strategy/configuration.
                self._inc_stat("scheduler/queue/volatile_replacement_rejected")
                raise QueueError(
                    "Cannot transfer a broker source delivery through the selected "
                    f"{_safe_type_name(self._strategy)} route because it is not "
                    "worker-crash durable",
                    queue_name=self.queue_name,
                    operation="push",
                )
            serialization_failed = False
            try:
                request_dict = self._request_to_dict(request)
                data = bounded_bytes(
                    self._serializer.serialize(request_dict), self.max_item_bytes
                )
            except Exception:
                # Do not terminate a replacement from this suite. Acknowledgement and
                # stats hooks are externally extensible and would otherwise receive the
                # raw request-conversion failure through ``sys.exc_info()``.
                serialization_failed = True
            if serialization_failed:
                self._terminate_invalid_replacement(request, replacement_ack_token)
                raise SerializationError(
                    _QUEUE_PUSH_MONITOR_FAILURE,
                    serializer="json",
                ) from None

            if data is None:
                self._inc_stat("scheduler/queue/oversize_dropped")
                self._terminate_invalid_replacement(request, replacement_ack_token)
                raise SerializationError(
                    _QUEUE_PUSH_SERIALIZATION_FAILURE,
                    serializer="json",
                )

            # R14-F: after a successful strategy push, consume delay/source so a re-pushed
            # retry (Scrapy retry middleware re-queues the same request object with
            # the same meta) does NOT re-apply the original delay indefinitely
            # (retry + delay storm) and is not pinned to the original source tag
            # (which would defeat round-robin fairness on the retry path). Callers
            # that want delay/source on every push must re-set them between pushes
            # — see the breaking-change note in the docstring.
            push_is_durable = prepared_push.commit(
                data,
                require_durable=replacement_ack_token is not None,
            )
            contexts = getattr(self._operation_context, "push_commits", None)
            if contexts:
                contexts[-1] = True
            if replacement_ack_token is not None and push_is_durable is not True:
                # Defense in depth for a malformed custom prepared route. The item may
                # have been published, so keep the source unresolved and permit replay;
                # never acknowledge it or promote an unknown result to durable proof.
                self._inc_stat("scheduler/queue/volatile_replacement_rejected")
                raise QueueError(
                    "Queue push returned no valid worker-crash durability receipt",
                    queue_name=self.queue_name,
                    operation="push",
                )
            # Routing controls are consumed only after the enqueue commits. If the
            # strategy/backend rejects the push, the caller can retry the same Request
            # without silently losing its delay or source semantics.
            request.meta.pop("delay", None)
            request.meta.pop("source", None)
            if replacement_ack_token is not None:
                # This push already owns an operation lease. Keep the source settlement
                # behind the commit boundary. Group child tokens only record completion;
                # their group performs the broker settlement through the scheduler's
                # adapter, so invoking them here is reactor-safe and registers that
                # authoritative operation before this push returns.
                if reactor_is_running() and not getattr(
                    replacement_ack_token,
                    "_reactor_safe_settlement",
                    False,
                ):
                    self._schedule_replacement_ack(request, replacement_ack_token)
                else:
                    replacement_ack_failed = False
                    try:
                        self._ack(token=replacement_ack_token)
                    except Exception:  # noqa: BLE001 - replacement is already committed
                        # The strategy push is the commit boundary. Reclassifying this
                        # as a failed enqueue makes the scheduler roll back its dedup
                        # reservation and can let the broker's source redelivery publish
                        # a second replacement. Keep the token unresolved, report the
                        # terminal failure, and return success for the durable replacement.
                        replacement_ack_failed = True
                    else:
                        if (
                            request.meta.get(BACKEND_ACK_TOKEN_META_KEY)
                            is replacement_ack_token
                        ):
                            request.meta.pop(BACKEND_ACK_TOKEN_META_KEY, None)
                    if replacement_ack_failed:
                        self._record_replacement_ack_failure()
            return push_is_durable
        except BaseException:
            request = None  # type: ignore[assignment]
            priority = 0.0
            replacement_ack_token = None
            raw_delay = None
            delay_error = None
            raw_source = None
            source = ""
            source_error = None
            request_dict = None
            data = None
            prepared_push = None
            publish_legacy = None
            raise

    def _emit_push_monitor(self, priority: float) -> None:
        """Observe a committed push after releasing the operation gate."""
        monitor_failed = False
        try:
            self._monitor.on_push(self.queue_name, priority)
        except Exception:  # noqa: BLE001 - enqueue has already committed
            monitor_failed = True
        if monitor_failed:
            try:
                logger.debug("monitor.on_push raised; ignored")
            except BaseException:
                pass

    @serialization_error_boundary(
        _QUEUE_POP_SERIALIZATION_FAILURE,
        serializer="json",
        monitor_operation="pop",
        monitor_messages=(_QUEUE_POP_MONITOR_FAILURE,),
        logger=logger,
    )
    def pop(self, timeout: float = 0.0) -> Request | None:
        """Pop a request from the queue.

        Calls the backend's ``pop_with_ack`` and injects the returned ack token
        into ``request.meta["_backend_ack_token"]`` so the scheduler can ack the
        *specific* message that produced this request — correct under
        ``CONCURRENT_REQUESTS > 1``. For atomic-pop backends the token is
        ``None`` (harmless). The scheduler reads it on ``response_received`` /
        ``spider_error`` and forwards it to :meth:`BackendQueue.ack` /
        :meth:`BackendQueue.nack`.

        Args:
            timeout: Seconds to wait for an item (0 = non-blocking).

        Returns:
            The popped request, or None if the queue is empty.

        Raises:
            SerializationError: If the request cannot be deserialized.
        """
        self._begin_operation("pop")
        result: Request | None = None
        processing_failure: BaseException | None = None
        ack_token: Any | None = None
        raw_payload: bytes | None = None
        try:
            timeout_invalid = False
            normalized_timeout = 0.0
            try:
                normalized_timeout = normalize_queue_timeout(timeout)
            except ValueError:
                timeout_invalid = True
            if timeout_invalid:
                timeout = 0.0
                raise QueueError(
                    "timeout must be a finite non-negative number",
                    queue_name=self.queue_name,
                    operation="pop",
                )
            try:
                data, ack_token = self._read_pop(normalized_timeout)
            except BaseException as exc:
                processing_failure = exc
            else:
                raw_payload = data
                try:
                    result = self._process_pop(data, ack_token)
                except BaseException as exc:
                    processing_failure = exc
            # An interrupted atomic delivery must be returned before close can
            # checkpoint. Empty polls and broker deliveries need no repush.
            if result is not None and ack_token is None:
                return self._finish_pop_result(
                    result, processing_failure, raw_payload=raw_payload
                )
        finally:
            self._end_operation()
        return self._finish_pop_result(
            result,
            processing_failure,
            raw_payload=raw_payload,
            ack_token=ack_token,
        )

    def _pop(self, timeout: float) -> Request | None:
        """Execute a pop operation without an operation gate."""
        processing_failure: BaseException | None = None
        result: Request | None = None
        ack_token: Any | None = None
        raw_payload: bytes | None = None
        try:
            data, ack_token = self._read_pop(timeout)
        except BaseException as exc:
            processing_failure = exc
        else:
            raw_payload = data
            try:
                result = self._process_pop(data, ack_token)
            except BaseException as exc:
                processing_failure = exc
        return self._finish_pop_result(
            result,
            processing_failure,
            raw_payload=raw_payload,
            ack_token=ack_token,
        )

    def _read_pop(self, timeout: float) -> tuple[bytes | None, Any | None]:
        """Validate the delivery token, then freeze a bounded payload for decode and recovery."""
        data, ack_token = self._pop_with_ack(timeout)
        if ack_token is not None and not isinstance(ack_token, _BoundQueueAckToken):
            # A custom strategy that consumes a deferred-ack backend but returns the
            # raw broker token cannot prove which backend incarnation issued it.
            # Fail closed before processing: the source remains unacked and can be
            # redelivered, rather than a late completion being sent to a replacement
            # backend. Built-in backend-delegating strategies all use the binding
            # helpers; in-process strategies return no token.
            backend = self.connection_manager.get_queue_backend()
            wrapped_backend = getattr(backend, "_backend", None)
            capability_backend = (
                wrapped_backend
                if isinstance(wrapped_backend, QueueBackend)
                else backend
            )
            if getattr(capability_backend, "requires_ack", False) is True:
                raise QueueError(
                    "queue strategy returned an unbound deferred-ack token; custom "
                    "strategies must use QueueStrategy._pop_backend_with_ack() or "
                    "_pop_backend_instance_with_ack()",
                    queue_name=self.queue_name,
                    operation="pop",
                )
        if data is None:
            return None, ack_token

        # Freeze before either pop path retains the payload for recovery. An
        # interrupted monitor must return exactly the bytes the decoder saw.
        try:
            data = bounded_bytes(data, self.max_item_bytes)
        except TypeError:
            # An unsupported delivery type is malformed, not an oversize item.
            # Release it and unwind the failure before invoking settlement hooks.
            data = None
        else:
            if data is not None:
                return data, ack_token
            self._inc_stat("scheduler/queue/oversize_dropped")
        self._reject_malformed_delivery(ack_token)

    def _reject_malformed_delivery(self, ack_token: Any | None) -> Never:
        """Terminate deterministic poison once, while the pop lease is held."""
        terminated = True
        if ack_token is not None:
            try:
                # Nacking the same bytes indefinitely can pin a partition.
                self._ack(token=ack_token)
            except Exception:
                terminated = False
        if terminated:
            self._inc_stat("scheduler/queue/poison_dropped")
        else:
            try:
                logger.error("Failed to acknowledge malformed payload")
            except BaseException:
                pass
        raise SerializationError(
            _QUEUE_POP_MONITOR_FAILURE, serializer="json"
        ) from None

    def _emit_pop_monitor(self) -> None:
        """Observe a pop attempt while protecting any atomic recovery."""
        # Emit on every pop call — ``queue/pop_attempt_count`` (R14-D rename) is
        # the consumer-liveness signal (pop attempts per second), independent of
        # whether an item was returned. A worker popping an empty queue is itself
        # operability signal.
        pop_monitor_failed = False
        try:
            self._monitor.on_pop(self.queue_name)
        except Exception:  # noqa: BLE001 - atomic backends already removed the item
            pop_monitor_failed = True
        if pop_monitor_failed:
            try:
                logger.debug("monitor.on_pop raised; ignored")
            except BaseException:
                pass
        # Additive wall-clock liveness primitive. Unlike the sampled pop-rate
        # gauge this epoch remains useful after events stop: an external observer
        # computes ``now - last_pop_epoch`` without a queue-owned timer thread.
        last_pop_monitor_failed = False
        try:
            self._monitor.on_last_pop_epoch(self._wall_clock())
        except Exception:  # noqa: BLE001 - telemetry cannot alter the pop result
            last_pop_monitor_failed = True
        if last_pop_monitor_failed:
            try:
                logger.debug("monitor.on_last_pop_epoch raised; ignored")
            except BaseException:
                pass
        # U2 operability: record this pop into the rolling window, then emit the
        # derived rate on the same sampling cadence as the depth probe below —
        # keeps the hot path O(1) amortized and avoids per-pop stat RPCs. A
        # monotonic clock is used so wall-clock skew can't corrupt the window.
        with self._pop_rate_lock:
            self._record_pop_timestamp_locked()
            self._pop_rate_counter += 1
            pop_rate_due = self._pop_rate_counter >= self.depth_sample_every
            if pop_rate_due:
                self._pop_rate_counter = 0
        if pop_rate_due:
            pop_rate_monitor_failed = False
            try:
                self._emit_pop_rate()
            except Exception:  # noqa: BLE001
                pop_rate_monitor_failed = True
            if pop_rate_monitor_failed:
                try:
                    logger.debug("monitor.on_pop_rate raised; ignored")
                except BaseException:
                    pass
        # Sample depth after each pop — this is the backpressure signal (architect's
        # #1 operability gap). Cheaper than a periodic timer and aligns the sample
        # with an event that already touched the backend. U4: routed through
        # ``_probe_depth`` so the real ``queue_len`` RPC only fires once per
        # ``depth_sample_every`` pops; cached value fills the gaps. Guarded so a
        # depth-sampling failure can never break a successful pop.
        depth_monitor_failed = False
        depth_sample_ready = False
        sampled_depth = 0
        try:
            # Backend depth I/O must stay inside an admitted operation lease: a
            # monitor hook may have closed the queue, and close's drain must wait
            # for any probe that is already running.
            self._begin_operation("pop-depth")
        except QueueError:
            pass
        else:
            try:
                sampled_depth = self._probe_depth()
                depth_sample_ready = True
            except Exception:  # noqa: BLE001
                depth_monitor_failed = True
            finally:
                self._end_operation()
        if depth_sample_ready:
            try:
                self._monitor.on_queue_depth(self.queue_name, sampled_depth)
            except Exception:  # noqa: BLE001
                depth_monitor_failed = True
        if depth_monitor_failed:
            try:
                logger.debug("monitor.on_queue_depth raised; ignored")
            except BaseException:
                pass

    def _repush_after_failed_pop(
        self, data: bytes, priority: float
    ) -> BaseException | None:
        """Return an undelivered atomic payload to the queue with bounded retry."""
        first_error: BaseException | None = None
        for _attempt in range(3):
            try:
                if issubclass(type(self._strategy), QueueStrategy):
                    self._strategy._recover_atomic_pop(self.queue_name, data, priority)
                else:
                    self._strategy.push(self.queue_name, data, priority=priority)
                return first_error if not isinstance(first_error, Exception) else None
            except BaseException as exc:
                if first_error is None or (
                    isinstance(first_error, Exception)
                    and not isinstance(exc, Exception)
                ):
                    first_error = exc
        return first_error

    def _finish_pop_result(
        self,
        result: Request | None,
        processing_failure: BaseException | None,
        *,
        raw_payload: bytes | None = None,
        ack_token: Any | None = None,
    ) -> Request | None:
        """Preserve data-plane failures and account for confirmed pops."""
        if processing_failure is None and result is not None:
            cached_depth = self._cached_depth
            if cached_depth is not None and cached_depth > 0:
                self._cached_depth = cached_depth - 1

        monitor_failure: BaseException | None = None
        if (
            processing_failure is not None
            and isinstance(processing_failure, Exception)
            and not isinstance(processing_failure, SerializationError)
        ):
            try:
                self._monitor.on_error("pop", processing_failure)
            except BaseException as exc:
                monitor_failure = exc
        try:
            self._emit_pop_monitor()
        except BaseException as exc:
            if monitor_failure is None:
                monitor_failure = exc
        if processing_failure is not None:
            raise processing_failure
        if monitor_failure is not None:
            if result is not None and raw_payload is not None and ack_token is None:
                try:
                    priority = float(result.priority)
                except (AttributeError, TypeError, ValueError, OverflowError):
                    priority = 0.0
                repush_error = self._repush_after_failed_pop(raw_payload, priority)
                if repush_error is not None:
                    try:
                        logger.error(
                            "Failed to return popped request after monitor interruption"
                        )
                    except BaseException:
                        pass
            raise monitor_failure
        return result

    def _process_pop(self, data: bytes | None, ack_token: Any | None) -> Request | None:
        """Process a bounded payload or empty poll/delivery from ``_read_pop``."""
        if data is None:
            if ack_token is not None:
                try:
                    # Kafka tombstones (and equivalent broker-side empty deliveries) are
                    # real records with offsets/tokens. Treating them as an empty poll
                    # without a terminal transition pins the partition watermark forever.
                    self._ack(token=ack_token)
                except Exception:
                    try:
                        # Preserve redelivery when the terminal commit itself failed.
                        self._nack(token=ack_token)
                    except Exception:  # noqa: BLE001 - preserve the ack failure
                        try:
                            logger.error(
                                "Failed to nack empty payload after ack failure"
                            )
                        except BaseException:
                            pass
                    raise
                self._inc_stat("scheduler/queue/empty_payload_dropped")
            return None

        deserialization_failed = False
        try:
            decoded = self._serializer.deserialize(data)
            if not isinstance(decoded, dict):
                raise TypeError(
                    "queued request must be a JSON object, "
                    f"got {_safe_type_name(decoded)}"
                )
            request_dict = cast("dict[str, Any]", decoded)
            # Validate this field before identity routing. A foreign envelope with
            # malformed priority is poison, not a delivery that may be republished.
            self._validate_serialized_priority(request_dict)
            self._validate_envelope_identity(request_dict)
            self._decode_body(request_dict, legacy_format=self._legacy_body_format)
            self._validate_request_dict(request_dict)
            request = self._request_from_dict(request_dict)
        except _EnvelopeIdentityUnavailable:
            # An unavailable local identity is not malformed broker data: keep the
            # delivery unacknowledged so it can be redelivered once identity is
            # readable instead of poison-dropping valid work. Atomic backends have
            # already removed the payload, so return it to the queue first.
            if ack_token is None:
                repush_error = self._repush_after_failed_pop(
                    data, request_dict.get("priority", 0.0)
                )
                if repush_error is not None:
                    if isinstance(repush_error, Exception):
                        raise QueueError(
                            "Unable to return request envelope after identity "
                            "lookup failed.",
                            queue_name=self.queue_name,
                            operation="push",
                        ) from None
                    raise repush_error
            raise
        except _EnvelopeIdentityMismatch:
            # The queue is deliberately shared, but this delivery belongs to a
            # different spider. Leave it available for the owning consumer rather
            # than acknowledging it as poison data. Ack-capable brokers use nack;
            # atomic pop backends have no nack, so re-publish the untouched bytes.
            if ack_token is not None:
                try:
                    self._nack(token=ack_token)
                except Exception:
                    raise QueueError(
                        "Unable to return a foreign request envelope to the queue.",
                        queue_name=self.queue_name,
                        operation="push",
                    ) from None
            else:
                repush_error = self._repush_after_failed_pop(
                    data, request_dict.get("priority", 0.0)
                )
                if repush_error is not None:
                    if isinstance(repush_error, Exception):
                        raise QueueError(
                            "Unable to return a foreign request envelope to the queue.",
                            queue_name=self.queue_name,
                            operation="push",
                        ) from None
                    raise repush_error
            self._inc_stat("scheduler/queue/foreign_envelope")
            return None
        except Exception:
            # The fixed error/poison handling below deliberately runs after this
            # suite. Custom stats and logging hooks must not recover a malformed
            # broker payload from the caught parser error.
            deserialization_failed = True
        if deserialization_failed:
            self._reject_malformed_delivery(ack_token)
        # Carry the backend ack token through the request so the scheduler can
        # correlate ack/nack back to the specific message that was popped.
        # Wire payloads (including legacy items written before routing controls
        # were stripped at push) must never smuggle transient scheduler controls
        # back into the live request where a retry re-push would re-apply delay
        # or pin the source tag, and a wire payload must never smuggle an
        # internal ack token. Drop every persisted transient key before
        # installing the authoritative token.
        for transient_key in _TRANSIENT_META_KEYS:
            request.meta.pop(transient_key, None)
        if ack_token is not None:
            request.meta[BACKEND_ACK_TOKEN_META_KEY] = ack_token
        return request

    def _pop_with_ack(self, timeout: float) -> tuple[bytes | None, Any | None]:
        """Pop bytes + ack token, delegating to the strategy's ``pop_with_ack``.

        Each strategy owns whether it can thread a backend per-message ack token
        (#28). Every backend-delegating strategy overrides ``pop_with_ack`` and
        carries the token (correct under ``CONCURRENT_REQUESTS > 1``). The fully
        in-process round-robin and ring-buffer strategies inherit the ABC default
        ``(pop(), None)`` because they never pop a broker message.
        """
        return self._strategy.pop_with_ack(self.queue_name, timeout)

    @staticmethod
    def _decode_body(
        request_dict: dict[str, Any], *, legacy_format: str = "auto"
    ) -> None:
        """Decode base64 body back to bytes in-place.

        Reverses ``_request_to_dict``'s base64 encoding so Scrapy's
        ``request_from_dict`` receives raw bytes.

        Legacy migration (D1): pre-base64 package versions wrote raw UTF-8/latin-1
        bodies to the queue. On rolling upgrade those items would hit
        ``b64decode(validate=True)`` and raise, causing the scheduler to silently
        drop them. To preserve those items, a body that fails base64 validation
        but is valid UTF-8 is migrated to its UTF-8 bytes with a one-time
        ``DeprecationWarning``. Structural corruption (an unsupported wire
        type, or a value that is neither valid base64 nor valid UTF-8) still
        raises ``SerializationError``.

        Args:
            request_dict: The deserialized request dict to mutate.
        """
        codec = request_dict.pop(_BODY_CODEC_FIELD, None)
        if codec is not None and codec != _BODY_CODEC_BASE64_V1:
            raise SerializationError(
                f"Unsupported queued request body codec: {codec!r}",
                data=codec,
                serializer="json",
            )
        body = request_dict.get("body")
        if body is None:
            return
        if codec is None and legacy_format == "utf8" and isinstance(body, str):
            request_dict["body"] = body.encode("utf-8")
            return
        legacy_bytes: bytes | None = None
        try:
            request_dict["body"] = base64.b64decode(body, validate=True)
        except (binascii.Error, TypeError, ValueError):
            if codec == _BODY_CODEC_BASE64_V1 or legacy_format == "base64":
                msg = "Invalid base64 body in queued request: body is not valid base64"
                raise SerializationError(msg, data=body, serializer="json") from None
            # D1: attempt legacy migration — pre-base64 bodies were raw UTF-8.
            if isinstance(body, str):
                try:
                    legacy_bytes = body.encode("utf-8")
                except UnicodeEncodeError:
                    pass
            if legacy_bytes is not None:
                pass
            else:
                msg = "Invalid base64 body in queued request: body is not valid base64"
                raise SerializationError(msg, data=body, serializer="json")
        if legacy_bytes is not None:
            try:
                warnings.warn(
                    "legacy non-base64 queue body; will be unsupported after the "
                    "next major. Re-queue the request with a current package version "
                    "to migrate it.",
                    DeprecationWarning,
                    stacklevel=2,
                )
            except Exception:  # nosec B110
                # A warnings-as-errors policy must not reject a valid legacy body
                # and feed it into the poison-drop path; migration proceeds even
                # if diagnostic emission raises.
                pass
            request_dict["body"] = legacy_bytes

    def _validate_envelope_identity(self, request_dict: dict[str, Any]) -> None:
        """Fence current envelopes to this queue's project and spider.

        Envelopes written before identity stamping remain readable for rolling
        upgrades. A stamped mismatch is a routing error, not poison data, so the
        caller nacks it and lets the correct consumer retry it. A malformed
        stamp cannot be routed to any owner, so it raises a plain failure for
        the caller's poison path.
        """
        if self._allow_cross_spider:
            return
        expected_spider: object = None
        identity_failed = False
        try:
            expected_spider = getattr(self._spider, "name", None)
        except Exception:
            identity_failed = True
        if identity_failed:
            raise _EnvelopeIdentityUnavailable(
                "queued request envelope identity is unavailable.",
                queue_name=self.queue_name,
                operation="pop",
            )
        if type(expected_spider) is not str:
            return
        # Legacy writers omitted both fields. An explicit null is a broken
        # stamp, not permission to consume the request as legacy data.
        if (
            _ENVELOPE_SPIDER_FIELD not in request_dict
            and _ENVELOPE_PROJECT_FIELD not in request_dict
        ):
            return
        envelope_spider = request_dict.get(_ENVELOPE_SPIDER_FIELD)
        envelope_project = request_dict.get(_ENVELOPE_PROJECT_FIELD)
        if (
            type(envelope_spider) is not str
            or type(envelope_project) is not str
            or not envelope_spider
            or not envelope_project
        ):
            # A malformed stamp is deterministic and cannot belong to any owner;
            # treat it as poison instead of looping through nack/republish.
            raise QueueError(
                "queued request envelope identity is malformed",
                queue_name=self.queue_name,
                operation="pop",
            )
        if envelope_spider != expected_spider or envelope_project != self._project_name:
            raise _EnvelopeIdentityMismatch(
                "queued request envelope belongs to another spider/project"
            )

    @staticmethod
    def _validate_serialized_priority(request_dict: dict[str, Any]) -> None:
        """Validate and normalize the wire priority before routing decisions."""
        if "priority" not in request_dict:
            return
        priority = request_dict["priority"]
        normalized_priority: int | None = None
        try:
            if not isinstance(priority, bool) and isinstance(priority, (int, float)):
                numeric = float(priority)
                if math.isfinite(numeric) and numeric.is_integer():
                    # A numeric subclass can expose a valid float conversion
                    # while its ``__int__`` hook raises. Normalize inside the
                    # classification suite so the malformed field keeps its
                    # static TypeError contract instead of leaking the hook.
                    converted = int(priority)
                    if type(converted) is int:
                        normalized_priority = converted
        except Exception:
            normalized_priority = None
        if normalized_priority is None:
            raise TypeError("queued request field 'priority' must be a finite integer")
        request_dict["priority"] = normalized_priority

    @staticmethod
    def _validate_request_dict(request_dict: dict[str, Any]) -> None:
        """Reject wire-type drift before Scrapy silently coerces request fields."""

        def require_type(field: str, expected: type | tuple[type, ...]) -> None:
            if field in request_dict and not isinstance(request_dict[field], expected):
                expected_names = (
                    _safe_class_name(expected)
                    if isinstance(expected, type)
                    else " or ".join(_safe_class_name(kind) for kind in expected)
                )
                raise TypeError(
                    f"queued request field {field!r} must be {expected_names}, "
                    f"got {_safe_type_name(request_dict[field])}"
                )

        require_type("url", str)
        require_type("method", str)
        require_type("encoding", str)
        require_type("headers", dict)
        require_type("meta", dict)
        require_type("cb_kwargs", dict)
        require_type("cookies", (dict, list))
        require_type("body", (bytes, type(None)))
        require_type("callback", (str, type(None)))
        require_type("errback", (str, type(None)))
        require_type("dont_filter", bool)
        require_type("flags", list)
        require_type("_class", str)
        # R26-D: dumps_kwargs is the lone JsonRequest-specific attribute Scrapy
        # round-trips through request_from_dict (.get(..., {}) then iterates it).
        # A crafted non-dict value passes the other checks and would surface as an
        # opaque AttributeError deep in deserialization; validate it here for a
        # clean TypeError naming the field. Gated on field presence, so ordinary
        # (non-JsonRequest) payloads are unaffected.
        require_type("dumps_kwargs", dict)

        flags = request_dict.get("flags")
        if isinstance(flags, list) and not all(isinstance(flag, str) for flag in flags):
            raise TypeError("queued request field 'flags' must contain only strings")

        headers = request_dict.get("headers")
        if isinstance(headers, dict):
            for name, values in headers.items():
                if not isinstance(name, str):
                    raise TypeError("queued request header names must be strings")
                if isinstance(values, (str, bytes)):
                    continue
                if not isinstance(values, list) or not all(
                    isinstance(value, (str, bytes)) for value in values
                ):
                    raise TypeError(
                        f"queued request header {name!r} must be text/bytes or a list of them"
                    )

        # Legacy payloads may contain 0.0; normalize only after strict numeric
        # validation so strings and fractional values cannot change semantics.
        BackendQueue._validate_serialized_priority(request_dict)

    def _request_from_dict(self, request_dict: dict[str, Any]) -> Request:
        """Rebuild an allowlisted Request class without queue-controlled imports."""
        class_path = request_dict.get("_class")
        if class_path is None:
            request_cls: type[Request] = Request
        else:
            resolved_class = _REQUEST_CLASSES.get(class_path)
            if resolved_class is None:
                raise ValueError(f"Unsupported queued request class: {class_path!r}")
            request_cls = resolved_class

        kwargs = {
            key: value
            for key, value in request_dict.items()
            if key in request_cls.attributes
        }
        for field in ("callback", "errback"):
            method_name = request_dict.get(field)
            if method_name and self._spider is not None:
                # R25-A: reject dunder names (__init__, __reduce__, __setstate__, ...)
                # before getattr. A crafted/migrated payload carrying callback='__init__'
                # would otherwise pass the __self__-is-spider guard — getattr(spider,
                # '__init__') is a bound method whose __self__ is the spider — and let
                # Scrapy dispatch spider.__init__(response), re-initializing the spider
                # and corrupting crawler state. Single-underscore private callbacks
                # (_cb) remain allowed. Defense-in-depth (requires queue write access).
                if isinstance(method_name, str) and method_name.startswith("__"):
                    raise ValueError(
                        f"Request {field} {method_name!r} must not be a dunder method "
                        f"of: {self._spider}"
                    )
                try:
                    method = getattr(self._spider, method_name)
                except AttributeError:
                    raise ValueError(
                        f"Method {method_name!r} not found in: {self._spider}"
                    ) from None
                if (
                    not callable(method)
                    or not inspect.ismethod(method)
                    or getattr(method, "__self__", None) is not self._spider
                ):
                    raise ValueError(
                        f"Request {field} {method_name!r} is not an instance method "
                        f"of: {self._spider}"
                    )
                kwargs[field] = method
        return request_cls(**kwargs)

    def _probe_depth(self) -> int:
        """U4 — sample backend depth at most once per ``depth_sample_every`` calls.

        Cuts ~25% off pop-path RTT by skipping the ``queue_len`` RPC (e.g. ZCARD)
        on the gaps between samples; the cached non-zero depth fills them. Depth
        changes slowly relative to pop rate, so 1/100 sampling keeps variance ~1%.

        Emptiness-correctness invariant (MUST preserve): sampling only applies to
        the *non-zero* depth probe. When the cached value is ``0`` (or unknown),
        every call probes the backend for real so the drain is detected the moment
        it happens — Scrapy idle detection depends on depth reporting ``0`` the
        instant a queue empties. Concretely: the moment the real RPC returns ``0``
        it is cached, and the very next call re-probes (no stale masking) while
        subsequent in-window ``len()``/pop calls also re-probe until depth goes
        non-zero again. The perf win therefore rides the active-crawl steady state
        (non-zero depth, the common case); idle/empty queues pay the RPC each call
        — which is exactly when idle detection needs freshness most.

        Returns:
            The sampled queue depth (cached between probes only while non-zero).
        """
        # Spec rule of thumb: "sampling only applies to the non-zero depth probe".
        # While the cache holds 0 (or is uninitialized) we MUST probe every call —
        # that is what makes emptiness detection immediate. Only a non-zero cached
        # value is eligible for the windowed skip.
        cached = self._cached_depth
        window_open = cached is not None and cached != 0
        self._depth_probe_counter += 1
        must_probe = (
            not window_open or self._depth_probe_counter >= self.depth_sample_every
        )
        if not must_probe:
            # Cached non-zero depth still inside the window — return it as-is.
            return cached

        # Window elapsed (or empty/uninitialized) — hit the backend once, reset
        # the counter, cache result.
        self._depth_probe_counter = 0
        # Risk 1: let depth-query errors propagate. The pop-path monitor call to
        # ``_probe_depth`` (the ``on_queue_depth`` emit) is already BLE001-guarded
        # so a raising ``queue_len`` cannot crash the pop loop; and the scheduler's
        # ``has_pending_requests`` catches a raising ``__len__`` and returns True
        # (conservative — a depth-query error must NOT make the scheduler idle /
        # shut down prematurely). Swallowing here would break that conservative
        # contract. Backends that cannot query broker depth (currently Pulsar and
        # RocketMQ) deliberately raise ``NotImplementedError`` here; the scheduler
        # interprets that signal conservatively as pending work and still polls.
        real_depth = self._strategy.queue_len(self.queue_name)
        self._cached_depth = real_depth
        return real_depth

    def _record_pop_timestamp(self) -> None:
        """U2 — append a monotonic timestamp for this pop to the rolling window.

        Evicts entries older than :attr:`_pop_rate_window_s` from the left so the
        deque holds only timestamps inside the trailing window. Older entries
        batch-evict only when the window has actually advanced (a tight inner
        loop in the same second hits zero poplefts), keeping the amortized cost
        O(1) per pop. Called on every pop; the rate is derived on the sampling
        cadence in :meth:`_emit_pop_rate`.
        """
        with self._pop_rate_lock:
            self._record_pop_timestamp_locked()

    def _record_pop_timestamp_locked(self) -> None:
        """Record one timestamp while the caller holds ``_pop_rate_lock``."""
        now = time.monotonic()
        cutoff = now - self._pop_rate_window_s
        ts = self._pop_timestamps
        ts.append(now)
        # Evict everything strictly older than the cutoff. ``while`` (not ``if``)
        # because the window can advance by more than one entry between pops when
        # the consumer pauses; popleft is O(1). Holding ``_pop_rate_lock`` keeps
        # the check-then-popleft sequence atomic for concurrent pop monitors.
        while ts and ts[0] < cutoff:
            ts.popleft()

    def _emit_pop_rate(self) -> None:
        """U2 — compute + emit the rolling pop rate (pops/sec over the window).

        Rate = (timestamps in the trailing window) / window_s. On a fresh window
        (no timestamps yet — e.g. the very first pop, or the consumer stalled so
        long the deque emptied between samples) the rate is ``0.0`` so a stalled
        consumer surfaces as a clean falling-edge rather than a stale nonzero
        reading. The window length itself is the divisor: a half-aged window is
        not the denominator (the operator's contract is "rate over 60s", not
        "rate since the last pop").
        """
        with self._pop_rate_lock:
            count = len(self._pop_timestamps)
            window_s = self._pop_rate_window_s
        rate = count / window_s if count else 0.0
        self._monitor.on_pop_rate(window_s, rate)

    def __len__(self) -> int:
        """Get the number of requests in the queue.

        U4: routed through ``_probe_depth`` so repeated ``len()`` probes amortize
        the backend RPC (shared counter with the pop-path depth emit). The depth
        is always fresh when empty — see ``_probe_depth``'s emptiness invariant.

        Returns:
            Number of requests.
        """
        self._begin_operation("len")
        try:
            return self._probe_depth()
        finally:
            self._end_operation()

    def clear(self) -> None:
        """Clear all requests from the queue."""
        self._begin_operation("clear")
        try:
            self._strategy.clear(self.queue_name)
            self._cached_depth = None
            self._depth_probe_counter = 0
        finally:
            self._end_operation()

    def _begin_operation(self, operation: str) -> None:
        """Admit one lifecycle-bound mutating operation."""
        thread_id = threading.get_ident()
        with self._operation_gate:
            if not self._accepting_operations:
                raise QueueError(
                    "backend queue is closing or closed; operation rejected",
                    queue_name=self.queue_name,
                    operation=operation,
                )
            # Capture both prior counts before publication so an interrupted
            # transition can roll back to the exact pre-admission state while the
            # gate is still held.
            previous_active = self._active_operations
            previous_count = self._active_operation_threads.get(thread_id, 0)
            try:
                self._active_operations = previous_active + 1
                self._active_operation_threads[thread_id] = previous_count + 1
            except BaseException:
                # Reconciling inside the gate prevents another thread from
                # observing or mutating the half-published lease counters. A
                # nested control-flow signal can interrupt the rollback itself,
                # so restore with one bounded in-lock retry and keep the shared
                # counter consistent even if the thread map cannot be read.
                rollback_failure: BaseException | None = None
                for _attempt in range(2):
                    try:
                        self._active_operations = previous_active
                        if previous_count:
                            self._active_operation_threads[thread_id] = previous_count
                        else:
                            self._active_operation_threads.pop(thread_id, None)
                    except BaseException as exc:
                        if rollback_failure is None:
                            rollback_failure = exc
                    else:
                        break
                else:
                    try:
                        self._active_operations = previous_active
                    except BaseException as exc:
                        if rollback_failure is None:
                            rollback_failure = exc
                    if rollback_failure is not None:
                        raise rollback_failure
                raise

    def _end_operation(self) -> None:
        """Release one operation lease and wake a waiting close.

        P2-3: the thread's lease and the shared counter are reconciled in ONE
        gate section (the generation-gate pattern). Baseline capture and
        publication each get one bounded in-lock repair pass so an asynchronous
        interruption between statements cannot leak either counter or strand a
        draining close.
        """
        thread_id = threading.get_ident()
        failure: BaseException | None = None
        with self._operation_gate:
            previous_active = 0
            previous_count = 0
            for _attempt in range(2):
                try:
                    previous_active = self._active_operations
                    previous_count = self._active_operation_threads.get(thread_id, 0)
                    break
                except BaseException as exc:
                    if failure is None:
                        failure = exc
            else:
                assert failure is not None
                raise failure
            target_active = max(0, previous_active - 1)
            target_count = max(0, previous_count - 1)
            for _attempt in range(2):
                try:
                    self._active_operations = target_active
                    if target_count:
                        self._active_operation_threads[thread_id] = target_count
                    else:
                        self._active_operation_threads.pop(thread_id, None)
                    if target_active == 0:
                        self._operation_gate.notify_all()
                    break
                except BaseException as exc:
                    if failure is None:
                        failure = exc
            if failure is not None:
                raise failure

    def _close_called_from_active_operation(self) -> bool:
        """Return whether this thread currently owns an operation lease.

        ``close()`` cannot wait for an operation that is executing on this same
        thread: callbacks invoked by a backend or strategy would otherwise wait
        forever for their own stack frame to return.  The check reads the
        gate-held per-thread lease table and deliberately happens before close
        publishes its lifecycle fence, so rejecting this re-entry leaves both
        managers and close ownership intact.
        """
        with self._operation_gate:
            return self._active_operation_threads.get(threading.get_ident(), 0) > 0

    def _consume_post_commit_push(self) -> bool:
        """Consume the current thread's interrupted push commit marker."""
        committed = bool(getattr(self._operation_context, "post_commit_push", False))
        self._operation_context.post_commit_push = False
        return committed

    def _notify_operation_error(self, operation: str, error: BaseException) -> None:
        """Best-effort ``monitor.on_error`` that never masks the real failure.

        R144 P2-4: the ack/nack seams previously had no observability — an
        acknowledgement failure re-raised to the scheduler without ever
        reaching a stats collector.
        """
        try:
            self._monitor.on_error(operation, error)
        except BaseException:
            try:
                logger.debug("monitor.on_error raised; ignored")
            except BaseException:
                pass

    def ack(self, *, token: Any | None = None) -> None:
        """Acknowledge the popped request identified by ``token``.

        Atomic backends (Redis, MongoDB, ElasticSearch) implement this as a no-op.
        Deferred-ack backends (Kafka, RabbitMQ, RocketMQ, Pulsar, SQS) commit the
        offset or acknowledge the delivery so the message is not re-delivered.

        When ``token`` is provided (read from
        ``request.meta["_backend_ack_token"]`` by the scheduler), the backend
        acks the *specific* message — correct under
        ``CONCURRENT_REQUESTS > 1``. When ``None``, the backend acks its
        last-popped message (legacy single-slot path).

        Args:
            token: Opaque, issuer-bound ack token from ``BackendQueue.pop``'s meta
                injection, or ``None``.
        """
        self._begin_operation("ack")
        try:
            self._ack(token=token)
        except Exception as error:
            self._notify_operation_error("ack", error)
            raise
        finally:
            self._end_operation()

    def _ack(self, *, token: Any | None = None) -> None:
        """Execute an already-admitted acknowledgement."""
        if isinstance(token, _QueueAckToken):
            token.ack()
            return
        backend = self.connection_manager.get_queue_backend()
        if token is not None:
            backend.ack(self.queue_name, token=token)
        else:
            backend.ack(self.queue_name)

    def nack(self, *, token: Any | None = None) -> None:
        """Negatively acknowledge the popped request identified by ``token``.

        Atomic backends: no-op. Message-queue backends: requeue the message
        so another consumer (or this one, later) can retry.

        Args:
            token: Opaque ack token from ``BackendQueue.pop``'s meta injection,
                or ``None``.
        """
        self._begin_operation("nack")
        try:
            self._nack(token=token)
        except Exception as error:
            self._notify_operation_error("nack", error)
            raise
        finally:
            self._end_operation()

    def _nack(self, *, token: Any | None = None) -> None:
        """Execute an already-admitted negative acknowledgement."""
        if isinstance(token, _QueueAckToken):
            token.nack()
            return
        backend = self.connection_manager.get_queue_backend()
        if token is not None:
            backend.nack(self.queue_name, token=token)
        else:
            backend.nack(self.queue_name)

    def _terminate_invalid_replacement(
        self,
        request: Request,
        token: Any | None,
    ) -> None:
        """Drop a deterministic-invalid replacement's consumed broker delivery."""
        if token is None:
            return
        acknowledgement_failed = False
        try:
            self._ack(token=token)
        except Exception:  # noqa: BLE001 - preserve the local validation error
            # Keep the diagnostic outside this exception suite so a logging handler
            # cannot inspect the acknowledgement failure through ``sys.exc_info()``.
            acknowledgement_failed = True
        if acknowledgement_failed:
            try:
                logger.error("Failed to acknowledge invalid replacement")
            except BaseException:
                pass
            return
        request.meta.pop(BACKEND_ACK_TOKEN_META_KEY, None)
        self._inc_stat("scheduler/queue/replacement_poison_dropped")

    def _record_replacement_ack_failure(self) -> None:
        """Report a post-commit source-ack failure without changing the result."""
        self._inc_stat("scheduler/ack_error")
        try:
            logger.error(
                "Failed to acknowledge source delivery after replacement committed"
            )
        except BaseException:
            pass

    def _finish_replacement_settlement(self, operation: Any) -> None:
        """Remove one pending settlement and wake close with bounded retries.

        ``Condition.notify_all`` and the discard can themselves be interrupted
        by a nested control-flow signal. Retrying keeps a completed settlement
        from leaving close asleep until its drain deadline.
        """
        failure: BaseException | None = None
        for _attempt in range(2):
            try:
                with self._operation_gate:
                    self._pending_replacement_settlements.discard(operation)
                    self._operation_gate.notify_all()
                break
            except BaseException as exc:
                if failure is None:
                    failure = exc
        else:
            try:
                with self._operation_gate:
                    self._pending_replacement_settlements.discard(operation)
            except BaseException as exc:
                if failure is None:
                    failure = exc
        if failure is not None:
            raise failure

    def _track_replacement_settlement(self, operation: Any) -> None:
        """Fence queue close until an authoritative replacement settlement ends."""

        def complete(result: Any) -> Any:
            self._finish_replacement_settlement(operation)
            return result

        attached = False
        try:
            with self._operation_gate:
                self._pending_replacement_settlements.add(operation)
            # The callback is attached after releasing the gate: a test adapter
            # may return an already-fired Deferred and invoke it synchronously.
            operation.addBoth(complete)
            attached = True
            operation.addErrback(lambda _failure: None)
        except BaseException:
            if not attached:
                # A tracking registration without an attached callback would
                # strand close permanently in its replacement-settlement drain.
                try:
                    self._finish_replacement_settlement(operation)
                except BaseException:
                    pass
            raise

    def _schedule_replacement_ack(self, request: Request, token: Any) -> None:
        """Acknowledge a committed replacement without blocking the reactor."""
        operation, bounded = defer_to_thread_ordered(
            self._ack,
            token=token,
            timeout=self._reactor_io_timeout,
            operation="queue replacement ack",
        )

        def authoritative_success(value: Any) -> Any:
            if request.meta.get(BACKEND_ACK_TOKEN_META_KEY) is token:
                request.meta.pop(BACKEND_ACK_TOKEN_META_KEY, None)
            return value

        # The bounded result may time out before the worker returns. Metadata is
        # finalized from the authoritative operation, not from that public view.
        operation.addCallback(authoritative_success)
        self._track_replacement_settlement(operation)

        def settled_success(_value: Any) -> bool:
            return True

        def settled_failure(_failure: Any) -> bool:
            self._record_replacement_ack_failure()
            return False

        bounded.addCallbacks(settled_success, settled_failure)

    def _inc_stat(self, stat_name: str) -> None:
        """Increment a Scrapy stat, tolerating missing spider/crawler/stats.

        Defensively reads ``self._spider.crawler.stats`` through
        ``crawler_late_attr`` because the queue may be constructed without a
        spider (e.g. in tests), legacy spiders may not expose ``crawler``, and
        Scrapy 2.18+ raises when the collector is not set yet. Silent skip when
        the chain is broken —
        the ``SerializationError`` already surfaced the condition; a missing
        counter is preferable to crashing the push path. Mirrors the pipeline's
        ``_inc_stat``.

        Args:
            stat_name: The Scrapy stats key to increment.
        """
        stats: Any | None = None
        stats_failed = False
        try:
            spider = self._spider
            crawler = getattr(spider, "crawler", None) if spider is not None else None
            stats = crawler_late_attr(crawler, "stats")
        except Exception:  # noqa: BLE001 - stats cannot mask the queue result
            stats_failed = True
        if stats is not None:
            try:
                stats.inc_value(stat_name)
            except Exception:  # noqa: BLE001 - stats cannot mask the queue result
                stats_failed = True
        if stats_failed:
            try:
                logger.debug("stats lookup or inc_value raised; ignored")
            except BaseException:
                pass

    @staticmethod
    def _resolve_monitor(spider: Spider | None) -> Monitor:
        """Default-on monitor resolution from a spider.

        When a spider is present and exposes ``crawler.stats``, wire a
        :class:`~scrapy_extension.monitor.ScrapyStatsMonitor` so observability is
        on without an explicit ``monitor=`` kwarg. Otherwise (no spider, no
        crawler, or no stats) return a :class:`~scrapy_extension.monitor.NullMonitor`
        — the no-op default that never crashes a hook call.

        The read mirrors :meth:`_inc_stat`: the queue is often built without a
        spider (unit tests, ad-hoc use), legacy spiders may not expose
        ``crawler``, and Scrapy 2.18+ raises while ``stats`` is still unset.
        Default-on where possible, safe everywhere else.

        Args:
            spider: Optional spider to resolve a stats collector from.

        Returns:
            A ``ScrapyStatsMonitor`` if ``spider.crawler.stats`` is reachable,
            else a ``NullMonitor``.
        """
        stats: Any | None = None
        resolution_failed = False
        try:
            crawler = getattr(spider, "crawler", None) if spider is not None else None
            stats = crawler_late_attr(crawler, "stats")
        except Exception:  # noqa: BLE001 - monitor resolution is best-effort
            resolution_failed = True
        if resolution_failed:
            try:
                logger.debug("monitor resolution raised; ignored")
            except BaseException:
                pass
        if stats is not None:
            return ScrapyStatsMonitor(stats)
        return NullMonitor()

    def _cleanup_close_waiter_locked(self, attempt: int, waiter_token: object) -> None:
        """Idempotently reclaim one waiter and its consumed outcome."""
        waiters = self._close_attempt_waiters.get(attempt)
        if waiters is not None:
            waiters.discard(waiter_token)
        if not waiters:
            self._close_attempt_waiters.pop(attempt, None)
            self._close_attempt_outcomes.pop(attempt, None)
            self._close_attempt_terminal.pop(attempt, None)

    def _wait_for_close_attempt_locked(self, attempt: int) -> None:
        """Register, await, and reclaim one close-attempt observation."""
        waiter_token = object()
        failure: BaseException | None = None
        observed_success = False
        observed_terminal = False
        try:
            self._close_attempt_waiters.setdefault(attempt, set()).add(waiter_token)
            while attempt not in self._close_attempt_outcomes:
                owner = self._close_owner_token
                if owner is None or not owner.active:
                    cleanup_state = self._strategy_cleanup_state
                    observed_terminal = cleanup_state != _STRATEGY_CLEANUP_NOT_STARTED
                    observed_success = cleanup_state == _STRATEGY_CLEANUP_SUCCEEDED
                    break
                # Periodically re-check liveness so an interrupted owner cannot
                # strand peers without a notification publication.
                self._operation_gate.wait(timeout=0.05)
            else:
                observed_success = self._close_attempt_outcomes[attempt]
                observed_terminal = self._close_attempt_terminal.get(attempt, False)
        except BaseException as exc:
            failure = exc
        finally:
            self._cleanup_close_waiter_locked(attempt, waiter_token)
        if failure is not None:
            raise failure
        if not observed_success:
            if observed_terminal:
                raise QueueError(
                    "Queue strategy cleanup failed or was interrupted; close is terminal."
                )
            raise QueueError("Queue close failed; checkpoint can be retried.")

    def _publish_strategy_cleanup_outcome(self, outcome: str) -> None:
        """Replace ``started`` with one terminal, idempotent outcome."""
        if self._strategy_cleanup_state == _STRATEGY_CLEANUP_STARTED:
            self._strategy_cleanup_state = outcome

    def _publish_close_attempt_locked(
        self,
        attempt: int,
        owner_token: _CloseOwnerToken | None,
        *,
        succeeded: bool,
    ) -> None:
        """Publish one close attempt outcome while holding the operation gate."""
        owns_attempt = self._close_owner_token is owner_token
        cleanup_state = self._strategy_cleanup_state
        if owns_attempt and cleanup_state == _STRATEGY_CLEANUP_STARTED:
            # Only the attempt owner may convert ``started`` to ``indeterminate``.
            # A reentrant close from inside a strategy hook owns nothing and must
            # not overwrite the outer owner's eventual success/failure outcome.
            self._publish_strategy_cleanup_outcome(_STRATEGY_CLEANUP_INDETERMINATE)
            cleanup_state = self._strategy_cleanup_state
        cleanup_started = cleanup_state != _STRATEGY_CLEANUP_NOT_STARTED
        # Once a clean cleanup outcome is published it is authoritative, even if
        # the owner was interrupted between that publication and its local
        # ``succeeded`` flag. Mirror the reclaim path's cleanup-state inference
        # so waiters observe success rather than a terminal failure.
        effective_success = succeeded or cleanup_state == _STRATEGY_CLEANUP_SUCCEEDED
        if owns_attempt and (effective_success or cleanup_started):
            self._close_complete = True
        waiters = self._close_attempt_waiters.get(attempt)
        if waiters:
            self._close_attempt_outcomes[attempt] = effective_success
            self._close_attempt_terminal[attempt] = cleanup_started
        else:
            self._close_attempt_waiters.pop(attempt, None)
            self._close_attempt_outcomes.pop(attempt, None)
            self._close_attempt_terminal.pop(attempt, None)
        self._operation_gate.notify_all()
        if owns_attempt:
            self._close_in_progress = False
            self._close_owner_token = None

    def _publish_close_attempt(
        self,
        attempt: int,
        owner_token: _CloseOwnerToken,
        *,
        succeeded: bool,
    ) -> None:
        """Publish one idempotent terminal attempt outcome in a bounded pass."""
        with self._operation_gate:
            self._publish_close_attempt_locked(
                attempt, owner_token, succeeded=succeeded
            )

    def _repair_close_finalization(
        self,
        attempt: int,
        owner_token: _CloseOwnerToken,
        *,
        succeeded: bool,
    ) -> None:
        """Make one bounded idempotent finalization pass.

        An interruption may leave package state retryable. A later close reclaims
        inactive ownership and never replays destructive strategy cleanup.
        """
        if self._close_owner_token is owner_token:
            self._publish_close_attempt(attempt, owner_token, succeeded=succeeded)

    def reset_snapshot(self) -> None:
        """Explicitly authorize replacing an unreadable snapshot checkpoint.

        Startup keeps a current-format checkpoint authoritative when its storage
        cannot be resolved or its manifest or chunks cannot be read. Call this
        operator-controlled recovery method
        only after deciding that the in-memory strategy state is the intended
        replacement; the next ordinary ``close`` may then publish it. The method
        does not delete the old manifest before replacement, so a failed commit
        still leaves the prior checkpoint available.
        """
        with self._operation_gate:
            if self._close_complete:
                raise QueueError(
                    "Cannot reset snapshot persistence after the queue is closed.",
                    operation="snapshot-reset",
                )
            if self._close_in_progress:
                raise QueueError(
                    "Cannot reset snapshot persistence while queue close is in progress.",
                    operation="snapshot-reset",
                )
            self._snapshot_persistence_fenced = False

    def close(self, *, lossy: bool = False) -> None:
        """Transactionally checkpoint and close the strategy.

        A checkpoint failure leaves strategy state and both managers usable for a
        later close retry. Callers waiting on the same attempt observe a fresh,
        redacted failure rather than a false success. If startup could not resolve
        snapshot storage or read a current-format checkpoint, normal close is
        fenced until
        :meth:`reset_snapshot` explicitly authorizes replacement. ``lossy=True``
        remains the explicit abort path for discarding nonempty state while
        retaining the last authoritative checkpoint.
        """
        if self._close_called_from_active_operation():
            raise QueueError(
                "Queue close cannot be called from an active queue operation.",
                queue_name=self.queue_name,
                operation="close",
            )
        owner_token = _CloseOwnerToken()
        attempt = 0
        failure: BaseException | None = None
        cleanup_publication_failure: BaseException | None = None
        finalization_interruption: BaseException | None = None
        succeeded = False
        try:
            try:
                with self._operation_gate:
                    if self._close_complete:
                        return
                    if self._close_in_progress:
                        current_owner = self._close_owner_token
                        if current_owner is not None and current_owner.active:
                            if current_owner.thread_id == owner_token.thread_id:
                                raise QueueError("Queue close is already in progress.")
                            self._wait_for_close_attempt_locked(self._close_attempt)
                            return
                        # The prior frame unwound before publication. Reclaim only
                        # package ownership; opaque cleanup is never replayed.
                        cleanup_state = self._strategy_cleanup_state
                        if cleanup_state != _STRATEGY_CLEANUP_NOT_STARTED:
                            self._publish_close_attempt_locked(
                                self._close_attempt,
                                current_owner,
                                succeeded=cleanup_state == _STRATEGY_CLEANUP_SUCCEEDED,
                            )
                            if cleanup_state == _STRATEGY_CLEANUP_SUCCEEDED:
                                return
                            raise QueueError(
                                "Queue strategy cleanup failed or was interrupted; "
                                "close is terminal."
                            )
                        # The abandoned attempt failed before destructive cleanup.
                        # Publish its retryable outcome so its waiters are released
                        # instead of blocking through or misreading this retry.
                        self._publish_close_attempt_locked(
                            self._close_attempt,
                            current_owner,
                            succeeded=False,
                        )
                    self._close_attempt += 1
                    attempt = self._close_attempt
                    self._close_owner_token = owner_token
                    self._close_in_progress = True
                    self._accepting_operations = False

                if not self._begin_close_complete:
                    self._strategy.begin_close()
                    self._begin_close_complete = True
                with self._operation_gate:
                    # P2-3: drain in-flight operations and replacement
                    # settlements under an explicit deadline — a hung backend
                    # call escalates to BackendOperationTimeout instead of
                    # wedging close forever. (Subsumes the former separate
                    # unbounded operations-only wait that ran directly above.)
                    bounded_drain_wait(
                        self._operation_gate,
                        lambda: (
                            self._active_operations > 0
                            or bool(self._pending_replacement_settlements)
                        ),
                        timeout_s=self._reactor_io_timeout,
                        operation="backend-queue-close-drain",
                    )
                if not self._checkpoint_complete:
                    if not lossy:
                        self._persist_snapshot()
                    self._checkpoint_complete = True

                # Mark destructive cleanup before invocation. After this write no
                # close or lossy retry may call strategy.close() again: it may have
                # raised after mutation, or process control may have landed after
                # the call returned but before Python could observe that success.
                self._strategy_cleanup_state = _STRATEGY_CLEANUP_STARTED
                cleanup_outcome = _STRATEGY_CLEANUP_INDETERMINATE
                cleanup_failure: BaseException | None = None
                try:
                    self._strategy.close()
                except Exception as exc:
                    cleanup_failure = exc
                    cleanup_outcome = _STRATEGY_CLEANUP_FAILED
                except BaseException as exc:
                    cleanup_failure = exc
                else:
                    cleanup_outcome = _STRATEGY_CLEANUP_SUCCEEDED
                finally:
                    try:
                        self._publish_strategy_cleanup_outcome(cleanup_outcome)
                    except BaseException as exc:
                        cleanup_publication_failure = exc
                if cleanup_failure is not None:
                    raise cleanup_failure
                if cleanup_publication_failure is not None:
                    raise cleanup_publication_failure
                succeeded = True
            except BaseException as exc:
                failure = exc
        finally:
            # One bounded package-state pass. If it is interrupted, the invocation
            # token becomes inactive on unwind and a later close can reclaim it.
            try:
                self._repair_close_finalization(
                    attempt, owner_token, succeeded=succeeded
                )
            except BaseException as exc:
                finalization_interruption = exc

        # Preserve the originating control-flow exception ahead of errors raised
        # while repairing it.  Otherwise a control-flow interruption encountered by
        # finalization is selected ahead of ordinary operation/publication failures.
        if failure is not None and not isinstance(failure, Exception):
            raise failure
        if finalization_interruption is not None and not isinstance(
            finalization_interruption, Exception
        ):
            raise finalization_interruption
        if cleanup_publication_failure is not None:
            raise cleanup_publication_failure
        if finalization_interruption is not None:
            raise finalization_interruption
        if failure is not None:
            raise failure

    #: Storage-key prefix for strategy snapshots (initiative #3). The default
    #: v3 identity length-prefixes both spider and queue components so valid
    #: colon-bearing names cannot collide. A configured stable snapshot owner
    #: keeps its existing v2 identity for compatibility. Legacy fallback is only
    #: safe for unscoped names without ``:``; a named old key can also name an
    #: unscoped queue. No TTL: the snapshot is cheap to overwrite and represents
    #: last-shutdown state.
    _SNAPSHOT_KEY_PREFIX = "queue:snapshot:"
    _SNAPSHOT_TOMBSTONE_KEY_PREFIX = "queue:snapshot-tombstone:"

    def _snapshot_spider_name(self) -> object:
        """Read the spider name for snapshot identity without leaking failures."""
        name: object = None
        failed = False
        try:
            name = getattr(self._spider, "name", None)
        except Exception:
            failed = True
        if failed:
            raise QueueError("Strategy snapshot identity is unavailable.") from None
        return name

    def _snapshot_key(self) -> str:
        """Build the storage key for this queue's strategy snapshot.

        Named projects use v4 length-framed project, owner, spider and queue.
        The default namespace retains the historical v2/v3 worker keys.
        """
        snapshot_key = ""
        spider_component = ""
        owner = ""
        spider_name: object = None
        try:
            spider_name = self._snapshot_spider_name()
            identity_failed = False
            try:
                spider_component = str(spider_name) if spider_name else ""
            except Exception:
                identity_failed = True
            if identity_failed:
                raise QueueError("Strategy snapshot identity is unavailable.") from None
            if self._project_name != DEFAULT_PROJECT_NAME:
                project = self._project_name
                owner = self._snapshot_owner or ""
                return (
                    f"{self._SNAPSHOT_KEY_PREFIX}v4:{len(project)}:{project}:"
                    f"{len(owner)}:{owner}:{len(spider_component)}:{spider_component}:"
                    f"{len(self.queue_name)}:{self.queue_name}"
                )
            if self._snapshot_owner is not None:
                owner = self._snapshot_owner
                snapshot_key = (
                    f"{self._SNAPSHOT_KEY_PREFIX}v2:{len(owner)}:{owner}:"
                    f"{len(spider_component)}:{spider_component}:{self.queue_name}"
                )
                return snapshot_key
            snapshot_key = (
                f"{self._SNAPSHOT_KEY_PREFIX}v3:{len(spider_component)}:"
                f"{spider_component}:{len(self.queue_name)}:{self.queue_name}"
            )
            return snapshot_key
        finally:
            snapshot_key = ""
            spider_component = ""
            owner = ""
            spider_name = None

    def _legacy_snapshot_key(self) -> str | None:
        """Return the only safely attributable pre-v3 key for compatibility.

        A named legacy identity ``<spider>:<queue>`` can also be the unscoped
        queue name ``<spider>:<queue>``. The old blob contains no owner metadata,
        so no named identity can prove that it owns the key. An unscoped name is
        unique only when it contains no ``:``. Leave all other legacy values
        untouched rather than loading or deleting another queue's checkpoint.
        """
        legacy_key = ""
        spider_name: object = None
        try:
            if (
                self._snapshot_owner is not None
                or self._project_name != DEFAULT_PROJECT_NAME
            ):
                return None
            spider_name = self._snapshot_spider_name()
            presence_failed = False
            try:
                has_spider_name = bool(spider_name)
            except Exception:
                has_spider_name = False
                presence_failed = True
            if presence_failed:
                raise QueueError("Strategy snapshot identity is unavailable.") from None
            if has_spider_name or ":" in self.queue_name:
                return None
            legacy_key = f"{self._SNAPSHOT_KEY_PREFIX}{self.queue_name}"
            return legacy_key
        finally:
            legacy_key = ""
            spider_name = None

    def _empty_snapshot_tombstone_key(self) -> str:
        """Build the private marker key for an empty legacy-migration transition."""
        snapshot_key = ""
        snapshot_identity = ""
        tombstone_key = ""
        try:
            snapshot_key = self._snapshot_key()
            snapshot_identity = snapshot_key.removeprefix(self._SNAPSHOT_KEY_PREFIX)
            snapshot_key = ""
            tombstone_key = f"{self._SNAPSHOT_TOMBSTONE_KEY_PREFIX}{snapshot_identity}"
            return tombstone_key
        finally:
            snapshot_key = ""
            snapshot_identity = ""
            tombstone_key = ""

    def _snapshot_storage(self) -> Any | None:
        """Resolve snapshot storage, surfacing retryable resolution failures.

        ``None`` means snapshot storage is unavailable by design (no storage
        API or a storage-incapable backend) and snapshot I/O is a harmless
        no-op. Any other resolution failure raises a redacted :class:`QueueError`:
        the authoritative checkpoint may merely be unreachable, so callers
        must not treat that outcome like an incapable backend.
        """
        manager = (
            self._snapshot_connection_manager
            if self._snapshot_connection_manager is not None
            else self.connection_manager
        )
        get_storage = None
        resolution_failed = False
        try:
            get_storage = getattr(manager, "get_storage_backend", None)
        except Exception:
            # Hostile or broken manager metadata must be treated like any other
            # transient resolution failure, never escaping raw.
            resolution_failed = True
        unsupported = False
        if not resolution_failed and get_storage is None:
            return None
        storage = None
        if not resolution_failed:
            assert get_storage is not None
            try:
                storage = get_storage()
            except NotImplementedError:
                unsupported = True
            except Exception:
                resolution_failed = True
        if unsupported:
            try:
                logger.info("Strategy snapshot storage is not available")
            except BaseException:
                pass
            return None
        if resolution_failed:
            try:
                logger.error("Failed to resolve strategy snapshot storage")
            except BaseException:
                pass
            raise QueueError("Strategy snapshot storage is unavailable.") from None
        return storage

    def _snapshot_repository(self, storage: Any) -> SnapshotRepository:
        return SnapshotRepository(
            storage,
            max_bytes=self._snapshot_max_bytes,
            chunk_bytes=self._snapshot_chunk_bytes,
        )

    @staticmethod
    def _confirm_snapshot_delete(
        storage: Any,
        repository: SnapshotRepository,
        key: str,
    ) -> bool:
        """Delete a snapshot key and confirm its absence with one readback.

        Storage backends return a boolean delete result, but stale, legacy, or
        buggy implementations can disagree with the stored state. Treat cleanup
        as complete only when a bounded readback observes no value at ``key``.
        """
        observed: object = None
        retrieve_failed = False
        try:
            storage.delete(key)
            observed, retrieve_failed = repository._retrieve(key)  # noqa: SLF001
            return not retrieve_failed and observed is None
        finally:
            key = ""
            observed = None
            retrieve_failed = False

    def _persist_snapshot(self) -> None:
        """Commit a chunked strategy snapshot or raise a redacted retryable error."""
        state: bytes | None = None
        snapshot_key = ""
        legacy_key: str | None = None
        tombstone_key = ""
        try:
            if self._snapshot_persistence_fenced:
                try:
                    logger.error(
                        "Current strategy snapshot is unreadable; close is fenced"
                    )
                except BaseException:
                    pass
                raise QueueError(
                    "Strategy snapshot persistence is fenced; call reset_snapshot() "
                    "after verifying the replacement state."
                ) from None
            snapshot_failed = False
            try:
                state = self._strategy.snapshot()
            except Exception:
                snapshot_failed = True
                state = None
            if snapshot_failed:
                try:
                    logger.error("Strategy snapshot creation failed")
                except BaseException:
                    pass
                raise QueueError("Strategy snapshot creation failed.") from None

            storage = self._snapshot_storage()
            if storage is None:
                if (
                    state is None
                    and not self._defer_legacy_retirement
                    and not self._legacy_snapshot_retirement_pending
                ):
                    return
                if state is not None:
                    raise QueueError(
                        "Nonempty strategy state requires snapshot storage."
                    )
                raise QueueError("Strategy snapshot storage is unavailable.")
            repository = self._snapshot_repository(storage)
            legacy_key = self._legacy_snapshot_key()

            # If startup could not read a legacy checkpoint and this lifecycle has
            # no replacement state, publishing an empty current manifest would make
            # the preserved legacy value unreachable forever. Keep the current key
            # absent and remove the old empty-state tombstone so a later restart can
            # retry the legacy read. Failure is retryable and prevents destructive
            # strategy cleanup.
            if self._defer_legacy_retirement and state is None:
                cleanup_failed = False
                try:
                    tombstone_key = self._empty_snapshot_tombstone_key()
                    if self._confirm_snapshot_delete(
                        storage, repository, tombstone_key
                    ):
                        tombstone_key = ""
                    else:
                        cleanup_failed = True
                except Exception:
                    cleanup_failed = True
                if cleanup_failed:
                    try:
                        logger.error(
                            "Failed to preserve unread legacy strategy snapshot"
                        )
                    except BaseException:
                        pass
                    raise QueueError(
                        "Unread legacy strategy snapshot cannot be preserved."
                    ) from None
                self._defer_legacy_retirement = False
                return

            # When a restored legacy checkpoint is intentionally transitioned to
            # empty, publish a separate fence before the new manifest. If the
            # manifest or legacy delete is interrupted, a later startup must not
            # resurrect the old raw value. Fresh empty closes do not need this
            # migration marker.
            if state is None and self._legacy_snapshot_retirement_pending:
                tombstone_key = self._empty_snapshot_tombstone_key()
                if not repository._store(  # noqa: SLF001 - same repository protocol
                    tombstone_key, _EMPTY_SNAPSHOT_TOMBSTONE_MARKER
                ):
                    raise QueueError("Strategy snapshot commit failed.") from None

            commit_failed = False
            try:
                snapshot_key = self._snapshot_key()
                repository.commit(snapshot_key, state)
                snapshot_key = ""
            except Exception:
                commit_failed = True
            if commit_failed:
                try:
                    logger.error("Strategy snapshot commit failed")
                except BaseException:
                    pass
                raise QueueError("Strategy snapshot commit failed.")

            # A committed manifest, including an empty manifest, is authoritative.
            # Legacy cleanup therefore happens only after the manifest-last commit.
            self._defer_legacy_retirement = False
            if legacy_key is None:
                return
            cleanup_failed = False
            try:
                if self._confirm_snapshot_delete(storage, repository, legacy_key):
                    legacy_key = None
                    tombstone_key = self._empty_snapshot_tombstone_key()
                    if self._confirm_snapshot_delete(
                        storage, repository, tombstone_key
                    ):
                        tombstone_key = ""
                    else:
                        cleanup_failed = True
                else:
                    cleanup_failed = True
            except Exception:
                cleanup_failed = True
            if cleanup_failed:
                try:
                    logger.error("Failed to retire legacy strategy snapshot")
                except BaseException:
                    pass
        finally:
            state = None
            snapshot_key = ""
            legacy_key = None
            tombstone_key = ""

    def _restore_snapshot(self) -> None:
        """Restore a validated v7/v6/v5/v4 manifest or compatible raw value."""
        storage: Any | None = None
        storage_resolution_failed = False
        try:
            storage = self._snapshot_storage()
        except QueueError:
            storage_resolution_failed = True
        if storage_resolution_failed:
            # A transient storage-resolution failure leaves the authoritative
            # checkpoint unread, not absent: the backend may recover by close
            # time, and a clean-start fallback would then overwrite the only
            # recoverable copy (and retire a legacy checkpoint it never read).
            # Mirror the current-manifest read-failure fence below instead. The
            # resolution failure is already logged at error level by
            # ``_snapshot_storage``; the fence itself surfaces on the next close
            # attempt. ``NotImplementedError`` (storage-incapable) stays a
            # harmless no-op: that backend can hold no checkpoint to protect.
            self._snapshot_persistence_fenced = True
            return
        if storage is None:
            return
        repository = self._snapshot_repository(storage)
        result = None
        tombstone: object = None
        state: bytes | None = None
        snapshot_key = ""
        legacy_key: str | None = None
        tombstone_key = ""
        try:
            read_failed = False
            fence_current_snapshot = False
            try:
                snapshot_key = self._snapshot_key()
                result = repository.read(snapshot_key)
                snapshot_key = ""
            except SnapshotRepositoryError as error:
                read_failed = True
                # An auto-mocked/non-bytes storage value is not a current-format
                # checkpoint and has no recoverable authority to protect. Real
                # manifest retrieval, validation, and chunk failures retain the
                # fence so a clean-start fallback cannot overwrite a checkpoint.
                fence_current_snapshot = str(error) != (
                    "Snapshot manifest has an invalid type."
                )
            except Exception:
                # Any ordinary failure while resolving this queue's snapshot
                # identity or reading the backend is treated as an unread
                # authoritative checkpoint rather than crashing startup.
                read_failed = True
                fence_current_snapshot = True
            if read_failed:
                if fence_current_snapshot:
                    # Do not let the clean-start fallback overwrite the current
                    # manifest. It may still be the only readable copy after a
                    # transient backend/read failure or a partially corrupt chunk.
                    self._snapshot_persistence_fenced = True
                try:
                    logger.error(
                        "Failed to read current strategy snapshot; persistence fenced"
                        if fence_current_snapshot
                        else "Current strategy snapshot value is not usable; starting clean"
                    )
                except BaseException:
                    pass
                return
            assert result is not None

            if not result.found:
                legacy_key_failed = False
                try:
                    legacy_key = self._legacy_snapshot_key()
                except Exception:
                    legacy_key_failed = True
                if legacy_key_failed:
                    self._snapshot_persistence_fenced = True
                    try:
                        logger.error(
                            "Failed to read current strategy snapshot; persistence fenced"
                        )
                    except BaseException:
                        pass
                    return
                if legacy_key is not None:
                    tombstone_failed = False
                    try:
                        tombstone_key = self._empty_snapshot_tombstone_key()
                        tombstone = storage.retrieve(tombstone_key)
                        tombstone_key = ""
                    except Exception:
                        tombstone_failed = True
                    if tombstone_failed:
                        try:
                            logger.error(
                                "Failed to retrieve empty strategy snapshot tombstone; "
                                "checking legacy checkpoint"
                            )
                        except BaseException:
                            pass
                    elif tombstone is not None:
                        return
                    legacy_read_failed = False
                    try:
                        result = repository.read(legacy_key)
                        if result.found:
                            self._legacy_snapshot_retirement_pending = True
                    except SnapshotRepositoryError:
                        legacy_read_failed = True
                    except Exception:
                        legacy_read_failed = True
                    if legacy_read_failed:
                        self._defer_legacy_retirement = True
                        try:
                            logger.error(
                                "Failed to read legacy strategy snapshot; starting clean"
                            )
                        except BaseException:
                            pass
                        return
            if not result.found or result.state is None:
                return
            # Historical raw ``b''`` was the clean-state sentinel.  Keep that
            # migration rule scoped to non-manifest values: a current v7
            # ``state='bytes'`` manifest with an empty payload remains an actual
            # bytes checkpoint and must still reach the strategy restore hook.
            if not result.manifest and result.state == b"":
                return
            state = result.state
            result = None
            tombstone = None
            restore_failed = False
            try:
                if (
                    getattr(type(self._strategy), "restore", None)
                    is QueueStrategy.restore
                ):
                    raise QueueError("Strategy cannot restore a nonempty snapshot.")
                self._strategy.restore(state)
            except Exception:
                restore_failed = True
            if restore_failed:
                # A readable checkpoint that the strategy could not apply remains
                # authoritative. Starting clean and allowing close to publish that
                # clean state would silently discard recoverable work. Require the
                # operator to inspect the replacement state and call reset_snapshot()
                # before any ordinary close can overwrite it.
                self._snapshot_persistence_fenced = True
                try:
                    logger.error("Strategy snapshot restore failed; persistence fenced")
                except BaseException:
                    pass
        finally:
            result = None
            state = None
            tombstone = None
            snapshot_key = ""
            legacy_key = None
            tombstone_key = ""
