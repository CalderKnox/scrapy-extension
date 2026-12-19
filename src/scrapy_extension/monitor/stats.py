"""Scrapy-stats-backed monitor (Unit F — Tier-2).

:class:`ScrapyStatsMonitor` turns monitor hooks into namespaced Scrapy stats
so operators see queue / dedup / error telemetry on the standard Scrapy stats
dump. It is the concrete monitor wired by ``from_crawler`` factories whenever
``crawler.stats`` is available; otherwise components fall back to
:class:`~scrapy_extension.monitor.base.NullMonitor`.
"""

from __future__ import annotations

__all__ = ["ScrapyStatsMonitor"]

import functools
import logging
import math
import re
import threading
import weakref
from collections.abc import Callable
from typing import TYPE_CHECKING, ParamSpec, cast

from scrapy_extension.exceptions.base import _looks_sensitive_text
from scrapy_extension.monitor.base import (
    DEFAULT_BACKPRESSURE_THRESHOLD,
    DEFAULT_POP_RATE_WINDOW_S,
    Monitor,
)
from scrapy_extension.utils._config import _clean_error_boundary

if TYPE_CHECKING:
    from scrapy.statscollectors import StatsCollector

logger = logging.getLogger(__name__)

_P = ParamSpec("_P")
_SAFE_OPERATION_TAG = re.compile(r"^[A-Za-z][A-Za-z0-9_.-]{0,63}\Z")
_SAFE_BREAKER_STATES: frozenset[str] = frozenset({"closed", "half_open", "open"})

#: Reentrant locks keyed by wrapped collector identity. Separate monitors (for
#: example the queue, dupefilter, and pipeline factories all wrap the same
#: ``crawler.stats`` object) must serialize against the SAME lock, otherwise
#: their per-monitor locks do not protect a non-atomic collector from lost
#: increments and interleaved depth/backpressure pairs.
_SHARED_LOCK_GUARD = threading.RLock()
_SHARED_STATS_LOCKS: dict[
    int, tuple[weakref.ReferenceType[object], threading.RLock]
] = {}
#: Per-thread in-flight depth/backpressure pair owners keyed by monitor lock
#: identity, so a collector callback that re-enters this hook on the same thread
#: (through any monitor sharing the collector lock) defers its sample instead of
#: interleaving two gauges mid-pair.
_DEPTH_HOOK_LOCAL = threading.local()


def _stats_lock_for(stats: object) -> threading.RLock:
    """Return one reentrant lock shared by monitors wrapping *stats*.

    Identity is tracked through a weakref in an ``id``-keyed table so the
    lookup never invokes a collector's ``__hash__``/``__eq__`` protocols and
    does not keep a stale collector alive. Collectors that cannot be weakly
    referenced fall back to a monitor-local reentrant lock (fail-safe: telemetry
    isolation is never weakened into a crash or unbounded registry leak).
    """
    key = id(stats)

    def discard(dead_ref: weakref.ReferenceType[object]) -> None:
        try:
            with _SHARED_LOCK_GUARD:
                current = _SHARED_STATS_LOCKS.get(key)
                if current is not None and current[0] is dead_ref:
                    del _SHARED_STATS_LOCKS[key]
        except BaseException:
            # A weakref callback may run during arbitrary interpreter teardown;
            # losing one optional registry cleanup must not raise from GC.
            pass

    with _SHARED_LOCK_GUARD:
        current = _SHARED_STATS_LOCKS.get(key)
        if current is not None:
            if current[0]() is stats:
                return current[1]
            del _SHARED_STATS_LOCKS[key]
    try:
        stats_ref: weakref.ReferenceType[object] = weakref.ref(stats, discard)
    except Exception:  # noqa: BLE001 - non-weakrefable collector fallback
        return threading.RLock()
    candidate = threading.RLock()
    with _SHARED_LOCK_GUARD:
        current = _SHARED_STATS_LOCKS.get(key)
        if current is not None and current[0]() is stats:
            return current[1]
        _SHARED_STATS_LOCKS[key] = (stats_ref, candidate)
    return candidate


def _exact_non_negative_int(value: object) -> int | None:
    """Return *value* only when it is a real non-negative ``int``."""
    if type(value) is int and value >= 0:
        return value
    return None


def _exact_finite_number(value: object) -> int | float | None:
    """Return *value* only when it is a finite, non-bool ``int``/``float``."""
    if type(value) is int:
        try:
            float(value)
        except OverflowError:
            return None
        return value
    if type(value) is float and math.isfinite(value):
        return value
    return None


def _pop_rate_window_tag(window: int | float) -> str:
    """Return a precise, collision-resistant stat tag for a validated window.

    The default 60s window keeps the historical ``1m`` key. Other windows use
    the shortest round-trip representation (with a redundant ``.0`` removed) so
    distinct configured windows cannot collapse onto one ``%g`` tag (for
    example 59.9999999 or 60.0000001 must not become ``60s`` alongside ``1m``).

    Equal numeric windows spelled as ``int`` or ``float`` produce the same tag
    (including large exactly-representable values such as ``10**16`` and
    ``1e16``). Non-exactly-representable ints keep their exact decimal text so
    converting through ``float`` can never merge two distinct windows.
    """
    if window == DEFAULT_POP_RATE_WINDOW_S:
        return "1m"
    if type(window) is float:
        text = repr(window)
    else:
        try:
            as_float = float(window)
        except OverflowError:
            text = str(window)
        else:
            text = repr(as_float) if as_float == window else str(window)
    if text.endswith(".0"):
        text = text[:-2]
    return f"{text}s"


def _stats_safe(hook: Callable[_P, None]) -> Callable[_P, None]:
    """Decorator: a ScrapyStatsMonitor hook must never propagate stats failures.

    Observability must not crash the data path. If the wrapped
    :class:`~scrapy.statscollectors.StatsCollector` raises (a custom collector
    bug, a stats-backend outage), swallow the exception and log at ``debug`` so
    the spider keeps running and the operator can still diagnose via the log.
    Applied to every ``on_*`` hook (R5).

    The broad ``except Exception`` is deliberate (review feedback, R5): the
    decorated hook bodies are trivial -- the only callable that can raise is
    ``self._stats.inc_value`` / ``set_value`` (the rest is a string key), so a
    caught exception is in practice a StatsCollector failure, not a hidden
    programmer error. Decorated hooks are void: the wrapper returns ``None`` on
    both the success and the swallowed-failure paths.

    Directive: keep decorated hook bodies trivial (one stats call). If a hook
    grows non-trivial logic, move ONLY the ``self._stats.*`` call under the
    safe path -- don't let a buggy hook body hide behind this decorator.

    Hook invocations are serialized through a reentrant lock shared by every
    monitor wrapping the same StatsCollector so multi-stat updates (for example
    ``queue/depth`` + ``queue/backpressure`` or the two pop counters) cannot
    interleave across threads or across separate components sharing one
    collector, and a collector without its own locking cannot lose
    read-modify-write increments. An RLock keeps same-thread collector reentry
    from deadlocking.
    """

    @functools.wraps(hook)
    def _wrapper(*args: _P.args, **kwargs: _P.kwargs) -> None:
        hook_failed = False
        try:
            monitor = cast("ScrapyStatsMonitor", args[0])
            with monitor._lock:
                hook(*args, **kwargs)
        except Exception:
            hook_failed = True
        if hook_failed:
            try:
                logger.debug("ScrapyStatsMonitor hook raised; ignored")
            except BaseException:
                # The StatsCollector's ordinary failure is already intentionally
                # suppressed. A logger handler interruption is diagnostic-only and
                # must not make the monitor observable to the data path.
                pass

    return _wrapper


class ScrapyStatsMonitor(Monitor):
    """Monitor that increments namespaced Scrapy stats.

    Stat keys (all additive — existing component stats are untouched):

    - ``queue/push_count`` (counter) — per successful push.
    - ``queue/pop_attempt_count`` (counter) — per pop ATTEMPT (R14-D rename of
      ``queue/pop_count``). ``BackendQueue.pop`` fires :meth:`on_pop` on every
      call — including empty pops and backend failures — because the
      consumer-liveness signal is "is the worker popping at all?", independent
      of whether an item was returned. The stat name now matches the
      per-attempt behavior.
    - ``dupefilter/hit_count`` (counter) — per duplicate request.
    - ``dupefilter/miss_count`` (counter) — per newly-seen request.
    - ``queue/depth`` (gauge) — last-sampled pending depth.
    - ``pipeline/store_count`` (counter) — per successful store.
    - ``errors/<operation>`` (counter) — per operation error. Wired (R14-D) at
      the ``BackendQueue`` push-except, pop backend-failure, and deserialize-fail
      arms.
    - ``queue/backpressure`` (gauge) — set to the sampled ``depth`` when it
      exceeds ``backpressure_threshold``; reset to ``0`` once depth drops back
      under. Set to an int on EVERY depth sample (``0`` under threshold) — it
      is ``None`` only before the first sample, never "until the threshold is
      crossed" (the gauge follows depth, not threshold-crossing history).
    - ``queue/pop_rate_1m`` / ``queue/pop_rate_{N}s`` (gauge) — rolling pops/sec
      over the configured trailing window. Sampled on the same cadence as the
      pop-path depth probe; it may freeze at its last value when no further
      events occur.
    - ``queue/last_pop_epoch`` (gauge) — wall-clock epoch of the latest pop
      attempt. External observers subtract it from current wall time to detect a
      stall without requiring a queue-owned heartbeat thread.
    - ``dupefilter/filter_saturation`` (gauge, 0.0-1.0) — filter fill ratio
      (U2 operability). Rises through 0.9 before ``dupefilter/filter_full``
      ever fires; leading indicator for raising filter capacity. ``0.0`` when
      the filter is unbounded or reports no capacity. Emitted by cuckoo and
      bloom filters (via :meth:`BackendDupeFilter.request_seen`) and by a bounded
      memory filter when it first reaches its cap and during later evictions.
    - ``backend/connect_count`` (counter) — per successful backend connect
      (R14-D connection-lifecycle). Wired from ``ConnectionManager.connect``.
    - ``backend/disconnect_count`` (counter) — per backend disconnect
      (R14-D connection-lifecycle). Wired from ``ConnectionManager.close``.
    - ``backend/disconnect_success_count`` (counter) — per successful final
      backend disconnect.
    - ``backend/disconnect_failure_count`` (counter) — per failed final backend
      disconnect; records no exception details.
    - ``backend/retry_count`` (counter) — per connection retry
      (R14-D connection-lifecycle). Wired from ``ConnectionManager.connect``.

    All hooks are ``@_stats_safe`` — a failing StatsCollector is swallowed +
    logged at debug, never propagated into the data path (R5).

    Attributes:
        _stats: The wrapped Scrapy StatsCollector.
        backpressure_threshold: Depth above which ``queue/backpressure``
            flips on. ``DEFAULT_BACKPRESSURE_THRESHOLD`` by default.
        pop_rate_window_s: Configured trailing window for the pop-rate gauge.
    """

    @_clean_error_boundary
    def __init__(
        self,
        stats: StatsCollector,
        *,
        backpressure_threshold: int = DEFAULT_BACKPRESSURE_THRESHOLD,
        pop_rate_window_s: float = DEFAULT_POP_RATE_WINDOW_S,
    ) -> None:
        """Initialize the monitor.

        Args:
            stats: Scrapy StatsCollector (e.g. ``crawler.stats``).
            backpressure_threshold: Depth above which ``queue/backpressure``
                is set. See :data:`DEFAULT_BACKPRESSURE_THRESHOLD`.
            pop_rate_window_s: Trailing window (seconds) the ``queue/pop_rate_1m``
                gauge is computed over. See :data:`DEFAULT_POP_RATE_WINDOW_S`.
                Round-14 R14-C: threaded via ``BackendScheduler.from_settings``
                so operators can tune the window without code changes (round-12
                U2 left it stuck at the constructor default).

        Raises:
            ValueError: If ``backpressure_threshold`` is not an exact
                non-negative ``int`` or ``pop_rate_window_s`` is not an exact
                positive finite number (booleans are rejected).
        """
        validated_threshold = _exact_non_negative_int(backpressure_threshold)
        if validated_threshold is None:
            raise ValueError("backpressure_threshold must be a non-negative int")
        validated_window = _exact_finite_number(pop_rate_window_s)
        if validated_window is None or validated_window <= 0:
            raise ValueError("pop_rate_window_s must be a positive finite number")
        self._stats = stats
        # Kept as an atomic ``(published_value, validated_threshold)`` tuple:
        # the public attribute remains mutable for existing callers, reads never
        # observe a torn pair, and the hot path validates the depth once instead
        # of re-validating an unchanged immutable threshold on every sample.
        self._threshold_state: tuple[int, int | None] = (
            validated_threshold,
            validated_threshold,
        )
        self.pop_rate_window_s = validated_window
        self._lock = _stats_lock_for(stats)

    @property
    def backpressure_threshold(self) -> int:
        """Depth above which ``queue/backpressure`` flips on.

        Assigning a value that fails integer validation records an invalid
        threshold, causing subsequent ``on_queue_depth`` samples to skip both
        gauge writes until a valid threshold is assigned.
        """
        return self._threshold_state[0]

    @backpressure_threshold.setter
    def backpressure_threshold(self, value: int) -> None:
        # Re-validate on mutation so a hostile/out-of-contract assignment cannot
        # reach a numeric comparison protocol in ``on_queue_depth``.
        validated = _exact_non_negative_int(value)
        self._threshold_state = (value, validated)

    @_stats_safe
    def on_push(self, queue_name: str, priority: float) -> None:
        """Increment ``queue/push_count``."""
        self._stats.inc_value("queue/push_count")

    @_stats_safe
    def on_pop(self, queue_name: str) -> None:
        """Increment ``queue/pop_attempt_count`` (R14-D rename — per attempt).

        ``BackendQueue.pop`` fires this on every call — including empty pops and
        backend failures — because the consumer-liveness signal is "is the worker
        popping at all?", independent of whether an item was returned. The stat
        key was renamed from ``queue/pop_count`` so the name matches the
        per-attempt behavior.

        Backward-compat: the legacy ``queue/pop_count`` key is ALSO incremented
        so existing dashboards and the out-of-scope test suite keep working
        during the rename window. The legacy key is documented as deprecated in
        favor of ``queue/pop_attempt_count`` and may be dropped at the next
        major.
        """
        self._stats.inc_value("queue/pop_attempt_count")
        # Legacy alias — preserved for backward compat with existing dashboards
        # and the pre-rename test suite. Deprecated in favor of the renamed key.
        self._stats.inc_value("queue/pop_count")

    @_stats_safe
    def on_dedup_hit(self, key: str) -> None:
        """Increment ``dupefilter/hit_count``."""
        self._stats.inc_value("dupefilter/hit_count")

    @_stats_safe
    def on_dedup_miss(self, key: str) -> None:
        """Increment ``dupefilter/miss_count``."""
        self._stats.inc_value("dupefilter/miss_count")

    @_stats_safe
    def on_queue_depth(self, queue_name: str, depth: int) -> None:
        """Set the ``queue/depth`` gauge and update ``queue/backpressure``.

        Valid samples set ``queue/depth`` to the sampled depth (gauge semantics).
        If the depth is invalid or ``backpressure_threshold`` was assigned an
        out-of-contract value, both gauges are left unchanged.

        ``queue/backpressure`` follows the current sampled depth: when ``depth >
        backpressure_threshold`` it is set to ``depth``; when depth drops back to
        or below the threshold it is reset to ``0`` so the alert clears cleanly
        for operators. Observability only — no throttling action is taken here.
        A same-thread collector callback that re-enters this hook has its sample
        deferred until the in-flight pair completes, so each pair remains
        contiguous.
        """
        validated_depth = _exact_non_negative_int(depth)
        _, validated_threshold = self._threshold_state
        if validated_depth is None or validated_threshold is None:
            return
        active_states = getattr(_DEPTH_HOOK_LOCAL, "active", None)
        lock_key = id(self._lock)
        if active_states is not None:
            pending = active_states.get(lock_key)
            if pending is not None:
                # A same-thread collector callback re-entered this hook while
                # the outer depth/backpressure pair is mid-update (the monitor's
                # RLock permits reentry). Defer the nested sample so every pair
                # is written contiguously and final gauges match each other.
                pending.append((self, validated_depth, validated_threshold))
                return
        else:
            active_states = {}
            _DEPTH_HOOK_LOCAL.active = active_states
        pending: list[tuple[ScrapyStatsMonitor, int, int]] = []
        active_states[lock_key] = pending
        try:
            self._write_depth_pair(validated_depth, validated_threshold)
            while pending:
                owner, pending_depth, pending_threshold = pending.pop(0)
                owner._write_depth_pair(pending_depth, pending_threshold)
        finally:
            active_states.pop(lock_key, None)

    def _write_depth_pair(self, depth: int, threshold: int) -> None:
        """Write one contiguous ``queue/depth`` + ``queue/backpressure`` pair."""
        self._stats.set_value("queue/depth", depth)
        if depth > threshold:
            self._stats.set_value("queue/backpressure", depth)
        else:
            self._stats.set_value("queue/backpressure", 0)

    @_stats_safe
    def on_store(self, key: str) -> None:
        """Increment ``pipeline/store_count``.

        The item pipeline itself is implemented in another lane; this hook is
        defined so the pipeline can emit through the same monitor interface.
        """
        self._stats.inc_value("pipeline/store_count")

    @_stats_safe
    def on_filter_full(self) -> None:
        """Increment ``dupefilter/filter_full``.

        The dupefilter emits this when a bounded-capacity membership filter
        (cuckoo) reports it is full and the dupefilter degrades by allowing the
        overflow request through. Counts every occurrence; the dupefilter
        additionally warns once per process via its own logger.
        """
        self._stats.inc_value("dupefilter/filter_full")

    @_stats_safe
    def on_pop_rate(self, window_s: float, rate: float) -> None:
        """Set the ``queue/pop_rate_1m`` gauge.

        The stat key is window-tagged: ``queue/pop_rate_1m`` at the default 60s
        window, or ``queue/pop_rate_{N}s`` when
        ``SCRAPY_MONITOR_POP_RATE_WINDOW_S`` is overridden. ``BackendQueue``
        forwards its configured ``pop_rate_window_s`` here, so the key always
        reflects the window an operator is looking at on the stats dump. ``rate``
        is pops per second over that trailing window. Because emission is driven
        by pop events, the gauge can freeze after a complete stall; use
        ``queue/last_pop_epoch`` for an externally computed liveness age.

        Args:
            window_s: Trailing window the rate was computed over (seconds).
                Recorded in the stat key (``1m`` for the default 60s).
            rate: Pops per second over ``window_s``.
        """
        validated_window = _exact_finite_number(window_s)
        validated_rate = _exact_finite_number(rate)
        if (
            validated_window is None
            or validated_window <= 0
            or validated_rate is None
            or validated_rate < 0
        ):
            return
        tag = _pop_rate_window_tag(validated_window)
        self._stats.set_value(f"queue/pop_rate_{tag}", validated_rate)

    @_stats_safe
    def on_last_pop_epoch(self, epoch: float) -> None:
        """Set ``queue/last_pop_epoch`` to the latest pop-attempt wall time."""
        validated_epoch = _exact_finite_number(epoch)
        if validated_epoch is None:
            return
        self._stats.set_value("queue/last_pop_epoch", validated_epoch)

    @_stats_safe
    def on_filter_saturation(self, used: int, capacity: int | None) -> None:
        """Set the ``dupefilter/filter_saturation`` gauge (0.0-1.0).

        Saturation is ``used / capacity`` clamped to ``[0.0, 1.0]``. An unbounded
        filter (``capacity is None``) reports ``0.0`` — it cannot be saturated, so
        the gauge stays at the floor and operators are not misled by a stale
        nonzero reading. Cuckoo and Bloom filters report after each deduplication
        decision. Bounded Memory filters report only when a successful insert
        reaches or remains at the capacity ceiling (including eviction); duplicate
        hits stay silent. Unsupported filters leave the gauge untouched.

        Args:
            used: Items currently recorded in the filter.
            capacity: Filter capacity in items, or ``None`` if unbounded.
        """
        validated_used = _exact_non_negative_int(used)
        if validated_used is None:
            return
        if capacity is None:
            ratio = 0.0
        else:
            validated_capacity = _exact_non_negative_int(capacity)
            if validated_capacity is None:
                return
            if validated_capacity <= 0:
                ratio = 0.0
            elif validated_used >= validated_capacity:
                ratio = 1.0
            else:
                # ``used < capacity`` keeps the quotient <= 1, avoiding the
                # float-overflow error ``large_int / small_int`` can raise.
                ratio = validated_used / validated_capacity
        self._stats.set_value("dupefilter/filter_saturation", ratio)

    @_stats_safe
    def on_error(self, operation: str, error: BaseException) -> None:
        """Increment ``errors/<operation>``.

        Args:
            operation: Short operation tag (``"push"``, ``"pop"``, ...).
            error: The exception (recorded by count; the message is not
                emitted to stats — log it separately if needed).
        """
        if (
            type(operation) is str
            and _SAFE_OPERATION_TAG.fullmatch(operation) is not None
            and not _looks_sensitive_text(operation)
        ):
            tag = operation
        else:
            tag = "redacted"
        self._stats.inc_value(f"errors/{tag}")

    @_stats_safe
    def on_breaker_state(self, name: str, state: str) -> None:
        """Increment ``breaker/<state>`` (R144 P2-4).

        Args:
            name: The breaker's diagnostic name (recorded nowhere — the
                counter is keyed by state; the name stays out of stats keys
                so backend identifiers cannot leak into telemetry).
            state: The new state value (``"open"``, ``"half_open"``,
                ``"closed"``).
        """
        tag = (
            state
            if type(state) is str and state in _SAFE_BREAKER_STATES
            else "redacted"
        )
        self._stats.inc_value(f"breaker/{tag}")

    @_stats_safe
    def on_connect(self, backend_type: str) -> None:
        """Increment ``backend/connect_count`` (R14-D connection-lifecycle).

        Args:
            backend_type: The backend-type registry string that connected.
        """
        self._stats.inc_value("backend/connect_count")

    @_stats_safe
    def on_disconnect(self, backend_type: str, reason: str | None) -> None:
        """Increment ``backend/disconnect_count`` (R14-D connection-lifecycle).

        Args:
            backend_type: The backend-type registry string that disconnected.
            reason: Scrapy engine close reason (or ``None``).
        """
        self._stats.inc_value("backend/disconnect_count")

    @_stats_safe
    def on_disconnect_result(self, backend_type: str, succeeded: bool) -> None:
        """Increment the fixed success or failure disconnect counter.

        Args:
            backend_type: The backend-type registry string that disconnected.
            succeeded: Whether ``backend.disconnect()`` returned successfully.
        """
        del backend_type
        if type(succeeded) is not bool:
            return
        stat_key = (
            "backend/disconnect_success_count"
            if succeeded
            else "backend/disconnect_failure_count"
        )
        self._stats.inc_value(stat_key)

    @_stats_safe
    def on_retry(self, backend_type: str, attempt: int) -> None:
        """Increment ``backend/retry_count`` (R14-D connection-lifecycle).

        Args:
            backend_type: The backend-type registry string being retried.
            attempt: 1-based retry index (1 = first retry).
        """
        self._stats.inc_value("backend/retry_count")

    @_stats_safe
    def on_buffer_depth(self, depth: int) -> None:
        """Set the ``pipeline/buffer_depth`` gauge (batched-storage operability).

        Lets operators alert before the crash-before-flush loss window grows.
        ``depth`` is the number of accepted-but-not-yet-persisted items in the
        :class:`BatchedStorageStrategy`, including any in-flight backend snapshot.

        Args:
            depth: Number of accepted-but-not-yet-persisted items.
        """
        validated_depth = _exact_non_negative_int(depth)
        if validated_depth is None:
            return
        self._stats.set_value("pipeline/buffer_depth", validated_depth)

    @_stats_safe
    def on_delay_depth(self, depth: int) -> None:
        """Set the ``queue/delay_depth`` gauge (delay-strategy operability).

        Lets operators alert before the in-process delay heap grows unbounded
        (the held-delay state is in-process and lost on crash).

        Args:
            depth: Number of items currently held in the delay heap.
        """
        validated_depth = _exact_non_negative_int(depth)
        if validated_depth is None:
            return
        self._stats.set_value("queue/delay_depth", validated_depth)
