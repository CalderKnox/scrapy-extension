"""Circuit-breaker state machine for hot-path backend operations.

Once a backend is connected, every ``push``/``pop``/``add``/``contains``/``store``
hit can raise ``QueueError`` / ``BackendError`` straight to the scheduler, which
logs and returns ``None`` — a degraded backend silently drops requests forever
with no recovery signal and no way to fail-fast.

This module provides a classic three-state circuit breaker
(``CLOSED`` → ``OPEN`` → ``HALF_OPEN``) that wraps hot-path callables so that:

- In ``CLOSED`` state the call is delegated to the backend; a run of
  ``failure_threshold`` consecutive failures trips the breaker to ``OPEN``.
- In ``OPEN`` state the breaker **fails fast**: it raises
  :class:`CircuitBreakerOpenError` **without** calling the backend, so the
  scheduler/pipeline/dupefilter see a typed backend error and the network is
  spared while the backend is known-broken.
- After ``reset_timeout`` seconds elapse, the breaker transitions to
  ``HALF_OPEN`` and allows a single **probe** call through. A successful probe
  resets the breaker to ``CLOSED`` (and clears the failure count); a failed
  probe re-opens it.

The breaker is thread-safe (Scrapy uses threads and the
:class:`~scrapy_extension.backends.connectors.ConnectionManager` is shared). A
monotonic time source is injectable via ``time_fn`` so tests can advance the
clock without ``time.sleep``.
"""

from __future__ import annotations

import math
import threading
import time
import weakref
from collections.abc import Callable
from enum import Enum
from typing import Any, NamedTuple

from scrapy_extension.backends.base import (
    QueueBackend,
    SetBackend,
    StorageBackend,
    _DurablePushRequired,
)
from scrapy_extension.exceptions import (
    BackendConnectionError,
    BackendError,
    QueueError,
    StorageError,
    sanitize_backend_error,
)
from scrapy_extension.exceptions.base import _looks_sensitive_text


_TYPE_MRO_DESCRIPTOR = type.__dict__["__mro__"]


def _is_exception_type(candidate: object) -> bool:
    """Check ``candidate`` is a BaseException subclass without metaclass hooks."""
    try:
        mro = _TYPE_MRO_DESCRIPTOR.__get__(candidate, type)
    except BaseException:
        return False
    return type(mro) is tuple and any(item is BaseException for item in mro)


__all__ = [
    "CIRCUIT_BREAKER_MAX_RESET_TIMEOUT_S",
    "BreakerState",
    "CircuitBreaker",
    "CircuitBreakerOpenError",
    "wrap_queue_backend",
    "wrap_set_backend",
    "wrap_storage_backend",
]

# R21-A: upper bound on reset_timeout. An OPEN breaker recovers via
# ``(now - opened_at) >= reset_timeout``; for ``inf`` (or any value exceeding the
# process lifetime) that test is always False, so the breaker wedges OPEN
# forever — permanent fail-fast with no self-heal. Mirrors throttle's
# ``THROTTLE_MAX_MIN_INTERVAL_S`` ceiling discipline.
# P3-1: the ceiling lives in the dependency-free core.types leaf
# (settings imports it without executing the backend graph); re-exported here.
from scrapy_extension.core.types import CIRCUIT_BREAKER_MAX_RESET_TIMEOUT_S

_SAFE_QUEUE_OPERATIONS = frozenset(
    {"push", "pop", "ack", "nack", "queue_len", "clear_queue"}
)
_SAFE_STORAGE_OPERATIONS = frozenset(
    {
        "store",
        "retrieve",
        "delete",
        "exists",
        "ttl",
        "list_storage_keys",
        "clear_storage",
    }
)
_QUEUE_METHOD_OPERATIONS = {
    "push": "push",
    "_push_with_durability": "push",
    "pop": "pop",
    "pop_with_ack": "pop",
    "ack": "ack",
    "nack": "nack",
    "queue_len": "queue_len",
    "clear_queue": "clear_queue",
}
_STORAGE_METHOD_OPERATIONS = {
    "store": "store",
    "retrieve": "retrieve",
    "delete": "delete",
    "exists": "exists",
    "ttl": "ttl",
    "list_storage_keys": "list_storage_keys",
    "clear_storage": "clear_storage",
}
_SET_METHOD_OPERATIONS = {
    "add": "add",
    "contains": "contains",
    "remove": "remove",
    "set_len": "set_len",
    "clear_set": "clear_set",
}
_SAFE_NOT_IMPLEMENTED_MESSAGES = frozenset(
    {
        "RocketMQ queue depth is unsupported: no broker-side depth RPC",
        "Pulsar queue depth requires the admin API, which is not configured",
        "Memcached flush_all does not support prefix scoping; pass prefix=None only "
        "when a server-wide flush is explicitly acceptable.",
        "Memcached clear_storage would flush every key on the server. Set "
        "SCRAPY_MEMCACHED_ALLOW_FLUSH_ALL=true (allow_flush_all=True) only "
        "for a dedicated cache where that destructive scope is intended.",
    }
)


def _safe_callable_name(func: Any, fallback: str) -> str:
    """Read plugin callable metadata without allowing diagnostic hooks to run."""
    try:
        candidate = getattr(func, "__name__", fallback)
    except Exception:
        return fallback
    return candidate if type(candidate) is str else fallback


def _new_operation_error(method_name: str, message: str) -> BackendError:
    """Build a typed static error for one protected proxy operation."""
    queue_operation = _QUEUE_METHOD_OPERATIONS.get(method_name)
    if queue_operation is not None:
        return QueueError(message, operation=queue_operation)
    storage_operation = _STORAGE_METHOD_OPERATIONS.get(method_name)
    if storage_operation is not None:
        return StorageError(message, operation=storage_operation)
    if method_name in _SET_METHOD_OPERATIONS:
        return BackendConnectionError(message)
    return BackendError(message)


def _sanitize_ordinary_failure(
    method_name: str, error: Exception
) -> BackendError | NotImplementedError:
    """Rebuild one ordinary plugin failure without carrying its traceback."""
    if type(error) is NotImplementedError:
        try:
            raw_args = error.args
        except Exception:
            raw_args = None
        if (
            type(raw_args) is tuple
            and len(raw_args) == 1
            and type(raw_args[0]) is str
            and raw_args[0] in _SAFE_NOT_IMPLEMENTED_MESSAGES
        ):
            return NotImplementedError(raw_args[0])
    return _new_operation_error(method_name, "Backend operation failed.")


def _unavailable_proxy_operation(
    method_name: str,
) -> Callable[..., Any]:
    """Return a static fallback when a plugin hides one interface method."""

    def unavailable(*args: Any, **kwargs: Any) -> Any:
        del args
        del kwargs
        raise _new_operation_error(method_name, "Backend operation is unavailable.")

    return unavailable


class BreakerState(str, Enum):
    """Circuit-breaker operating state.

    Attributes:
        CLOSED: Normal operation — calls are delegated to the backend.
        OPEN: Tripped — calls fail-fast without touching the backend.
        HALF_OPEN: Probe mode — a single trial call is allowed through to
            test whether the backend has recovered.
    """

    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class _CallAdmission(NamedTuple):
    """State generation under which one backend call was admitted."""

    state: BreakerState
    epoch: int


class CircuitBreakerOpenError(BackendError):
    """Raised when a call is rejected because the breaker is OPEN.

    Subclasses :class:`~scrapy_extension.exceptions.BackendError` so every
    existing ``except BackendError`` site (scheduler / pipeline / dupefilter)
    continues to handle the rejection uniformly — no new exception plumbing
    required upstream.

    Attributes:
        name: The breaker's human-readable name (e.g. ``"redis-queue"``).
    """

    def __init__(self, name: str) -> None:
        safe_name = (
            name
            if type(name) is str and not _looks_sensitive_text(name)
            else "backend-operation"
        )
        self.name = safe_name
        super().__init__(f"Circuit breaker open for {safe_name!r}")


class CircuitBreaker:
    """Thread-safe three-state circuit breaker.

    The breaker counts **consecutive** failures: a single success resets the
    count to zero. This matches the semantics operators expect — a flapping
    backend that fails intermittently with occasional successes should not trip
    as readily as one that has gone hard-down, and recovery (a single clean
    probe in HALF_OPEN) restores full availability immediately.

    Attributes:
        name: Human-readable identifier used in error messages and logs.
        failure_threshold: Consecutive failures required to trip CLOSED→OPEN.
            Must be >= 1.
        reset_timeout: Seconds the breaker stays OPEN before allowing a
            HALF_OPEN probe. Must be >= 0.
        time_fn: Monotonic clock callable; defaults to :func:`time.monotonic`.
        failure_exceptions: Exception classes that represent backend failures.
            Other exceptions propagate without changing breaker state.
    """

    def __init__(
        self,
        name: str,
        *,
        failure_threshold: int = 5,
        reset_timeout: float = 30.0,
        time_fn: Callable[[], float] | None = None,
        failure_exceptions: tuple[type[BaseException], ...] = (BaseException,),
        on_state_change: Callable[[str, str], None] | None = None,
    ) -> None:
        validation_error: ValueError | None = None
        threshold_valid = type(failure_threshold) is int and failure_threshold >= 1
        reset_type = type(reset_timeout)
        if not threshold_valid:
            validation_error = ValueError("failure_threshold must be an int >= 1")
        elif reset_type is not int and reset_type is not float:
            # R34-B: reject bool and subclasses without coercing/repr-ing
            # untrusted input; ``True`` is an int subclass and a hostile float
            # subclass can override repr/float hooks.
            validation_error = ValueError("reset_timeout must be a finite float >= 0")
        elif reset_type is float and not math.isfinite(reset_timeout):
            validation_error = ValueError("reset_timeout must be a finite float >= 0")
        elif reset_timeout < 0:
            validation_error = ValueError("reset_timeout must be a finite float >= 0")
        elif reset_timeout > CIRCUIT_BREAKER_MAX_RESET_TIMEOUT_S:
            validation_error = ValueError(
                f"reset_timeout must be <= {CIRCUIT_BREAKER_MAX_RESET_TIMEOUT_S}s "
                "(an OPEN breaker must be able to recover)"
            )
        elif (
            type(failure_exceptions) is not tuple
            or not failure_exceptions
            or any(not _is_exception_type(entry) for entry in failure_exceptions)
        ):
            validation_error = ValueError(
                "failure_exceptions must be a tuple of exception classes"
            )
        elif time_fn is not None and not callable(time_fn):
            validation_error = ValueError("time_fn must be callable")
        elif on_state_change is not None and not callable(on_state_change):
            validation_error = ValueError("on_state_change must be callable")
        if validation_error is not None:
            # Release untrusted constructor arguments before exposing the
            # static validation error to traceback introspection.
            del (
                name,
                failure_threshold,
                reset_timeout,
                time_fn,
                failure_exceptions,
                on_state_change,
            )
            raise validation_error
        self.name = (
            name
            if type(name) is str and not _looks_sensitive_text(name)
            else "backend-operation"
        )
        self.failure_threshold = failure_threshold
        self.reset_timeout = float(reset_timeout)
        self.failure_exceptions = failure_exceptions
        self._time_fn: Callable[[], float] = time_fn or time.monotonic
        # Optional transition observer (breaker name, new state value). Emitted
        # strictly OUTSIDE ``_lock`` (see _notify_pending) and serialized by a
        # separate emission lock in state-machine order, so a slow or hostile
        # observer cannot stall the ordinary call path or reorder concurrent
        # transitions. Emissions are best-effort diagnostics: an observer
        # failure is swallowed and never perturbs breaker bookkeeping.
        self._on_state_change = on_state_change
        self._lock = threading.Lock()
        # ``RLock`` tolerates an observer that re-enters reset/call on the same
        # thread while still ordering emissions from distinct threads. A nested
        # drain defers to the outer one (see ``_notify_drain_thread``) so the
        # shared pending queue is still emitted in state-machine order.
        self._notify_lock = threading.RLock()
        self._notify_drain_thread: int | None = None
        self._state = BreakerState.CLOSED
        self._failure_count = 0
        self._last_failure_time: float | None = None
        # Incremented on every state transition and explicit reset. Calls execute
        # outside ``_lock``; their result may only mutate the generation under
        # which it was admitted. This fences late old-socket failures after a
        # complete OPEN → HALF_OPEN → CLOSED recovery cycle.
        self._epoch = 0
        # Guards the HALF_OPEN window so only ONE thread issues the probe call.
        # Set in _allow_call() on the OPEN→HALF_OPEN transition; cleared under the
        # lock once the probe's outcome is recorded. Without this, the lock is
        # released between _allow_call() (which flips OPEN→HALF_OPEN) and func(),
        # so N threads in the reset-timeout window all observe HALF_OPEN and call
        # the backend concurrently — defeating the "single probe" contract.
        self._probe_in_flight: bool = False
        # Monotonic timestamp of the in-flight probe's claim, for the
        # probe-deadline re-open below; None whenever the slot is free.
        self._probe_started_at: float | None = None
        # State transitions appended under ``_lock`` and drained outside it by
        # ``_notify_pending`` — each transition is emitted exactly once.
        self._pending_state_changes: list[BreakerState] = []

    # --- introspection (lock-protected reads for test determinism) ---

    @property
    def state(self) -> BreakerState:
        """Current breaker state (under the lock)."""
        with self._lock:
            return self._state

    @property
    def failure_count(self) -> int:
        """Current consecutive-failure count (under the lock)."""
        with self._lock:
            return self._failure_count

    @property
    def last_failure_time(self) -> float | None:
        """Monotonic timestamp of the last recorded failure, or ``None``."""
        with self._lock:
            return self._last_failure_time

    def reset(self) -> None:
        """Force the breaker back to CLOSED and clear failure bookkeeping.

        Useful for tests and for explicit operator-driven recovery (e.g. after a
        manual reconnect). Does not invoke any backend.
        """
        with self._lock:
            if self._state is not BreakerState.CLOSED:
                self._pending_state_changes.append(BreakerState.CLOSED)
            self._state = BreakerState.CLOSED
            self._epoch += 1
            self._failure_count = 0
            self._last_failure_time = None
            self._probe_in_flight = False
            self._probe_started_at = None
        self._notify_pending()

    def new_generation(self) -> CircuitBreaker:
        """Return a CLOSED breaker with the same immutable configuration.

        Backend reconnect replaces one connection generation with another. A
        retained proxy can still finish an old in-flight call after that point;
        giving the replacement backend a distinct breaker prevents that late
        outcome from mutating the new generation's availability state.

        Returns:
            A fresh breaker with identical name, thresholds, clock, failure
            exception policy, and transition observer.
        """
        return CircuitBreaker(
            self.name,
            failure_threshold=self.failure_threshold,
            reset_timeout=self.reset_timeout,
            time_fn=self._time_fn,
            failure_exceptions=self.failure_exceptions,
            on_state_change=self._on_state_change,
        )

    def _notify_pending(self) -> None:
        """Emit pending state transitions outside the breaker lock.

        Each transition is appended exactly once under ``_lock``; this drain
        swaps the list under the lock and invokes the observer without it held.
        Emissions are serialized by ``_notify_lock`` so two threads cannot
        reorder transitions relative to the state machine. A reentrant observer
        that produces another transition only queues it; the outer drain emits
        the current batch first and then drains the queued transition in order.
        The common case (nothing pending) returns after the same single
        ``_lock`` acquisition as before, so a slow observer cannot stall an
        ordinary call path.
        An observer exception (including a hostile ``BaseException``) is
        swallowed — diagnostics must never perturb the hot path — and the
        remaining transitions of the drain still fire.
        """
        callback = self._on_state_change
        if callback is None:
            with self._lock:
                self._pending_state_changes.clear()
            return
        with self._lock:
            if not self._pending_state_changes:
                return
        with self._notify_lock:
            thread_id = threading.get_ident()
            if self._notify_drain_thread == thread_id:
                # A reentrant observer queued another transition. Leave it in
                # the shared pending list: the outer drain emits the current
                # batch first and then drains the nested transition in order.
                return
            self._notify_drain_thread = thread_id
            try:
                while True:
                    with self._lock:
                        pending = self._pending_state_changes
                        self._pending_state_changes = []
                    if not pending:
                        return
                    for state in pending:
                        try:
                            callback(self.name, state.value)
                        except BaseException:
                            pass
            finally:
                self._notify_drain_thread = None

    def _now(self) -> float:
        """Read the current monotonic time via the injected clock."""
        return self._time_fn()

    def _allow_call(self) -> _CallAdmission:
        """Decide whether a call may proceed and return its state generation.

        Called under ``self._lock``. Returns the state and transition epoch the
        caller should operate under:

        - ``OPEN`` → reject without touching the backend.
        - ``CLOSED`` or ``HALF_OPEN`` → invoke the backend; the caller records
          the outcome via :meth:`_record_success` / :meth:`_record_failure`.

        If the breaker is OPEN but ``reset_timeout`` has elapsed, it transitions
        to ``HALF_OPEN`` here (lazy transition on the next call — no background
        thread required) and claims the single-probe slot via
        ``_probe_in_flight``. While a probe is in flight, any other caller that
        observes HALF_OPEN is rejected as if OPEN, so only ONE thread issues the
        probe call (the documented contract).
        """
        if self._state is BreakerState.OPEN:
            now = self._now()
            opened_at = self._last_failure_time
            if opened_at is not None and (now - opened_at) >= self.reset_timeout:
                # Cool-down elapsed — allow a single probe. Claim the probe slot; no
                # other thread can enter func() in HALF_OPEN until this probe settles.
                self._state = BreakerState.HALF_OPEN
                self._epoch += 1
                self._probe_in_flight = True
                self._probe_started_at = now
                self._pending_state_changes.append(BreakerState.HALF_OPEN)
            else:
                return _CallAdmission(BreakerState.OPEN, self._epoch)
        elif self._state is BreakerState.HALF_OPEN:
            if self._probe_in_flight:
                started_at = self._probe_started_at
                if (
                    self.reset_timeout > 0
                    and started_at is not None
                    and (self._now() - started_at) >= self.reset_timeout
                ):
                    # The probe claimed the slot but never settled: a hung call
                    # would otherwise wedge HALF_OPEN forever (no timer releases
                    # the slot — only the probe's outcome does). Re-open with a
                    # fresh failure timestamp so the cool-down window restarts.
                    # The late probe outcome is fenced by the epoch bump: it can
                    # neither close the re-opened breaker nor double-count. The
                    # deadline derives from reset_timeout, so a degenerate
                    # reset_timeout of 0 (probe immediately) keeps the legacy
                    # single-probe behavior with no deadline.
                    self._state = BreakerState.OPEN
                    self._epoch += 1
                    self._failure_count = 0
                    self._last_failure_time = self._now()
                    self._probe_in_flight = False
                    self._probe_started_at = None
                    self._pending_state_changes.append(BreakerState.OPEN)
                # A probe is already in flight (another thread claimed the slot in this
                # HALF_OPEN window). Fail fast without issuing a second concurrent probe.
                return _CallAdmission(BreakerState.OPEN, self._epoch)
            # A prior non-counted exception or process signal released the probe
            # slot while deliberately leaving the breaker HALF_OPEN. Re-claim it for
            # this call so concurrent callers still observe the single-probe rule.
            self._probe_in_flight = True
            self._probe_started_at = self._now()
        return _CallAdmission(self._state, self._epoch)

    def _record_success(self, admission: _CallAdmission) -> None:
        """Record a successful call, possibly closing the breaker.

        On any success the consecutive-failure count resets to zero. If the call
        was a HALF_OPEN probe, the breaker closes fully and the probe slot is
        released.

        ``call()`` captures an admission epoch under the lock, releases it for
        ``func()``, then re-acquires the lock here. Any intervening state
        transition makes the result stale: neither a late success nor failure may
        mutate the newer generation's bookkeeping.
        """
        if admission.epoch != self._epoch or admission.state is not self._state:
            return
        self._failure_count = 0
        self._last_failure_time = None
        if admission.state is BreakerState.HALF_OPEN:
            self._state = BreakerState.CLOSED
            self._epoch += 1
            self._probe_in_flight = False
            self._probe_started_at = None
            self._pending_state_changes.append(BreakerState.CLOSED)

    def _record_failure(self, admission: _CallAdmission) -> None:
        """Record a failed call, possibly tripping / re-opening the breaker.

        A HALF_OPEN probe failure re-opens immediately (one strike and the
        backend is considered still-broken) and the probe slot is released so the
        next cool-down window can issue a fresh probe. A CLOSED failure increments
        the consecutive count and trips when the threshold is reached.
        """
        if admission.epoch != self._epoch or admission.state is not self._state:
            return
        self._last_failure_time = self._now()
        if admission.state is BreakerState.HALF_OPEN:
            self._state = BreakerState.OPEN
            self._epoch += 1
            self._failure_count = 0
            self._probe_in_flight = False
            self._probe_started_at = None
            self._pending_state_changes.append(BreakerState.OPEN)
            return
        self._failure_count += 1
        if self._failure_count >= self.failure_threshold:
            self._state = BreakerState.OPEN
            self._epoch += 1
            self._pending_state_changes.append(BreakerState.OPEN)

    def _release_probe(self, admission: _CallAdmission) -> None:
        """Release a non-counted HALF_OPEN call only in its admission epoch."""
        if (
            admission.state is BreakerState.HALF_OPEN
            and admission.epoch == self._epoch
            and self._state is BreakerState.HALF_OPEN
        ):
            self._probe_in_flight = False

    def call(self, func: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        """Invoke ``func(*args, **kwargs)`` under the breaker's protection.

        Behavior by state:

        - ``CLOSED`` / ``HALF_OPEN``: delegate to ``func``. On success the
          failure count resets (and HALF_OPEN closes); on failure the count
          increments (or the breaker trips / re-opens).
        - ``OPEN``: raise :class:`CircuitBreakerOpenError` **without** calling
          ``func`` — fail-fast so callers and the network are spared while the
          backend is known-broken.

        Args:
            func: The callable to invoke (typically a bound backend method).
            *args: Positional arguments forwarded to ``func``.
            **kwargs: Keyword arguments forwarded to ``func``.

        Returns:
            Whatever ``func`` returns.

        Raises:
            CircuitBreakerOpenError: If the breaker is OPEN.
            Exception: Any exception raised by ``func`` is re-raised unchanged
                after the failure is recorded.

        .. note::
            ``KeyboardInterrupt`` / ``SystemExit`` / ``GeneratorExit`` are **not**
            treated as backend failures — they propagate immediately without
            touching breaker state, matching the connect-path's broad-except
            discipline elsewhere in the package.
        """
        with self._lock:
            admission = self._allow_call()
            rejected = admission.state is BreakerState.OPEN
        if rejected:
            # A rejection can still carry a transition: the stuck-probe
            # deadline re-open above fires exactly on this arm.
            self._notify_pending()
            raise CircuitBreakerOpenError(self.name)
        if admission.state is BreakerState.HALF_OPEN:
            # Emit the OPEN -> HALF_OPEN claim before the probe runs so the
            # telemetry window covers the probe itself, not only its
            # settlement. The pending list holds exactly this transition and
            # the lock is free. (A degenerate reset_timeout of 0 skips the
            # probe deadline entirely — see the deadline arm above.)
            self._notify_pending()

        try:
            result = func(*args, **kwargs)
        except BaseException as exc:
            # Do not let process-control flow perturb breaker bookkeeping. In
            # addition to Ctrl-C/interpreter shutdown, GeneratorExit is a direct
            # BaseException used to stop generator-owned work and is not a broker
            # failure either.
            if isinstance(exc, (KeyboardInterrupt, SystemExit, GeneratorExit)):
                # Regression fix: _allow_call() claimed the single HALF_OPEN probe
                # slot (_probe_in_flight=True) before func ran. If the signal arrives
                # mid-probe we must release it — otherwise the breaker wedges
                # HALF_OPEN forever (no timer releases the slot; only _record_success
                # / _record_failure do, and we deliberately skip both for signals).
                if admission.state is BreakerState.HALF_OPEN:
                    with self._lock:
                        self._release_probe(admission)
                del func
                del args
                del kwargs
                del admission
                del exc
                raise
            if isinstance(exc, _DurablePushRequired) or not isinstance(
                exc, self.failure_exceptions
            ):
                # Caller/input errors and the durable-policy rejection are neither
                # backend failures nor successful traffic.
                # failure. A HALF_OPEN call already claimed the sole probe slot, so
                # release it without closing or re-opening the breaker; the next
                # eligible call can perform the real recovery probe.
                if admission.state is BreakerState.HALF_OPEN:
                    with self._lock:
                        self._release_probe(admission)
                del func
                del args
                del kwargs
                del admission
                del exc
                raise
            with self._lock:
                self._record_failure(admission)
            self._notify_pending()
            del func
            del args
            del kwargs
            del admission
            del exc
            raise
        else:
            with self._lock:
                self._record_success(admission)
            self._notify_pending()
            return result


# ---------------------------------------------------------------------------
# Backend proxies
# ---------------------------------------------------------------------------
#
# A proxy wraps the backend's *hot-path* (network-touching) methods under a
# shared breaker while transparently forwarding every other attribute to the
# underlying backend. Administrative I/O methods (``queue_len`` / ``clear_*`` /
# storage probes) deliberately bypass the breaker so an OPEN breaker does not,
# e.g., block an observability query or shutdown cleanup; they still terminally
# reconstruct package ``BackendError`` instances. Lifecycle methods also cross
# the same non-counting privacy boundary, but never affect breaker state. Note
# ``ack``/``nack`` are NOT
# administrative on MQ backends (R34-C) and are in
# ``_QueueBackendProxy._HOT_PATH``; see its docstring.
#
# The proxies subclass the interface ABCs purely so ``isinstance(proxy,
# QueueBackend)`` etc. continue to hold — existing code (and the
# ConnectionManager's own ``isinstance`` check) relies on the interface type.


class _BackendProxyBase:
    """Common proxy machinery: bind interface methods to wrapped-or-forwarded callables.

    The proxy subclasses the interface ABC purely so ``isinstance(proxy,
    QueueBackend)`` etc. continue to hold. But because the ABCs define every
    interface method on the class, ``__getattr__`` (which fires only when normal
    lookup FAILS) would never forward non-hot-path methods — Python would
    resolve ``proxy.clear_queue`` to the ABC's abstract stub and silently
    no-op instead of delegating to the wrapped backend.

    To avoid that, the constructor binds EVERY interface method as an INSTANCE
    attribute (which shadows the class-level ABC stub):

    - hot-path methods → ``breaker.call``-wrapped bound method
    - protected administrative I/O methods → non-counting error-safe wrapper
    - lifecycle/other interface methods → backend's own bound method, unchanged

    Non-method attributes (``backend_type``, ``_backend`` internals) keep
    resolving via ``__getattr__`` → the wrapped backend, since they aren't on
    the class MRO as shadowing descriptors.
    """

    # Subclasses override: names wrapped under the breaker.
    _HOT_PATH: tuple[str, ...] = ()
    # Subclasses override: every other method the interface ABC declares, so we
    # bind them as forwarded instance attributes and bypass the ABC stub.
    _FORWARDED: tuple[str, ...] = ()
    # A strict subset of ``_FORWARDED`` whose methods perform backend I/O but
    # intentionally do not affect breaker state.  These need the same terminal
    # BackendError reconstruction as hot-path operations, without routing
    # through ``breaker.call``. Lifecycle methods use this boundary as well so
    # ordinary plugin failures cannot publish backend state.
    _PROTECTED_FORWARDED: tuple[str, ...] = ()
    # The generic helper remains a pure optional-attribute forwarder for
    # structural test/plugin subclasses. Concrete interface proxies override
    # this so an absent declared method cannot fall through to an ABC stub.
    _BIND_UNAVAILABLE_METHODS = False
    _NON_CALLABLE_FORWARDED: frozenset[str] = frozenset()

    def __init__(self, backend: Any, breaker: CircuitBreaker) -> None:
        # Use object.__setattr__ to avoid recursing through our own __setattr__.
        object.__setattr__(self, "_backend", backend)
        object.__setattr__(self, "_breaker", breaker)
        for method_name in self._HOT_PATH:
            try:
                bound = getattr(backend, method_name)
            except AttributeError:
                if self._BIND_UNAVAILABLE_METHODS:
                    # A structurally compatible concrete plugin may omit an
                    # optional method, or expose a property that raises
                    # AttributeError. Do not leave an ABC stub visible on the
                    # interface proxy: it could silently return ``None``.
                    object.__setattr__(
                        self, method_name, _unavailable_proxy_operation(method_name)
                    )
                continue
            except Exception:
                object.__setattr__(
                    self, method_name, _unavailable_proxy_operation(method_name)
                )
                continue
            object.__setattr__(
                self,
                method_name,
                _wrap_bound(breaker, backend, method_name, bound),
            )
        for method_name in self._FORWARDED:
            try:
                forwarded = getattr(backend, method_name)
            except AttributeError:
                if (
                    self._BIND_UNAVAILABLE_METHODS
                    and method_name not in self._NON_CALLABLE_FORWARDED
                ):
                    # See the hot-path branch above. A forwarded method must
                    # never fall through to an ABC default on an interface
                    # proxy after a plugin property reports itself unavailable.
                    object.__setattr__(
                        self, method_name, _unavailable_proxy_operation(method_name)
                    )
                continue
            except Exception:
                if method_name not in self._NON_CALLABLE_FORWARDED:
                    object.__setattr__(
                        self, method_name, _unavailable_proxy_operation(method_name)
                    )
                continue
            if method_name in self._PROTECTED_FORWARDED:
                forwarded = _wrap_forwarded_bound(backend, method_name, forwarded)
            object.__setattr__(self, method_name, forwarded)

    def __getattr__(self, name: str) -> Any:
        # Fires only for attributes NOT on the class MRO and NOT bound in __init__
        # — e.g. ``backend_type`` property, backend-specific attributes. Forwards
        # to the wrapped backend. Non-interface attributes have zero overhead on
        # the hot path because those are bound as instance attributes above.
        try:
            return getattr(self._backend, name)
        except Exception as error:  # noqa: BLE001 - terminal proxy boundary
            # Record failure without raising inside the handler: a replacement
            # raised from an ``except`` block would retain the plugin exception
            # as ``__context__``.  This also avoids Bandit B110's unsafe bare
            # ``except: pass`` pattern.
            del error
        unavailable = BackendError("Backend attribute is unavailable.")
        del name
        del self
        raise unavailable from None


class _ProtectedBoundOperation:
    """Call one captured backend operation without publishing its reference graph.

    A closure over a bound method keeps ``method.__self__`` in every escaped
    traceback.  That object can expose live endpoint and credential settings
    even when a breaker is already OPEN and never calls the backend.  This
    wrapper keeps only weak references, drops resolved locals before raising,
    and reconstructs typed public errors after ``breaker.call`` has unwound.
    Both package and ordinary third-party ``Exception`` failures are sanitized;
    process-control ``BaseException`` values remain untouched.
    """

    __slots__ = (
        "__name__",
        "_backend_ref",
        "_breaker",
        "_method_name",
        "_snapshot_ref",
    )

    def __init__(
        self,
        breaker: CircuitBreaker,
        backend: Any,
        method_name: str,
        func: Callable[..., Any],
    ) -> None:
        self._breaker = breaker
        backend_ref: Callable[[], Any]
        try:
            backend_ref = weakref.ref(backend)
        except TypeError:
            # A structurally compatible plugin object may omit weak-reference
            # support. The owning proxy already keeps it alive; retaining it in
            # this lookup closure is safe because call frames drop ``self``
            # before publishing a sanitized error.
            backend_ref = lambda: backend
        self._backend_ref = backend_ref
        self._method_name = method_name
        self.__name__ = _safe_callable_name(func, method_name)
        snapshot_ref: Callable[[], Callable[..., Any] | None] | None
        try:
            if getattr(func, "__self__", None) is not None:
                snapshot_ref = weakref.WeakMethod(func)
            else:
                snapshot_ref = weakref.ref(func)
        except Exception:
            # The production backends expose Python methods, which support weak
            # references.  A non-weakrefable plugin callable remains operational by
            # resolving it through the proxy's already-owned backend on each call.
            snapshot_ref = None
        self._snapshot_ref = snapshot_ref

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        backend = self._backend_ref()
        method_name = self._method_name
        method: Callable[..., Any] | None = None
        breaker = self._breaker
        caught_error: BackendError | None = None
        ordinary_failure: Exception | None = None
        unavailable = False
        try:
            method = self._snapshot_ref() if self._snapshot_ref is not None else None
            if method is None and backend is not None:
                method = getattr(backend, method_name)
            if method is None:
                unavailable = True
                raise BackendError("Backend operation is unavailable.")
            return breaker.call(method, *args, **kwargs)
        except _DurablePushRequired:
            # Preserve the exact internal policy signal while dropping all
            # operation arguments and resolved backend references from this
            # wrapper frame before re-raising it.
            del args
            del kwargs
            del backend
            del method
            del breaker
            del caught_error
            del ordinary_failure
            del unavailable
            del self
            raise
        except BackendError as error:
            caught_error = error
        except Exception as error:  # noqa: BLE001 - terminal proxy boundary
            ordinary_failure = error
        except BaseException:
            # Process-control exceptions are never converted or counted here.
            # Raising directly from this arm preserves identity without adding a
            # second local that points at the caller-controlled exception.
            del args
            del kwargs
            del backend
            del method
            del breaker
            del caught_error
            del ordinary_failure
            del unavailable
            del self
            raise

        if ordinary_failure is not None:
            sanitized_error: BackendError | NotImplementedError = (
                _sanitize_ordinary_failure(method_name, ordinary_failure)
            )
        elif unavailable:
            sanitized_error = BackendError("Backend operation is unavailable.")
        else:
            assert caught_error is not None
            if type(caught_error) is CircuitBreakerOpenError:
                sanitized_error = CircuitBreakerOpenError("backend-operation")
            else:
                sanitized_error = sanitize_backend_error(
                    caught_error,
                    message="Backend operation failed.",
                    safe_queue_operations=_SAFE_QUEUE_OPERATIONS,
                    safe_storage_operations=_SAFE_STORAGE_OPERATIONS,
                    fallback_queue_operation=_QUEUE_METHOD_OPERATIONS.get(method_name),
                    fallback_storage_operation=_STORAGE_METHOD_OPERATIONS.get(
                        method_name
                    ),
                )
        del args
        del kwargs
        del backend
        del method
        del breaker
        del caught_error
        del ordinary_failure
        del unavailable
        del self
        raise sanitized_error from None


def _wrap_bound(
    breaker: CircuitBreaker,
    backend: Any,
    method_name: str,
    func: Callable[..., Any],
) -> Callable[..., Any]:
    """Return a protected snapshot wrapper for one backend operation."""
    return _ProtectedBoundOperation(breaker, backend, method_name, func)


class _ProtectedForwardedOperation:
    """Forward a non-counting I/O operation without exposing backend state.

    Administrative probes and clear operations must continue to bypass a
    circuit breaker: their failures should not trip or reset traffic admission.
    They can still raise package ``BackendError`` instances, whose traceback can
    retain a bound backend, endpoint, queue name, or storage key.  This wrapper
    reconstructs typed errors after the backend frame unwinds for both package
    errors and ordinary third-party ``Exception`` failures. Lifecycle forwards
    use this wrapper too; ordinary plugin failures cannot publish backend state.
    """

    __slots__ = (
        "__name__",
        "_backend_ref",
        "_method_name",
        "_snapshot_ref",
    )

    def __init__(
        self,
        backend: Any,
        method_name: str,
        func: Callable[..., Any],
    ) -> None:
        backend_ref: Callable[[], Any]
        try:
            backend_ref = weakref.ref(backend)
        except TypeError:
            # See _ProtectedBoundOperation: the proxy owns this backend already,
            # so a strong lookup fallback does not add an escaped error graph.
            backend_ref = lambda: backend
        self._backend_ref = backend_ref
        self._method_name = method_name
        self.__name__ = _safe_callable_name(func, method_name)
        snapshot_ref: Callable[[], Callable[..., Any] | None] | None
        try:
            if getattr(func, "__self__", None) is not None:
                snapshot_ref = weakref.WeakMethod(func)
            else:
                snapshot_ref = weakref.ref(func)
        except Exception:
            # Plugin callables need not support weak references.  The owning proxy
            # already retains its backend, so resolve such a callable afresh only at
            # call time rather than retaining it in an escaped traceback frame.
            snapshot_ref = None
        self._snapshot_ref = snapshot_ref

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        backend = self._backend_ref()
        method_name = self._method_name
        method: Callable[..., Any] | None = None
        caught_error: BackendError | None = None
        ordinary_failure: Exception | None = None
        unavailable = False
        try:
            method = self._snapshot_ref() if self._snapshot_ref is not None else None
            if method is None and backend is not None:
                method = getattr(backend, method_name)
            if method is None:
                unavailable = True
                raise BackendError("Backend operation is unavailable.")
            return method(*args, **kwargs)
        except _DurablePushRequired:
            # Preserve the exact internal policy signal without retaining the
            # operation arguments or resolved backend in this wrapper frame.
            del args
            del kwargs
            del backend
            del method
            del caught_error
            del ordinary_failure
            del unavailable
            del self
            raise
        except BackendError as error:
            caught_error = error
        except Exception as error:  # noqa: BLE001 - terminal proxy boundary
            ordinary_failure = error
        except BaseException:
            # Process-control exceptions retain their exact identity and do not
            # change breaker state or cross the ordinary error sanitizer.
            del args
            del kwargs
            del backend
            del method
            del caught_error
            del ordinary_failure
            del unavailable
            del self
            raise

        if ordinary_failure is not None:
            sanitized_error: BackendError | NotImplementedError = (
                _sanitize_ordinary_failure(method_name, ordinary_failure)
            )
        elif unavailable:
            sanitized_error = BackendError("Backend operation is unavailable.")
        else:
            assert caught_error is not None
            queue_operation = _QUEUE_METHOD_OPERATIONS.get(method_name)
            storage_operation = _STORAGE_METHOD_OPERATIONS.get(method_name)
            safe_queue_operations = (
                (queue_operation,) if queue_operation is not None else ()
            )
            safe_storage_operations = (
                (storage_operation,) if storage_operation is not None else ()
            )
            sanitized_error = sanitize_backend_error(
                caught_error,
                message="Backend operation failed.",
                safe_queue_operations=safe_queue_operations,
                safe_storage_operations=safe_storage_operations,
                fallback_queue_operation=queue_operation,
                fallback_storage_operation=storage_operation,
            )
            del queue_operation
            del storage_operation
            del safe_queue_operations
            del safe_storage_operations
        del args
        del kwargs
        del backend
        del method
        del caught_error
        del ordinary_failure
        del unavailable
        del self
        raise sanitized_error from None


def _wrap_forwarded_bound(
    backend: Any,
    method_name: str,
    func: Callable[..., Any],
) -> Callable[..., Any]:
    """Return a non-counting protected wrapper for one forwarded I/O operation."""
    return _ProtectedForwardedOperation(backend, method_name, func)


class _QueueBackendProxy(_BackendProxyBase, QueueBackend):
    """Wrap a :class:`QueueBackend`'s hot-path ops under a breaker.

    ``queue_len`` is deliberately NOT in the hot path: it is an admin /
    observability probe (stats queries, ``has_pending_requests`` health checks).
    A transient failure in the length query (e.g. a momentary ``CLUSTER DOWN``
    during a stats scrape) must not cascade into a full traffic shutdown by
    tripping the breaker. Traffic-bearing ops (``push``/``pop``/
    ``pop_with_ack``) are breaker-wrapped; ``queue_len`` uses a non-counting
    protected forward, so its package errors cannot expose backend state.

    ``pop_with_ack`` (2026-07-10 fix) must be in the hot path so that (a) a
    broker degradation on the MQ ack-pop path trips the breaker, and (b) the
    proxy dispatches to the backend's ``pop_with_ack`` *override* (the
    per-message token path) rather than the ``QueueBackend`` ABC default. Without
    this the override is shadowed by the ABC default ``pop_with_ack → (self.pop,
    None)`` and MQ tokens silently become ``None`` under
    ``SCRAPY_CIRCUIT_BREAKER_ENABLED``.

    ``ack``/``nack`` (R34-C) are in the hot path for the same reason
    ``pop_with_ack`` is: on the 5 MQ backends they are real network ops
    (``consumer.commit`` / ``basic_ack`` / ``delete_message`` / broker ack) that
    raise ``QueueError`` (a ``BackendError``). The 2026-07-10 rationale applies
    identically — an ack-path-only broker degradation (e.g. a Kafka
    group-coordinator partitioned while partition leaders keep serving push) must
    trip the breaker, and once OPEN, ack must fail fast with
    ``CircuitBreakerOpenError`` instead of blocking on the broker commit
    timeout. Atomic-pop backends (Redis/MongoDB/ES) inherit the ABC no-op ack, so
    wrapping them is a no-op for breaker state. ``CircuitBreakerOpenError``
    subclasses ``BackendError``, so the scheduler's existing
    ``(QueueError, BackendError)`` ack-error handling covers the fail-fast path.
    """

    _BIND_UNAVAILABLE_METHODS = True
    _NON_CALLABLE_FORWARDED = frozenset({"requires_ack", "supports_concurrent_ack"})
    _HOT_PATH = ("push", "_push_with_durability", "pop", "pop_with_ack", "ack", "nack")
    _FORWARDED = (
        "requires_ack",
        "supports_concurrent_ack",
        "queue_len",
        "clear_queue",
        "connect",
        "disconnect",
        "is_connected",
        "ping",
    )
    _PROTECTED_FORWARDED = (
        "queue_len",
        "clear_queue",
        "connect",
        "disconnect",
        "is_connected",
        "ping",
    )


class _SetBackendProxy(_BackendProxyBase, SetBackend):
    """Wrap a :class:`SetBackend`'s hot-path ops under a breaker."""

    _BIND_UNAVAILABLE_METHODS = True
    _HOT_PATH = ("add", "contains", "remove")
    _FORWARDED = (
        "set_len",
        "clear_set",
        "connect",
        "disconnect",
        "is_connected",
        "ping",
    )
    _PROTECTED_FORWARDED = (
        "set_len",
        "clear_set",
        "connect",
        "disconnect",
        "is_connected",
        "ping",
    )


class _StorageBackendProxy(_BackendProxyBase, StorageBackend):
    """Wrap a :class:`StorageBackend`'s hot-path ops under a breaker."""

    _BIND_UNAVAILABLE_METHODS = True
    _HOT_PATH = ("store", "retrieve", "delete")
    _FORWARDED = (
        "exists",
        "ttl",
        "list_storage_keys",
        "clear_storage",
        "connect",
        "disconnect",
        "is_connected",
        "ping",
    )
    _PROTECTED_FORWARDED = (
        "exists",
        "ttl",
        "list_storage_keys",
        "clear_storage",
        "connect",
        "disconnect",
        "is_connected",
        "ping",
    )


# The proxies are pure forwarders: hot-path methods are installed on each
# instance in ``__init__`` (breaker-wrapped), and every other attribute is
# forwarded to the wrapped backend via ``__getattr__``. ABCMeta, however,
# checks ``__abstractmethods__`` at *class* creation time — before any instance
# exists — and would refuse to instantiate the proxy because the class body
# doesn't define ``push``/``pop``/``add``/``store``/etc. as concrete methods.
#
# Clearing ``__abstractmethods__`` is the standard escape hatch for proxies and
# decorators that forward dynamically (see e.g. ``weakref.proxy`` /
# ``functools.update_wrapper`` patterns). The proxies satisfy the interface
# contract at runtime — ``isinstance(proxy, QueueBackend)`` returns True and
# every abstract method resolves to a concrete callable via the wrapped backend
# — so this does not weaken the type contract, it only satisfies ABCMeta's
# static, class-body-only check.
for _proxy_cls in (_QueueBackendProxy, _SetBackendProxy, _StorageBackendProxy):
    _proxy_cls.__abstractmethods__ = frozenset()


def wrap_queue_backend(backend: QueueBackend, breaker: CircuitBreaker) -> QueueBackend:
    """Wrap queue traffic operations under ``breaker``.

    ``queue_len`` is a non-counting protected forward: it is an admin /
    observability probe, and a transient stats-query failure must not cascade
    into a full traffic shutdown by tripping the breaker. ``clear_queue`` uses
    the same package-error privacy boundary. Lifecycle methods use that
    non-counting boundary as well. ``push``, ``_push_with_durability``,
    ``pop``, ``pop_with_ack``, ``ack``, and ``nack`` are breaker-wrapped: MQ
    implementations perform broker I/O for all of them, so their failures must
    trip the breaker and fail fast while it is OPEN. Atomic-pop backends inherit
    no-op ack/nack methods, for which wrapping has no observable breaker effect.
    """
    return _QueueBackendProxy(backend, breaker)  # type: ignore[abstract]


def wrap_set_backend(backend: SetBackend, breaker: CircuitBreaker) -> SetBackend:
    """Wrap ``backend``'s add/contains/remove under ``breaker``."""
    return _SetBackendProxy(backend, breaker)  # type: ignore[abstract]


def wrap_storage_backend(
    backend: StorageBackend, breaker: CircuitBreaker
) -> StorageBackend:
    """Wrap ``backend``'s store/retrieve/delete under ``breaker``."""
    return _StorageBackendProxy(backend, breaker)  # type: ignore[abstract]
