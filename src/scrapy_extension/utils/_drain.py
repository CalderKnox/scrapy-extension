"""Shared lifecycle-drain helpers for operation-accounted components.

P2-3 (R144): the queue close wait and the dupefilter quiescence wait drained
in-flight operations without a deadline — a hung backend call would wedge
close/clear forever. Both now use the drain shape audited as correct in
``backends/_generation.py``: control exceptions arriving during the wait are
remembered (never trapped — the authoritative drain completes, then the exact
signal is re-raised with its traceback scrubbed), and the wait itself is
bounded by an explicit deadline that escalates loudly to
:class:`BackendOperationTimeout`.
"""

from __future__ import annotations

import math
import time
from collections.abc import Callable
from threading import TIMEOUT_MAX, Condition
from typing import Any, cast

from scrapy_extension.exceptions import BackendOperationTimeout

__all__ = ["bounded_drain_wait"]

_CONTROL_FIELDS = (
    ("__traceback__", None),
    ("__cause__", None),
    ("__context__", None),
    ("__suppress_context__", True),
)


def _scrub_control_error(error: BaseException) -> None:
    """Remove the wait/lease traceback graph from a recorded control signal.

    The four BaseException descriptors are invoked directly so a hostile
    ``__setattr__`` on a signal subclass cannot replace the authoritative
    control exception with another failure.
    """
    namespace = BaseException.__dict__
    for name, value in _CONTROL_FIELDS:
        try:
            cast("Any", namespace[name]).__set__(error, value)
        except BaseException:
            pass


def _add_static_note(error: BaseException, note: str) -> None:
    """Attach a package-authored note without dispatching a hostile override."""
    try:
        state = object.__getattribute__(error, "__dict__")
    except BaseException:
        return
    if type(state) is not dict:
        return
    notes = state.get("__notes__")
    if type(notes) is list and all(type(entry) is str for entry in notes):
        notes.append(note)
    elif notes is None:
        state["__notes__"] = [note]


def _validated_timeout(timeout_s: object) -> float:
    """Return a finite float budget without allowing non-finite wait loops."""
    if type(timeout_s) not in (int, float):
        raise ValueError("timeout_s must be a finite number.")
    try:
        budget = float(cast("int | float", timeout_s))
    except OverflowError:
        raise ValueError("timeout_s must be a finite number.") from None
    if not math.isfinite(budget):
        raise ValueError("timeout_s must be a finite number.")
    return budget


def bounded_drain_wait(
    condition: Condition,
    busy: Callable[[], bool],
    *,
    timeout_s: float,
    operation: str,
) -> None:
    """Wait under a held ``condition`` until ``busy()`` clears or the deadline.

    The caller must hold the condition's lock; this helper never releases it
    on return or raise (``Condition.wait`` re-acquires before propagating).
    ``busy`` is re-evaluated under the lock after every wake.

    Process-control exceptions (such as KeyboardInterrupt / SystemExit /
    GeneratorExit) raised inside ``Condition.wait`` are recorded and the drain
    continues — a signal never aborts an authoritative teardown — and the first
    recorded signal is re-raised, traceback scrubbed, once the drain completes.
    Ordinary exceptions are not control signals and propagate unchanged (or,
    if a control signal is already pending, never displace it). If the
    deadline passes while a control signal is pending, the signal still wins
    (with a static note recording the expired drain) so an operator interrupt
    is never downgraded to a retryable timeout; without a pending signal the
    deadline escalates to :class:`BackendOperationTimeout`.

    Args:
        condition: The guarding condition (the caller holds its lock).
        busy: Predicate evaluated under the lock; ``True`` means still
            draining.
        timeout_s: Finite wall-clock budget for the whole wait.
        operation: Static operation tag for the timeout error.
    """
    budget = _validated_timeout(timeout_s)
    deadline = time.monotonic() + budget
    control_error: BaseException | None = None
    secondary_failure = False
    while busy():
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            if control_error is not None:
                _scrub_control_error(control_error)
                _add_static_note(
                    control_error,
                    "Lifecycle drain deadline expired before the wait completed.",
                )
                if secondary_failure:
                    _add_static_note(
                        control_error,
                        "Lifecycle drain wait also raised an ordinary failure.",
                    )
                raise control_error
            raise BackendOperationTimeout(operation, budget)
        try:
            condition.wait(min(remaining, TIMEOUT_MAX))
        except BaseException as error:
            if issubclass(type(error), Exception):
                # Only control-flow BaseExceptions are deferred. An ordinary
                # failure (for example a misuse RuntimeError from a custom
                # Condition) must surface instead of spinning until the
                # deadline and being misreported as a backend timeout.
                if control_error is None:
                    raise
                # A pending operator interrupt is authoritative and must not
                # be replaced by a secondary wait failure. Record the fact once
                # rather than growing notes on every retry.
                secondary_failure = True
                continue
            # Recorded, never trapped: the drain continues and the exact
            # signal is re-raised below once it completes.
            if control_error is None:
                control_error = error
    if control_error is not None:
        # The signal's traceback would otherwise retain this frame (and the
        # caller's locked state graph). Mirror the generation-gate scrub.
        _scrub_control_error(control_error)
        if secondary_failure:
            _add_static_note(
                control_error,
                "Lifecycle drain wait also raised an ordinary failure.",
            )
        raise control_error
