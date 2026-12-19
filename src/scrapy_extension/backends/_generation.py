"""Generation-scoped admission and draining for opaque backend clients.

A connection generation is an ownership boundary, not just an integer.  The
record captured while admission is locked is retained by every admitted
operation until its SDK call has returned.  Retirement first stops admission,
then waits for those exact records to drain; only the detached record may be
closed afterwards.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Generator
from contextlib import contextmanager
from dataclasses import dataclass, field
from threading import Condition, get_ident
from typing import Generic, TypeVar

from scrapy_extension.exceptions.base import _looks_sensitive_text

_T = TypeVar("_T")

_LOGGER = logging.getLogger(__name__)


def _scrub_exception(error: BaseException) -> None:
    """Drop traceback/context links that would retain gate or SDK state."""
    try:
        error.__traceback__ = None
        error.__cause__ = None
        error.__context__ = None
        error.__suppress_context__ = True
    except BaseException:
        # A hostile exception subclass cannot make cleanup fail.
        pass


class GenerationUnavailable(RuntimeError):
    """The current generation cannot admit a new operation."""

    def __init__(self, operation: str, queue_name: str | None = None) -> None:
        safe_operation = (
            operation
            if type(operation) is str and not _looks_sensitive_text(operation)
            else "backend-operation"
        )
        safe_queue_name = (
            queue_name
            if type(queue_name) is str and not _looks_sensitive_text(queue_name)
            else (None if queue_name is None else "<redacted>")
        )
        self.operation = safe_operation
        self.queue_name = safe_queue_name
        super().__init__(safe_operation)


@dataclass(slots=True, eq=False)
class GenerationRecord(Generic[_T]):
    """One atomically published generation and its immutable operation value."""

    generation: int
    key: object
    value: _T
    accepting: bool = True
    active_leases: int = 0
    active_threads: dict[int, int] | None = None
    deferred_finalizers: list[Callable[[], None]] = field(default_factory=list)
    finalizer_registered: bool = False
    # Threads currently executing this record's finalizer. ``drain()`` waits for
    # another thread's in-progress close so a returning teardown caller never
    # observes detached handles that are still being closed.
    finalizing_threads: dict[int, int] = field(default_factory=dict)
    finalization_errors: list[BaseException] = field(default_factory=list)

    def __eq__(self, other: object) -> bool:
        # Records fence generations by identity; never dispatch a hostile
        # operand's reflected equality hook.
        return self is other

    def __hash__(self) -> int:
        return object.__hash__(self)


class GenerationLeaseGate(Generic[_T]):
    """Publish, lease, retire, and drain one backend-client generation.

    The gate deliberately knows nothing about a driver or an error policy.  It
    never closes ``value`` and never times out an authoritative lease.  A caller
    may stop waiting for its own view, but the lease remains active until the
    operation's ``finally`` block releases it.
    """

    def __init__(self) -> None:
        self.condition: Condition = Condition()
        self._next_generation = 0
        self._current: GenerationRecord[_T] | None = None

    @property
    def current(self) -> GenerationRecord[_T] | None:
        """Return the current record for diagnostics (not admission)."""
        with self.condition:
            return self._current

    def publish(self, value: _T) -> GenerationRecord[_T]:
        """Atomically publish a fresh accepting generation."""
        failure: BaseException | None = None
        result: GenerationRecord[_T] | None = None
        record: GenerationRecord[_T] | None = None
        previous_current: GenerationRecord[_T] | None = None
        previous_generation = 0
        mutated = False
        try:
            with self.condition:
                current = self._current
                if current is not None and current.accepting:
                    result = current
                else:
                    previous_current = current
                    previous_generation = self._next_generation
                    new_record = GenerationRecord(
                        generation=previous_generation + 1,
                        key=object(),
                        value=value,
                    )
                    record = new_record
                    mutated = True
                    self._next_generation = new_record.generation
                    self._current = new_record
                    result = new_record
                    self.condition.notify_all()
        except BaseException as error:
            failure = error
        else:
            assert result is not None
            return result
        if mutated:
            # A failed publication must not leave an accepting record the
            # caller never received (or a spent generation number).
            _rollback_failure = self._rollback_publish(
                record, previous_current, previous_generation
            )
            del _rollback_failure
        assert failure is not None
        raise failure

    def _rollback_publish(
        self,
        record: GenerationRecord[_T] | None,
        previous_current: GenerationRecord[_T] | None,
        previous_generation: int,
    ) -> BaseException | None:
        failure: BaseException | None = None
        for _attempt in range(2):
            try:
                with self.condition:
                    if record is not None and self._current is record:
                        self._current = previous_current
                        self._next_generation = previous_generation
                    elif (
                        self._current is previous_current
                        and self._next_generation == previous_generation + 1
                    ):
                        self._next_generation = previous_generation
                    self.condition.notify_all()
                return failure
            except BaseException as error:
                if failure is None:
                    failure = error
        return failure

    def retire(self) -> GenerationRecord[_T] | None:
        """Stop admission and detach the current record at one linearization point."""
        failure: BaseException | None = None
        record: GenerationRecord[_T] | None = None
        previous_accepting = True
        mutated = False
        result: GenerationRecord[_T] | None = None
        try:
            with self.condition:
                record = self._current
                if record is not None:
                    previous_accepting = record.accepting
                    mutated = True
                    record.accepting = False
                    self._current = None
                    self.condition.notify_all()
                result = record
        except BaseException as error:
            failure = error
        else:
            return result
        if mutated and record is not None:
            # The caller did not receive the retired record; restore it so a
            # retry can still own and close its handles.
            _rollback_failure = self._rollback_retire(record, previous_accepting)
            del _rollback_failure
        assert failure is not None
        raise failure

    def _rollback_retire(
        self, record: GenerationRecord[_T], previous_accepting: bool
    ) -> BaseException | None:
        failure: BaseException | None = None
        for _attempt in range(2):
            try:
                with self.condition:
                    if self._current is record:
                        record.accepting = previous_accepting
                    elif self._current is None and record.accepting is False:
                        record.accepting = previous_accepting
                        self._current = record
                    self.condition.notify_all()
                return failure
            except BaseException as error:
                if failure is None:
                    failure = error
        return failure

    def _run_finalizer(
        self, record: GenerationRecord[_T], finalizer: Callable[[], None]
    ) -> None:
        """Run deferred retirement cleanup without masking the SDK operation."""
        try:
            try:
                finalizer()
            except BaseException as error:
                self._handle_finalizer_error(record, error)
        except BaseException:
            # Cleanup is at-most-once and must not replace the outer signal.
            pass

    def _handle_finalizer_error(
        self, record: GenerationRecord[_T], error: BaseException
    ) -> None:
        _scrub_exception(error)
        self._record_finalization_error(record, error)
        # ``finalization_errors`` has no reader on any teardown path; a
        # deferred close failure previously vanished with the record. Emit
        # one static diagnostic (the error object itself stays off the log
        # — driver close messages are not redaction-reviewed) outside the
        # gate lock so an application handler cannot stall teardown.
        try:
            _LOGGER.error(
                "Deferred backend client close failed on generation %d; "
                "the retired handle may remain open.",
                record.generation,
            )
        except BaseException:
            pass

    def _record_finalization_error(
        self, record: GenerationRecord[_T], error: BaseException
    ) -> None:
        condition = self.condition
        for _attempt in range(2):
            acquired = False
            try:
                condition.__enter__()
                acquired = True
            except BaseException:
                acquired = False
            if not acquired:
                continue
            recorded = False
            try:
                errors = record.finalization_errors
                if any(item is error for item in errors):
                    recorded = True
                else:
                    errors.append(error)
                    recorded = True
            except BaseException:
                try:
                    recorded = any(item is error for item in record.finalization_errors)
                except BaseException:
                    recorded = False
            try:
                condition.__exit__(None, None, None)
            except BaseException:
                pass
            if recorded:
                return

    def _run_finalizers(
        self,
        record: GenerationRecord[_T],
        finalizers: list[Callable[[], None]],
    ) -> BaseException | None:
        failure: BaseException | None = None
        index = 0
        while index < len(finalizers):
            try:
                self._run_finalizer(record, finalizers[index])
            except BaseException as error:
                if failure is None:
                    failure = error
            index += 1
        return failure

    def _restore_finalizing(
        self,
        record: GenerationRecord[_T],
        thread_id: int,
        previous: int,
    ) -> BaseException | None:
        failure: BaseException | None = None
        for _attempt in range(2):
            try:
                with self.condition:
                    if previous:
                        record.finalizing_threads[thread_id] = previous
                    else:
                        record.finalizing_threads.pop(thread_id, None)
                    self.condition.notify_all()
                return failure
            except BaseException as error:
                if failure is None:
                    failure = error
        return failure

    def _admit_locked(self, record: GenerationRecord[_T], thread_id: int) -> None:
        """Publish one lease increment under the held condition lock."""
        threads = record.active_threads
        previous_active = record.active_leases
        threads_was_none = threads is None
        previous_count = 0 if threads is None else threads.get(thread_id, 0)
        try:
            record.active_leases = previous_active + 1
            if record.active_threads is None:
                record.active_threads = {}
            record.active_threads[thread_id] = previous_count + 1
        except BaseException as error:
            # Roll back to the exact pre-admission state while the lock is
            # still held; a bounded retry survives a second interrupt.
            for _attempt in range(2):
                try:
                    record.active_leases = previous_active
                    if threads_was_none:
                        record.active_threads = None
                    elif record.active_threads is None:
                        record.active_threads = {}
                        if previous_count:
                            record.active_threads[thread_id] = previous_count
                    elif previous_count:
                        record.active_threads[thread_id] = previous_count
                    else:
                        record.active_threads.pop(thread_id, None)
                    self.condition.notify_all()
                    break
                except BaseException:
                    pass
            raise error

    def _release_lease(
        self, record: GenerationRecord[_T], owner_thread_id: int
    ) -> None:
        """Release one lease and run deferred finalizers outside the lock."""
        condition = self.condition
        current_thread_id = get_ident()
        failure: BaseException | None = None
        acquired = False
        for _attempt in range(2):
            try:
                condition.__enter__()
                acquired = True
                break
            except BaseException as error:
                if failure is None:
                    failure = error
        if not acquired:
            assert failure is not None
            raise failure

        state_snapshot: tuple[int, int, bool] | None = None
        finalizers: list[Callable[[], None]] = []
        finalizing_previous: int | None = None
        finalizing_marked = False
        update_failure: BaseException | None = None
        for _attempt in range(2):
            try:
                if state_snapshot is None:
                    threads = record.active_threads
                    state_snapshot = (
                        record.active_leases,
                        0 if threads is None else threads.get(owner_thread_id, 0),
                        threads is None,
                    )
                previous_active, previous_count, threads_was_none = state_snapshot
                target_active = max(0, previous_active - 1)
                target_count = max(0, previous_count - 1)
                record.active_leases = target_active
                if threads_was_none:
                    if record.active_threads is not None:
                        record.active_threads.pop(owner_thread_id, None)
                elif record.active_threads is None:
                    record.active_threads = (
                        {owner_thread_id: target_count} if target_count else {}
                    )
                elif target_count:
                    record.active_threads[owner_thread_id] = target_count
                else:
                    record.active_threads.pop(owner_thread_id, None)
                if target_active == 0:
                    if record.deferred_finalizers:
                        finalizers = record.deferred_finalizers
                        record.deferred_finalizers = []
                    if finalizers:
                        if finalizing_previous is None:
                            finalizing_previous = record.finalizing_threads.get(
                                current_thread_id, 0
                            )
                        previous_finalizations = finalizing_previous
                        if previous_finalizations is None:
                            previous_finalizations = 0
                        record.finalizing_threads[current_thread_id] = (
                            previous_finalizations + 1
                        )
                        finalizing_marked = True
                condition.notify_all()
                break
            except BaseException as error:
                if update_failure is None:
                    update_failure = error
        exit_failure: BaseException | None = None
        try:
            condition.__exit__(None, None, None)
        except BaseException as error:
            exit_failure = error
        if failure is None:
            failure = update_failure
        if failure is None:
            failure = exit_failure
        if finalizers:
            finalizer_failure: BaseException | None
            try:
                finalizer_failure = self._run_finalizers(record, finalizers)
            except BaseException as error:
                finalizer_failure = error
            if failure is None:
                failure = finalizer_failure
        if finalizing_marked and finalizing_previous is not None:
            cleanup_failure = self._restore_finalizing(
                record, current_thread_id, finalizing_previous
            )
            if failure is None:
                failure = cleanup_failure
        if failure is not None:
            raise failure

    @contextmanager
    def lease(
        self,
        operation: str,
        *,
        queue_name: str | None = None,
    ) -> Generator[GenerationRecord[_T], None, None]:
        """Admit one operation and hold its generation until it completes."""
        condition = self.condition
        owner_thread_id = get_ident()
        record: GenerationRecord[_T] | None = None
        admitted = False
        body_failure: BaseException | None = None
        exit_failure: BaseException | None = None
        condition.__enter__()
        try:
            record = self._current
            if record is None or not record.accepting:
                raise GenerationUnavailable(operation, queue_name)
            self._admit_locked(record, owner_thread_id)
            admitted = True
        except BaseException as error:
            body_failure = error
        try:
            condition.__exit__(
                type(body_failure) if body_failure is not None else None,
                body_failure,
                body_failure.__traceback__ if body_failure is not None else None,
            )
        except BaseException as error:
            exit_failure = error
        if admitted and (body_failure is not None or exit_failure is not None):
            admission_failure = (
                body_failure if body_failure is not None else exit_failure
            )
            assert admission_failure is not None
            try:
                self._release_lease(record, owner_thread_id)  # type: ignore[arg-type]
            except BaseException:
                pass
            del operation, queue_name
            raise admission_failure
        if not admitted:
            failure = body_failure if body_failure is not None else exit_failure
            if failure is None:
                failure = GenerationUnavailable(operation, queue_name)
            del operation, queue_name
            raise failure
        assert record is not None
        # Keep caller-controlled metadata out of the suspended generator frame.
        del operation, queue_name
        body_error: BaseException | None = None
        try:
            yield record
        except BaseException as error:
            body_error = error
            raise
        finally:
            try:
                self._release_lease(record, owner_thread_id)
            except BaseException:
                # Never replace the SDK operation's own failure with a
                # teardown interruption.
                if body_error is None:
                    raise

    def drain(
        self,
        record: GenerationRecord[_T] | None,
        finalizer: Callable[[], None] | None = None,
    ) -> BaseException | None:
        """Wait for one retired record, preserving a control exception.

        ``KeyboardInterrupt``/``SystemExit`` do not release an operation lease.
        They are remembered, the authoritative drain still completes, and the
        caller can re-raise the exact signal after detached handles are closed.
        Ordinary ``Exception`` failures from the wait propagate unchanged.
        """
        if record is None:
            if finalizer is not None:
                finalizer()
            return None
        condition = self.condition
        current_thread_id = get_ident()
        control_error: BaseException | None = None
        raise_failure: BaseException | None = None
        enter_failure: BaseException | None = None
        wait_abort: BaseException | None = None
        body_failure: BaseException | None = None
        exit_failure: BaseException | None = None
        registration_failure: BaseException | None = None
        run_now = False
        registered_here = False
        queued = False
        finalizing_previous: int | None = None
        finalizing_marked = False
        acquired = False
        for _attempt in range(2):
            try:
                condition.__enter__()
                acquired = True
                break
            except BaseException as error:
                if enter_failure is None:
                    enter_failure = error
        if not acquired:
            assert enter_failure is not None
            raise enter_failure
        try:
            # A driver callback can synchronously call disconnect() from the same
            # thread that owns the SDK lease. Waiting for that lease would deadlock,
            # but closing here would invalidate the handle mid-callback. Register
            # cleanup on the record instead; the last lease release runs it after
            # the outer SDK operation has returned. Other owners remain authoritative
            # and are always drained before the handle is closed.
            owned_by_caller = (
                0
                if record.active_threads is None
                else record.active_threads.get(current_thread_id, 0)
            )
            while record.active_leases > owned_by_caller or any(
                thread_id != current_thread_id and count > 0
                for thread_id, count in record.finalizing_threads.items()
            ):
                try:
                    condition.wait()
                except BaseException as error:
                    if issubclass(type(error), Exception):
                        wait_abort = error
                        break
                    if control_error is None:
                        control_error = error
            if wait_abort is None:
                for _attempt in range(2):
                    try:
                        if finalizer is not None and not record.finalizer_registered:
                            registered_here = True
                            record.finalizer_registered = True
                        if registered_here:
                            if record.active_leases == 0:
                                if not run_now:
                                    if finalizing_previous is None:
                                        finalizing_previous = (
                                            record.finalizing_threads.get(
                                                current_thread_id, 0
                                            )
                                        )
                                    previous_finalizations = finalizing_previous
                                    if previous_finalizations is None:
                                        previous_finalizations = 0
                                    record.finalizing_threads[current_thread_id] = (
                                        previous_finalizations + 1
                                    )
                                    finalizing_marked = True
                                    run_now = True
                            elif not queued and finalizer is not None:
                                if (
                                    record.deferred_finalizers
                                    and record.deferred_finalizers[-1] is finalizer
                                ):
                                    queued = True
                                else:
                                    record.deferred_finalizers.append(finalizer)
                                    queued = True
                        break
                    except BaseException as error:
                        if registration_failure is None:
                            registration_failure = error
        except BaseException as error:
            body_failure = error
        try:
            condition.__exit__(
                type(body_failure) if body_failure is not None else None,
                body_failure,
                body_failure.__traceback__ if body_failure is not None else None,
            )
        except BaseException as error:
            exit_failure = error
        for candidate in (
            enter_failure,
            wait_abort,
            body_failure,
            registration_failure,
            exit_failure,
        ):
            if candidate is not None and raise_failure is None:
                raise_failure = candidate
        if run_now and finalizer is not None:
            try:
                self._run_finalizer(record, finalizer)
            except BaseException as error:
                if raise_failure is None:
                    raise_failure = error
        if finalizing_marked and finalizing_previous is not None:
            cleanup_failure = self._restore_finalizing(
                record, current_thread_id, finalizing_previous
            )
            if cleanup_failure is not None and raise_failure is None:
                raise_failure = cleanup_failure
        if raise_failure is not None:
            raise raise_failure
        if control_error is not None:
            _scrub_exception(control_error)
        return control_error


__all__ = [
    "GenerationLeaseGate",
    "GenerationRecord",
    "GenerationUnavailable",
]
