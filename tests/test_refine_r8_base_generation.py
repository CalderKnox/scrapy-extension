"""Round-8 refinement tests for backend base contracts and generation gate.

Covers exact-type validation, hostile-object comparisons/hashes, diagnostic
redaction, durability defaults, interrupt-safe lease accounting, publish/retire
rollback, and stale-generation fencing.
"""

from __future__ import annotations

import hashlib
from dataclasses import FrozenInstanceError
from enum import Enum
from threading import Condition, Event, Thread, get_ident
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from scrapy_extension.backends._generation import (
    GenerationLeaseGate,
    GenerationRecord,
    GenerationUnavailable,
)
from scrapy_extension.backends.base import (
    Backend,
    QueueBackend,
    SetBackend,
    StorageBackend,
    _DurablePushRequired,
    _get_mode_text,
    _hash_item,
    _QueuePushReceipt,
    _safe_diagnostic_value,
    _validate_ttl,
)
from tests._package_frames import is_package_frame

_MARKER = "round8-secret-marker"


# ---------------------------------------------------------------------------
# Hostile objects and fault-injecting conditions
# ---------------------------------------------------------------------------


class _Hostile:
    """Object whose common hooks raise a marker-bearing exception."""

    @property
    def __class__(self) -> type[object]:  # type: ignore[override]
        raise RuntimeError(_MARKER)

    def __eq__(self, other: object) -> bool:
        del other
        raise RuntimeError(_MARKER)

    def __hash__(self) -> int:
        raise RuntimeError(_MARKER)

    def __repr__(self) -> str:
        raise RuntimeError(_MARKER)

    def __str__(self) -> str:
        raise RuntimeError(_MARKER)

    def __bool__(self) -> bool:
        raise RuntimeError(_MARKER)


class _HostileInt(int):
    called = False

    def __le__(self, other: object) -> bool:  # type: ignore[override]
        del other
        type(self).called = True
        raise RuntimeError(_MARKER)

    def __bool__(self) -> bool:
        type(self).called = True
        raise RuntimeError(_MARKER)


class _FaultyCondition(Condition):
    """Condition proxy with one-shot enter/exit/notify control interruptions."""

    def __init__(self, *, enter: int = 0, exit: int = 0, notify: int = 0) -> None:
        super().__init__()
        self.enter_failures = enter
        self.exit_failures = exit
        self.notify_failures = notify
        self.enters = 0
        self.exits = 0

    def __enter__(self) -> Any:
        self.enters += 1
        if self.enter_failures:
            self.enter_failures -= 1
            raise KeyboardInterrupt("condition enter interrupted")
        return super().__enter__()

    def __exit__(self, *args: object) -> bool | None:
        result = super().__exit__(*args)
        self.exits += 1
        if self.exit_failures:
            self.exit_failures -= 1
            raise KeyboardInterrupt("condition exit interrupted")
        return result

    def notify_all(self) -> None:
        if self.notify_failures:
            self.notify_failures -= 1
            raise KeyboardInterrupt("condition notify interrupted")
        return super().notify_all()


def _package_frames_with_marker(error: BaseException, marker: str) -> list[str]:
    leaked: list[str] = []
    trace = error.__traceback__
    while trace is not None:
        frame = trace.tb_frame
        if is_package_frame(frame.f_code.co_filename):
            if marker in repr(frame.f_locals):
                leaked.append(frame.f_code.co_name)
        trace = trace.tb_next
    return leaked


# ---------------------------------------------------------------------------
# base.py exact-type validation, redaction, equality/hash
# ---------------------------------------------------------------------------


def test_validate_ttl_accepts_exact_positive_int_and_none() -> None:
    _validate_ttl(None)
    _validate_ttl(1)
    _validate_ttl(2**64)
    _validate_ttl(10**400)


@pytest.mark.parametrize("ttl", [0, -1, -10, 1.5, float("inf"), True, False, "1"])
def test_validate_ttl_rejects_invalid_values_statically(ttl: object) -> None:
    with pytest.raises(ValueError) as exc_info:
        _validate_ttl(ttl)  # type: ignore[arg-type]

    assert type(exc_info.value) is ValueError
    assert str(exc_info.value) == "ttl must be a positive integer or None"
    assert exc_info.value.__cause__ is None
    assert exc_info.value.__context__ is None


def test_validate_ttl_rejects_int_subclass_without_protocol_dispatch() -> None:
    _HostileInt.called = False
    with pytest.raises(ValueError, match="ttl must be a positive integer"):
        _validate_ttl(_HostileInt(-5))  # type: ignore[arg-type]
    assert _HostileInt.called is False

    class _NegatedComparison(_HostileInt):
        def __le__(self, other: object) -> bool:  # type: ignore[override]
            type(self).called = True
            return False

    _HostileInt.called = False
    with pytest.raises(ValueError, match="ttl must be a positive integer"):
        _validate_ttl(_NegatedComparison(-1))  # type: ignore[arg-type]
    assert _HostileInt.called is False


def test_hash_item_requires_exact_bytes_without_hostile_dispatch() -> None:
    raw = b"payload"
    assert _hash_item(raw) == hashlib.sha256(raw).hexdigest()

    class _BytesSubclass(bytes):
        pass

    class _BytesHook:
        def __bytes__(self) -> bytes:
            raise RuntimeError(_MARKER)

        def __buffer__(self, flags: int) -> memoryview:  # pragma: no cover - 3.12+
            del flags
            raise RuntimeError(_MARKER)

    for value in ("text", bytearray(raw), memoryview(raw), _BytesSubclass(raw)):
        with pytest.raises(TypeError) as exc_info:
            _hash_item(value)  # type: ignore[arg-type]
        assert str(exc_info.value) == "item must be bytes"
        assert exc_info.value.__cause__ is None
        assert exc_info.value.__context__ is None

    with pytest.raises(TypeError, match="item must be bytes"):
        _hash_item(_BytesHook())  # type: ignore[arg-type]


def test_get_mode_text_fails_closed_for_every_hostile_str_hook() -> None:
    class _Mode(Enum):
        ACTIVE = "active"

        def __str__(self) -> str:
            return "active-display"

    assert _get_mode_text("standalone") == "standalone"
    assert _get_mode_text(_Mode.ACTIVE) == "active-display"

    class _HostileMode:
        def __init__(self, error: BaseException) -> None:
            self.error = error

        def __str__(self) -> str:
            raise self.error

    for error in (
        TypeError("bad mode"),
        ValueError("bad mode"),
        RuntimeError(_MARKER),
        KeyboardInterrupt("hostile interrupt"),
    ):
        assert _get_mode_text(_HostileMode(error)) == "<invalid-mode>"

    class _SubclassText(str):
        pass

    class _SubclassReturning:
        def __str__(self) -> str:
            return _SubclassText("hostile-subclass")

    assert _get_mode_text(_SubclassReturning()) == "<invalid-mode>"


def test_safe_diagnostic_value_redacts_structural_credentials() -> None:
    assert _safe_diagnostic_value("<redacted>") == "<redacted>"
    assert _safe_diagnostic_value(object()) == "<redacted>"
    assert _safe_diagnostic_value(123) == "<redacted>"
    assert _safe_diagnostic_value(b"secret") == "<redacted>"

    class _HostileStr(str):
        def lower(self) -> str:
            raise AssertionError("must not inspect subclass methods")

    assert _safe_diagnostic_value(_HostileStr("ordinary")) == "<redacted>"

    for sensitive in (
        "my-api-key-label",
        "my_api_key_label",
        "https://user:pass@host/path",
        "user:hunter2@queue.internal:5672",
        ":hunter2@queue.internal",
        "AKIAABCDEFGHIJKLMNOP",
        "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.signature",
        "Authorization: Basic dXNlcjpwYXNz",
        "Bearer abc123",
        "token=abcdef",
        "//[",
    ):
        assert _safe_diagnostic_value(sensitive) == "<redacted>", sensitive

    assert _safe_diagnostic_value("passenger-count") == repr("passenger-count")
    assert _safe_diagnostic_value("plain-value") == repr("plain-value")


def test_queue_push_receipt_equality_hash_and_repr_are_hostile_safe() -> None:
    true_receipt = _QueuePushReceipt(worker_crash_durable=True)
    another_true = _QueuePushReceipt(worker_crash_durable=True)
    false_receipt = _QueuePushReceipt(worker_crash_durable=False)
    hostile = _Hostile()

    assert true_receipt == another_true
    assert hash(true_receipt) == hash(another_true)
    assert true_receipt != false_receipt
    assert hash(true_receipt) != hash(false_receipt)
    assert true_receipt != hostile
    assert false_receipt != hostile
    assert true_receipt != object()
    assert true_receipt != 1
    assert repr(true_receipt) == "_QueuePushReceipt(worker_crash_durable=True)"
    assert repr(false_receipt) == "_QueuePushReceipt(worker_crash_durable=False)"

    with pytest.raises(FrozenInstanceError):
        true_receipt.worker_crash_durable = False  # type: ignore[misc]


@pytest.mark.parametrize("value", [1, 0, "true", None, object()])
def test_queue_push_receipt_rejects_non_bool_field_statically(value: object) -> None:
    with pytest.raises(TypeError) as exc_info:
        _QueuePushReceipt(worker_crash_durable=value)  # type: ignore[arg-type]
    assert str(exc_info.value) == "worker_crash_durable must be a boolean"
    assert exc_info.value.__cause__ is None
    assert exc_info.value.__context__ is None


def test_queue_push_receipt_rejects_hostile_field_without_dispatch() -> None:
    with pytest.raises(TypeError, match="worker_crash_durable must be a boolean"):
        _QueuePushReceipt(worker_crash_durable=_Hostile())  # type: ignore[arg-type]


def test_abstract_interface_method_contracts_are_closed() -> None:
    assert Backend.__abstractmethods__ == {
        "connect",
        "disconnect",
        "is_connected",
        "ping",
        "backend_type",
    }
    assert QueueBackend.__abstractmethods__ == {
        "push",
        "pop",
        "queue_len",
        "clear_queue",
    }
    assert SetBackend.__abstractmethods__ == {
        "add",
        "remove",
        "contains",
        "set_len",
        "clear_set",
    }
    assert StorageBackend.__abstractmethods__ == {
        "store",
        "retrieve",
        "delete",
        "exists",
        "ttl",
        "clear_storage",
    }
    with pytest.raises(TypeError):
        StorageBackend()  # type: ignore[abstract]


class _RecordingQueueBackend(QueueBackend):
    def __init__(self, error: BaseException | None = None) -> None:
        self.pushed: list[tuple[str, bytes, float]] = []
        self.error = error

    def push(self, queue_name: str, item: bytes, priority: float = 0.0) -> None:
        if self.error is not None:
            raise self.error
        self.pushed.append((queue_name, item, priority))

    def pop(self, queue_name: str, timeout: float = 0.0) -> bytes | None:
        del queue_name, timeout
        return None

    def queue_len(self, queue_name: str) -> int:
        del queue_name
        return 0

    def clear_queue(self, queue_name: str) -> None:
        del queue_name


class _DurableRecordingQueueBackend(_RecordingQueueBackend):
    _push_is_durable = True


class _TruthyNonBoolQueueBackend(_RecordingQueueBackend):
    _push_is_durable = "true"  # type: ignore[assignment]


class _HostileDescriptorQueueBackend(_RecordingQueueBackend):
    @property
    def _push_is_durable(self) -> bool:
        raise RuntimeError(_MARKER)


def test_base_durability_defaults_fail_closed() -> None:
    backend = _RecordingQueueBackend()
    receipt = backend._push_with_durability("jobs", b"item", 2.5)
    assert receipt.worker_crash_durable is False
    assert backend.pushed == [("jobs", b"item", 2.5)]

    with pytest.raises(_DurablePushRequired):
        backend._push_with_durability("jobs", b"replacement", require_durable=True)
    assert backend.pushed == [("jobs", b"item", 2.5)]

    # Literal instance/class declarations remain honored, but non-literal
    # truthy declarations and hostile descriptors never promote durability.
    backend._push_is_durable = True  # type: ignore[assignment]
    assert (
        backend._push_with_durability(
            "jobs", b"replacement", require_durable=True
        ).worker_crash_durable
        is True
    )
    backend._push_is_durable = False  # type: ignore[assignment]
    with pytest.raises(_DurablePushRequired):
        backend._push_with_durability("jobs", b"replacement", require_durable=True)
    del backend._push_is_durable

    truthy = _TruthyNonBoolQueueBackend()
    with pytest.raises(_DurablePushRequired):
        truthy._push_with_durability("jobs", b"item", require_durable=True)
    descriptor = _HostileDescriptorQueueBackend()
    with pytest.raises(_DurablePushRequired):
        descriptor._push_with_durability("jobs", b"item", require_durable=True)
    assert descriptor.pushed == []


def test_base_durable_declaration_returns_literal_true_receipt() -> None:
    backend = _DurableRecordingQueueBackend()
    ordinary = backend._push_with_durability("jobs", b"one")
    required = backend._push_with_durability("jobs", b"two", require_durable=True)
    assert ordinary.worker_crash_durable is True
    assert required.worker_crash_durable is True
    assert backend.pushed == [("jobs", b"one", 0.0), ("jobs", b"two", 0.0)]

    failure = RuntimeError(_MARKER)
    failing = _RecordingQueueBackend(error=failure)
    with pytest.raises(RuntimeError) as exc_info:
        failing._push_with_durability("jobs", b"item")
    assert exc_info.value is failure


@pytest.mark.parametrize("require_durable", [1, 0, "true", None, object()])
def test_base_push_validates_require_durable_exactly(require_durable: object) -> None:
    backend = _DurableRecordingQueueBackend()
    with pytest.raises(ValueError) as exc_info:
        backend._push_with_durability(
            "jobs",
            b"item",
            require_durable=require_durable,  # type: ignore[arg-type]
        )
    assert type(exc_info.value) is ValueError
    assert str(exc_info.value) == "require_durable must be a boolean"
    assert backend.pushed == []


def test_base_push_hostile_require_durable_is_not_coerced() -> None:
    backend = _DurableRecordingQueueBackend()
    with pytest.raises(ValueError, match="require_durable must be a boolean"):
        backend._push_with_durability(
            "jobs",
            b"item",
            require_durable=_Hostile(),  # type: ignore[arg-type]
        )
    assert backend.pushed == []


# ---------------------------------------------------------------------------
# GenerationUnavailable redaction and generation identity
# ---------------------------------------------------------------------------


def test_generation_unavailable_redacts_sensitive_metadata() -> None:
    normal = GenerationUnavailable("push", "jobs")
    assert str(normal) == "push"
    assert normal.operation == "push"
    assert normal.queue_name == "jobs"

    sensitive = GenerationUnavailable(
        f"operation://{_MARKER}",
        f"user:{_MARKER}@queue.internal",
    )
    assert _MARKER not in str(sensitive)
    assert _MARKER not in repr(sensitive.args)
    assert _MARKER not in repr(sensitive.__dict__)
    assert sensitive.queue_name == "<redacted>"
    assert sensitive.operation == "backend-operation"


def test_gate_lease_failure_does_not_retain_sensitive_queue_name_in_frames() -> None:
    gate: GenerationLeaseGate[str] = GenerationLeaseGate()
    with pytest.raises(GenerationUnavailable) as exc_info:
        with gate.lease("push", queue_name=f"user:{_MARKER}@host"):
            pass

    error = exc_info.value
    assert _MARKER not in str(error)
    assert _MARKER not in repr(error.args)
    assert _MARKER not in repr(error.__dict__)
    assert _package_frames_with_marker(error, _MARKER) == []


def test_generation_record_identity_equality_and_hash() -> None:
    gate: GenerationLeaseGate[str] = GenerationLeaseGate()
    first = gate.publish("client")
    other = GenerationRecord(generation=first.generation, key=first.key, value="client")
    hostile = _Hostile()

    assert first == first
    assert hash(first) == hash(first)
    assert first != other
    assert first != hostile
    assert other != hostile
    assert first != object()


# ---------------------------------------------------------------------------
# Publish / retire receipt and rollback
# ---------------------------------------------------------------------------


def test_publish_is_idempotent_and_retire_cycle_fences_stale_records() -> None:
    gate: GenerationLeaseGate[str] = GenerationLeaseGate()
    first = gate.publish("first")
    assert gate.publish("other") is first
    assert first.generation == 1

    retired = gate.retire()
    assert retired is first
    assert retired.accepting is False
    assert gate.retire() is None
    assert gate.current is None
    with pytest.raises(GenerationUnavailable):
        with gate.lease("stale"):
            pass

    second = gate.publish("second")
    assert second is not first
    assert second.generation == 2
    assert second.key is not first.key
    assert second.accepting is True
    with gate.lease("fresh") as admitted:
        assert admitted is second
    assert second.active_leases == 0
    assert not second.active_threads


def test_publish_rolls_back_when_condition_exit_interrupts() -> None:
    gate: GenerationLeaseGate[str] = GenerationLeaseGate()
    condition = _FaultyCondition(exit=1)
    gate.condition = condition

    with pytest.raises(KeyboardInterrupt, match="condition exit"):
        gate.publish("first")
    assert gate.current is None

    record = gate.publish("first")
    assert record.generation == 1
    assert record.value == "first"
    assert gate.current is record


def test_publish_existing_record_ignores_exit_interrupt_without_mutation() -> None:
    gate: GenerationLeaseGate[str] = GenerationLeaseGate()
    existing = gate.publish("client")
    condition = _FaultyCondition(exit=1)
    gate.condition = condition

    with pytest.raises(KeyboardInterrupt):
        gate.publish("ignored")
    assert gate.current is existing
    assert existing.value == "client"
    assert existing.accepting is True


def test_retire_rolls_back_when_condition_exit_interrupts() -> None:
    gate: GenerationLeaseGate[str] = GenerationLeaseGate()
    record = gate.publish("client")
    condition = _FaultyCondition(exit=1)
    gate.condition = condition

    with pytest.raises(KeyboardInterrupt, match="condition exit"):
        gate.retire()

    assert gate.current is record
    assert record.accepting is True

    retired = gate.retire()
    assert retired is record
    assert gate.current is None
    assert record.accepting is False


# ---------------------------------------------------------------------------
# Lease admission/release interruption, cross-thread release, drain
# ---------------------------------------------------------------------------


def test_lease_admission_exit_interrupt_releases_lease_and_skips_body() -> None:
    gate: GenerationLeaseGate[str] = GenerationLeaseGate()
    record = gate.publish("client")
    condition = _FaultyCondition(exit=1)
    gate.condition = condition
    entered = False

    with pytest.raises(KeyboardInterrupt, match="condition exit"):
        with gate.lease("push"):
            entered = True

    assert entered is False
    assert record.active_leases == 0
    assert not record.active_threads
    assert gate.drain(record, lambda: None) is None


def test_lease_release_condition_faults_never_leak_lease_or_finalizer() -> None:
    gate: GenerationLeaseGate[str] = GenerationLeaseGate()
    record = gate.publish("client")
    condition = _FaultyCondition()
    gate.condition = condition
    finalized: list[str] = []

    with pytest.raises(KeyboardInterrupt):
        with gate.lease("push"):
            assert record.active_leases == 1
            retired = gate.retire()
            assert retired is record
            assert gate.drain(retired, lambda: finalized.append("closed")) is None
            assert finalized == []
            condition.exit_failures = 1
            condition.notify_failures = 1
            condition.enter_failures = 1

    assert record.active_leases == 0
    assert not record.active_threads
    assert not record.finalizing_threads
    assert record.deferred_finalizers == []
    assert finalized == ["closed"]
    assert condition.exit_failures == 0
    assert condition.notify_failures == 0
    assert condition.enter_failures == 0


def test_lease_body_base_exception_releases_lease() -> None:
    gate: GenerationLeaseGate[int] = GenerationLeaseGate()
    record = gate.publish(1)

    with pytest.raises(KeyboardInterrupt):
        with gate.lease("op"):
            raise KeyboardInterrupt("operation interrupted")

    assert record.active_leases == 0
    assert not record.active_threads
    assert gate.drain(record) is None


def test_lease_entered_and_exited_across_threads_reconciles_owner() -> None:
    gate: GenerationLeaseGate[str] = GenerationLeaseGate()
    record = gate.publish("client")
    context = gate.lease("cross-thread")
    assert context.__enter__() is record
    assert record.active_leases == 1
    assert record.active_threads == {get_ident(): 1}

    errors: list[BaseException] = []

    def exit_on_worker() -> None:
        try:
            context.__exit__(None, None, None)
        except BaseException as error:  # pragma: no cover - assertion aid
            errors.append(error)

    worker = Thread(target=exit_on_worker)
    worker.start()
    worker.join(timeout=2.0)

    assert not worker.is_alive()
    assert errors == []
    assert record.active_leases == 0
    assert not record.active_threads
    assert gate.drain(record) is None


class _WaitRaisesCondition(Condition):
    def __init__(self, error: BaseException) -> None:
        super().__init__()
        self.error = error

    def wait(self, timeout: float | None = None) -> bool:
        del timeout
        raise self.error


def test_drain_propagates_ordinary_condition_wait_exception() -> None:
    gate: GenerationLeaseGate[str] = GenerationLeaseGate()
    record = gate.publish("client")
    record.active_leases = 1
    record.active_threads = {get_ident() + 1: 1}
    error = RuntimeError(_MARKER)
    gate.condition = _WaitRaisesCondition(error)

    with pytest.raises(RuntimeError) as exc_info:
        gate.drain(record)
    assert exc_info.value is error
    assert str(exc_info.value) == _MARKER


def test_drain_preserves_first_control_exception_when_multiple_arrive() -> None:
    gate: GenerationLeaseGate[str] = GenerationLeaseGate()
    record = gate.publish("client")
    first = KeyboardInterrupt("first")
    second = SystemExit("second")
    signals = [first, second]
    entered = Event()
    release = Event()

    class _SignallingCondition(Condition):
        def wait(self, timeout: float | None = None) -> bool:
            del timeout
            if signals:
                raise signals.pop(0)
            entered.set()
            assert release.wait(timeout=2.0)
            return True

    gate.condition = _SignallingCondition()
    record.active_leases = 1
    record.active_threads = {get_ident() + 1: 1}
    result: list[BaseException | None] = []

    def drainer() -> None:
        result.append(gate.drain(record))

    worker = Thread(target=drainer)
    worker.start()
    assert entered.wait(timeout=2.0)
    record.active_leases = 0
    release.set()
    worker.join(timeout=2.0)

    assert not worker.is_alive()
    assert result == [first]
    assert first.__traceback__ is None
    assert first.__cause__ is None
    assert first.__context__ is None
    assert first.__suppress_context__ is True


def test_drain_run_finalizer_and_clears_mark_on_condition_exit_interrupt() -> None:
    gate: GenerationLeaseGate[str] = GenerationLeaseGate()
    record = gate.publish("client")
    gate.retire()
    condition = _FaultyCondition(exit=1)
    gate.condition = condition
    finalized: list[str] = []

    with pytest.raises(KeyboardInterrupt, match="condition exit"):
        gate.drain(record, lambda: finalized.append("closed"))

    assert finalized == ["closed"]
    assert not record.finalizing_threads
    assert record.finalizer_registered is True


def test_drain_completes_after_condition_enter_interruption() -> None:
    gate: GenerationLeaseGate[str] = GenerationLeaseGate()
    record = gate.publish("client")
    gate.retire()
    condition = _FaultyCondition(enter=1)
    gate.condition = condition
    finalized: list[str] = []

    with pytest.raises(KeyboardInterrupt, match="condition enter"):
        gate.drain(record, lambda: finalized.append("closed"))

    assert finalized == ["closed"]
    assert not record.finalizing_threads
    assert record.finalizer_registered is True


def test_finalizer_error_is_scrubbed_and_recorded_across_condition_fault() -> None:
    gate: GenerationLeaseGate[str] = GenerationLeaseGate()
    record = gate.publish("client")
    gate.retire()
    condition = _FaultyCondition(exit=1)
    gate.condition = condition
    failure = RuntimeError(_MARKER)

    def failing_finalizer() -> None:
        raise failure

    with pytest.raises(KeyboardInterrupt, match="condition exit"):
        gate.drain(record, failing_finalizer)

    assert record.finalization_errors == [failure]
    assert failure.__traceback__ is None
    assert failure.__cause__ is None
    assert failure.__context__ is None
    assert failure.__suppress_context__ is True
    assert not record.finalizing_threads


def test_release_reconciles_interrupted_thread_map_baseline_and_pop() -> None:
    class _InterruptingThreadMap(dict[int, int]):
        def __init__(self) -> None:
            super().__init__()
            self.interrupt_get = False
            self.interrupt_set = False
            self.interrupt_pop = False
            self.armed = True

        def get(self, key: int, default: int | None = None) -> int | None:
            value = super().get(key, default)
            if self.interrupt_get and self.armed:
                self.armed = False
                raise KeyboardInterrupt("baseline interrupted")
            return value

        def __setitem__(self, key: int, value: int) -> None:
            super().__setitem__(key, value)
            if self.interrupt_set and self.armed:
                self.armed = False
                raise KeyboardInterrupt("admission interrupted")

        def pop(self, key: int, *default: Any) -> Any:
            if self.interrupt_pop and self.armed:
                self.armed = False
                raise KeyboardInterrupt("release pop interrupted")
            return super().pop(key, *default)

    gate: GenerationLeaseGate[str] = GenerationLeaseGate()
    record = gate.publish("client")
    record.active_threads = _InterruptingThreadMap()
    assert record.active_threads is not None
    record.active_threads.interrupt_set = True  # type: ignore[attr-defined]
    with pytest.raises(KeyboardInterrupt, match="admission interrupted"):
        with gate.lease("admit"):
            pytest.fail("interrupted admission must not enter")
    assert record.active_leases == 0
    assert dict(record.active_threads) == {}

    assert record.active_threads is not None
    record.active_threads.armed = True  # type: ignore[attr-defined]
    record.active_threads.interrupt_get = True  # type: ignore[attr-defined]
    with pytest.raises(KeyboardInterrupt, match="baseline interrupted"):
        with gate.lease("release"):
            pass
    assert record.active_leases == 0
    assert dict(record.active_threads) == {}

    # Nested release uses the per-thread decrement (setitem) and outer release
    # pops the final entry; interrupting either path reconciles both counters.
    record.active_threads = _InterruptingThreadMap()
    assert record.active_threads is not None
    outer = gate.lease("outer")
    assert outer.__enter__() is record
    record.active_threads.armed = True  # type: ignore[attr-defined]
    record.active_threads.interrupt_set = True  # type: ignore[attr-defined]
    with pytest.raises(KeyboardInterrupt, match="admission interrupted"):
        with gate.lease("inner"):
            pass
    assert record.active_leases == 1
    assert dict(record.active_threads) == {get_ident(): 1}

    record.active_threads.armed = True  # type: ignore[attr-defined]
    record.active_threads.interrupt_set = False  # type: ignore[attr-defined]
    record.active_threads.interrupt_pop = True  # type: ignore[attr-defined]
    with pytest.raises(KeyboardInterrupt, match="release pop interrupted"):
        outer.__exit__(None, None, None)
    assert record.active_leases == 0
    assert dict(record.active_threads) == {}
    assert gate.drain(record) is None


@given(st.lists(st.sampled_from(["publish", "retire", "lease"]), max_size=25))
@settings(max_examples=60, deadline=None)
def test_generation_gate_action_sequence_fences_stale_records(
    actions: list[str],
) -> None:
    gate: GenerationLeaseGate[int] = GenerationLeaseGate()
    seen_keys: set[object] = set()
    seen_generations: set[int] = set()
    last_generation = 0
    next_value = 0

    for action in actions:
        if action == "publish":
            next_value += 1
            current_before = gate.current
            record = gate.publish(next_value)
            if current_before is not None and current_before.accepting:
                assert record is current_before
            else:
                assert record.accepting is True
                assert record.generation > last_generation
                assert record.key not in seen_keys
                seen_keys.add(record.key)
                seen_generations.add(record.generation)
                last_generation = record.generation
        elif action == "retire":
            current = gate.current
            retired = gate.retire()
            assert retired is current
            if retired is not None:
                assert retired.accepting is False
                assert gate.current is None
        else:
            if gate.current is None or not gate.current.accepting:
                with pytest.raises(GenerationUnavailable):
                    with gate.lease("op"):
                        pass
            else:
                with gate.lease("op") as admitted:
                    assert admitted.accepting is True
                    assert admitted.active_leases >= 1
                assert admitted.active_leases == 0
                assert not admitted.active_threads

    # Every token is never reused, and retired records stay rejected.
    assert len(seen_keys) == len(seen_generations)
    current = gate.current
    if current is not None:
        assert current.generation == max(seen_generations)
    retired = gate.retire()
    if retired is not None:
        closed: list[int] = []
        assert gate.drain(retired, lambda: closed.append(1)) is None
        assert closed == [1]
        assert gate.drain(retired, lambda: closed.append(2)) is None
        assert closed == [1]
