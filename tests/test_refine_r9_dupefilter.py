"""Round-9 dupefilter hardening regressions.

Covers the exact-NullMonitor telemetry fast path, interruption windows around
lifecycle boundaries, timeout validation, and volatile-shadow bounds.
"""

from __future__ import annotations

import inspect
import math
import sys
from typing import Any

import pytest
from scrapy.http import Request

import scrapy_extension.dupefilter.dupefilter as dupefilter_module
from scrapy_extension.dupefilter.dupefilter import BackendDupeFilter
from scrapy_extension.dupefilter.filters.memory_filter import MemoryMembershipFilter
from scrapy_extension.monitor import Monitor, NullMonitor


class _CountingMemoryFilter(MemoryMembershipFilter):
    def __init__(self, *, maxsize: int | None = None) -> None:
        super().__init__(maxsize=maxsize)
        self.open_calls = 0
        self.clear_calls = 0
        self.close_calls = 0

    def open(self) -> None:
        self.open_calls += 1
        super().open()

    def clear(self) -> None:
        self.clear_calls += 1
        super().clear()

    def close(self) -> None:
        self.close_calls += 1
        super().close()


def _dupefilter(
    membership: MemoryMembershipFilter | None = None,
    *,
    monitor: Monitor | None = None,
) -> BackendDupeFilter:
    return BackendDupeFilter(
        None,
        membership_filter=membership
        if membership is not None
        else MemoryMembershipFilter(maxsize=None),
        monitor=monitor,
        owns_connection_manager=False,
    )


class _ExitInterruptingCondition:
    """Raise once when a lifecycle ``with`` block releases its lock."""

    def __init__(self, inner: Any, message: str) -> None:
        self._inner = inner
        self._message = message
        self._armed = True
        self._depth = 0

    def __enter__(self) -> Any:
        self._depth += 1
        return self._inner.__enter__()

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> Any:
        result = self._inner.__exit__(exc_type, exc, tb)
        self._depth -= 1
        if self._armed and self._depth == 0 and exc_type is None:
            self._armed = False
            raise KeyboardInterrupt(self._message)
        return result

    def wait(self, timeout: float | None = None) -> bool:
        return self._inner.wait(timeout)

    def notify(self, n: int = 1) -> None:
        return self._inner.notify(n)

    def notify_all(self) -> None:
        return self._inner.notify_all()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


# --------------------------------------------------------------------- timeout validation


class _HostileTimeout:
    repr_calls = 0
    float_calls = 0

    def __repr__(self) -> str:
        type(self).repr_calls += 1
        raise AssertionError("hostile repr must not be invoked")

    def __str__(self) -> str:
        return "timeout-secret"

    def __float__(self) -> float:
        type(self).float_calls += 1
        raise AssertionError("hostile float protocol must not be invoked")

    def __lt__(self, other: object) -> bool:
        del other
        raise AssertionError("hostile comparison protocol must not be invoked")


class _HostileTimeoutCompare:
    calls = 0

    def __le__(self, other: object) -> bool:
        del other
        type(self).calls += 1
        raise AssertionError("hostile comparison protocol must not be invoked")

    def __gt__(self, other: object) -> bool:
        del other
        type(self).calls += 1
        raise AssertionError("hostile comparison protocol must not be invoked")


@pytest.mark.parametrize(
    "value",
    [
        True,
        False,
        0,
        0.0,
        -1,
        -0.5,
        math.nan,
        math.inf,
        -math.inf,
        "1",
        None,
        object(),
        [],
        10**400,
        complex(1, 2),
    ],
)
def test_drain_timeout_rejects_invalid_values_with_value_error(value: object) -> None:
    with pytest.raises(ValueError, match="finite float > 0"):
        BackendDupeFilter(
            None,
            membership_filter=MemoryMembershipFilter(maxsize=None),
            owns_connection_manager=False,
            drain_timeout_s=value,  # type: ignore[arg-type]
        )


def test_drain_timeout_rejects_hostiles_without_protocol_dispatch() -> None:
    _HostileTimeout.repr_calls = 0
    _HostileTimeout.float_calls = 0
    with pytest.raises(ValueError) as exc_info:
        BackendDupeFilter(
            None,
            membership_filter=MemoryMembershipFilter(maxsize=None),
            owns_connection_manager=False,
            drain_timeout_s=_HostileTimeout(),  # type: ignore[arg-type]
        )
    assert _HostileTimeout.repr_calls == 0
    assert _HostileTimeout.float_calls == 0
    assert "timeout-secret" not in str(exc_info.value)

    _HostileTimeoutCompare.calls = 0
    with pytest.raises(ValueError):
        BackendDupeFilter(
            None,
            membership_filter=MemoryMembershipFilter(maxsize=None),
            owns_connection_manager=False,
            drain_timeout_s=_HostileTimeoutCompare(),  # type: ignore[arg-type]
        )
    assert _HostileTimeoutCompare.calls == 0


@pytest.mark.parametrize("value", [1, 1.0, 0.001])
def test_drain_timeout_accepts_positive_finite_numbers(value: int | float) -> None:
    dupefilter = BackendDupeFilter(
        None,
        membership_filter=MemoryMembershipFilter(maxsize=None),
        owns_connection_manager=False,
        drain_timeout_s=value,
    )
    assert dupefilter._drain_timeout_s == value


# --------------------------------------------------------------------- interruption windows


def test_admission_interruption_before_publication_leaves_other_operation() -> None:
    dupefilter = _dupefilter()
    other_thread = -424242
    dupefilter._active_operations = 1
    dupefilter._active_operation_threads[other_thread] = 1

    source_lines, start_line = inspect.getsourcelines(
        BackendDupeFilter._admit_operation
    )
    target_line = next(
        start_line + index
        for index, line in enumerate(source_lines)
        if "self._active_operations = previous_active + 1" in line
    )
    admit_code = inspect.unwrap(BackendDupeFilter._admit_operation).__code__
    fired = [False]

    def inject(frame: Any, event: str, arg: Any) -> Any:
        del arg
        if (
            event == "line"
            and frame.f_code is admit_code
            and frame.f_lineno == target_line
            and not fired[0]
        ):
            fired[0] = True
            raise KeyboardInterrupt("admission interrupted before publication")
        return inject

    previous_trace = sys.gettrace()
    sys.settrace(inject)
    try:
        with pytest.raises(KeyboardInterrupt, match="admission interrupted"):
            with dupefilter._admit_operation("request_seen"):
                pass
    finally:
        sys.settrace(previous_trace)

    assert fired[0] is True
    assert dupefilter._active_operations == 1
    assert dupefilter._active_operation_threads == {other_thread: 1}
    dupefilter._active_operations = 0
    dupefilter._active_operation_threads.clear()


def test_open_exit_interruption_closes_filter_instead_of_wedging() -> None:
    membership = _CountingMemoryFilter(maxsize=None)
    dupefilter = _dupefilter(membership)
    dupefilter._lifecycle_condition = _ExitInterruptingCondition(  # type: ignore[assignment]
        dupefilter._lifecycle_condition,
        "open interrupted at boundary exit",
    )

    with pytest.raises(KeyboardInterrupt, match="open interrupted at boundary exit"):
        dupefilter.open()

    assert membership.open_calls == 0
    assert membership.close_calls == 1
    assert dupefilter._lifecycle_state == "closed"
    assert dupefilter._open_owner_token is None
    assert dupefilter._release_in_progress is False
    assert dupefilter._release_thread_id is None


def test_clear_exit_interruption_restores_lifecycle_for_retry() -> None:
    membership = _CountingMemoryFilter(maxsize=None)
    dupefilter = _dupefilter(membership)
    dupefilter.open()
    dupefilter._lifecycle_condition = _ExitInterruptingCondition(  # type: ignore[assignment]
        dupefilter._lifecycle_condition,
        "clear interrupted at boundary exit",
    )

    with pytest.raises(KeyboardInterrupt, match="clear interrupted at boundary exit"):
        dupefilter.clear()

    assert membership.clear_calls == 0
    assert dupefilter._lifecycle_state == "open"
    assert dupefilter._clear_in_progress is False
    assert dupefilter._lifecycle_transition_thread_id is None

    dupefilter.clear()
    assert dupefilter._lifecycle_state == "open"
    assert membership.clear_calls == 1
    dupefilter.close("done")


def test_forget_exit_interruption_releases_settling_receipt() -> None:
    membership = MemoryMembershipFilter(maxsize=None)
    dupefilter = _dupefilter(membership)
    request = Request("https://example.test/forget-boundary-exit")
    assert dupefilter.request_seen(request) is False
    assert dupefilter.consume_reservation(request) is True
    request_id = id(request)
    dupefilter._lifecycle_condition = _ExitInterruptingCondition(  # type: ignore[assignment]
        dupefilter._lifecycle_condition,
        "forget interrupted at boundary exit",
    )

    with pytest.raises(KeyboardInterrupt, match="forget interrupted at boundary exit"):
        dupefilter.forget(request)

    assert len(membership) == 1
    receipt = dupefilter._legacy_handoffs[request_id][0]
    assert receipt.settling is False
    assert dupefilter._retry_allowance_slots_reserved == 1

    dupefilter.forget(request)
    assert len(membership) == 0
    assert not dupefilter._legacy_handoffs
    assert dupefilter._retry_allowance_slots_reserved == 0
    dupefilter.close("done")


def test_legacy_compensation_failure_preserves_primary_signal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    membership = MemoryMembershipFilter(maxsize=None)
    dupefilter = _dupefilter(membership)
    request = Request("https://example.test/primary-signal")

    def fail_add(_item: bytes) -> bool:
        raise KeyboardInterrupt("primary add interruption")

    def fail_compensation(_request: object, _intent: object) -> None:
        raise RuntimeError("compensation failure")

    monkeypatch.setattr(membership, "add", fail_add)
    monkeypatch.setattr(
        dupefilter,
        "_compensate_interrupted_legacy_add_locked",
        fail_compensation,
    )

    with pytest.raises(KeyboardInterrupt, match="primary add interruption"):
        dupefilter.request_seen(request)


def test_filter_reentry_fence_cleanup_interruption_repairs_once() -> None:
    class _FailOnceGetDict(dict[int, object]):
        def __init__(self) -> None:
            super().__init__()
            self.get_calls = 0

        def get(self, key: int, default: Any = None) -> Any:
            self.get_calls += 1
            if self.get_calls == 3:
                raise KeyboardInterrupt("filter reentry fence cleanup interrupted")
            return super().get(key, default)

    membership = MemoryMembershipFilter(maxsize=None)
    dupefilter = _dupefilter(membership)
    registry = _FailOnceGetDict()
    dupefilter._active_filter_requests = registry  # type: ignore[assignment]
    request = Request("https://example.test/filter-fence-cleanup")

    with pytest.raises(
        KeyboardInterrupt,
        match="filter reentry fence cleanup interrupted",
    ):
        dupefilter.request_seen(request)

    assert dupefilter._active_filter_requests == {}
    # The marker was written before the interrupted cleanup, so compensation
    # granted one retry allowance and the request is not suppressed as a leak.
    assert dupefilter.request_seen(request) is False
    assert dupefilter.consume_reservation(request) is True
    assert dupefilter.settle_reservation(request) is True
    dupefilter.close("done")


# --------------------------------------------------------------------- monitor fast path


class _RecordingDedupMonitor(Monitor):
    def __init__(self) -> None:
        self.events: list[tuple[str, str]] = []
        self.dupefilter: BackendDupeFilter | None = None
        self.request: Request | None = None
        self.observations: list[tuple[bool, bool]] = []

    def on_dedup_miss(self, key: str) -> None:
        self.events.append(("miss", key))
        if self.dupefilter is not None and self.request is not None:
            decision = self.dupefilter.request_seen_with_reservation(self.request)
            self.observations.append((decision.seen, decision.observational))

    def on_dedup_hit(self, key: str) -> None:
        self.events.append(("hit", key))


def test_null_monitor_fast_path_skips_tokens_weakrefs_and_queue(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dupefilter = _dupefilter(MemoryMembershipFilter(maxsize=None))
    assert type(dupefilter._monitor) is NullMonitor  # noqa: SLF001

    token_count = [0]
    reference_count = [0]
    original_token = dupefilter_module._MonitorFenceToken
    original_ref = dupefilter_module.ref

    def counting_token(thread_id: int, local_name: str) -> object:
        token_count[0] += 1
        return original_token(thread_id, local_name)

    def counting_ref(*args: Any, **kwargs: Any) -> Any:
        reference_count[0] += 1
        return original_ref(*args, **kwargs)

    monkeypatch.setattr(dupefilter_module, "_MonitorFenceToken", counting_token)
    monkeypatch.setattr(dupefilter_module, "ref", counting_ref)

    admissions = 25
    requests: list[Request] = []
    for index in range(admissions):
        request = Request(f"https://example.test/null-fast-path/{index}")
        requests.append(request)
        decision = dupefilter.request_seen_with_reservation(request)
        assert decision.seen is False
        assert decision.reservation is not None
        dupefilter.commit_reservation(decision.reservation)

    assert token_count[0] == 0
    assert reference_count[0] == 0
    assert not dupefilter._monitor_events  # noqa: SLF001
    assert dupefilter._monitor_drain_token is None  # noqa: SLF001
    assert dupefilter._active_monitor_requests == {}  # noqa: SLF001

    # Rollback and volatile commits follow the same no-op path.
    rollback_request = Request("https://example.test/null-fast-path/rollback")
    rolled_back = dupefilter.request_seen_with_reservation(rollback_request)
    assert rolled_back.reservation is not None
    dupefilter.rollback_reservation(rolled_back.reservation)
    volatile_request = Request("https://example.test/null-fast-path/volatile")
    volatile = dupefilter.request_seen_with_reservation(volatile_request)
    assert volatile.reservation is not None
    dupefilter.commit_volatile_reservation(volatile.reservation)

    assert token_count[0] == 0
    assert reference_count[0] == 0
    assert not dupefilter._monitor_events  # noqa: SLF001
    dupefilter.close("done")


def test_null_monitor_fast_path_legacy_receipts_queue_no_events(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    membership = MemoryMembershipFilter(maxsize=None)
    dupefilter = _dupefilter(membership)
    token_count = [0]
    original_token = dupefilter_module._MonitorFenceToken

    def counting_token(thread_id: int, local_name: str) -> object:
        token_count[0] += 1
        return original_token(thread_id, local_name)

    monkeypatch.setattr(dupefilter_module, "_MonitorFenceToken", counting_token)

    admissions = 12
    for index in range(admissions):
        request = Request(f"https://example.test/null-legacy/{index}")
        assert dupefilter.request_seen(request) is False
        assert dupefilter.consume_reservation(request) is True
        assert dupefilter.settle_reservation(request) is True

    assert token_count[0] == 0
    assert not dupefilter._monitor_events  # noqa: SLF001
    assert dupefilter._monitor_drain_token is None  # noqa: SLF001
    assert dupefilter._active_monitor_requests == {}  # noqa: SLF001
    dupefilter.close("done")


def test_null_monitor_fast_path_skips_monitor_emit_dispatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dupefilter = _dupefilter(MemoryMembershipFilter(maxsize=None))
    emitted: list[object] = []

    def counting_emit(event: object) -> None:
        emitted.append(event)

    monkeypatch.setattr(dupefilter, "_emit_monitor", counting_emit)
    request = Request("https://example.test/null-no-emit")
    assert dupefilter.request_seen(request) is False

    assert emitted == []
    assert not dupefilter._monitor_events  # noqa: SLF001
    assert dupefilter._monitor_drain_token is None  # noqa: SLF001
    dupefilter.close("done")


def test_real_monitor_keeps_fence_and_reentry_semantics() -> None:
    monitor = _RecordingDedupMonitor()
    dupefilter = _dupefilter(
        MemoryMembershipFilter(maxsize=None),
        monitor=monitor,
    )
    request = Request("https://example.test/real-monitor-reentry")
    monitor.dupefilter = dupefilter
    monitor.request = request

    decision = dupefilter.request_seen_with_reservation(request)
    assert decision.reservation is not None
    dupefilter.commit_reservation(decision.reservation)

    assert monitor.events == [
        ("miss", dupefilter.request_fingerprint(request)),
    ]
    assert monitor.observations == [(True, True)]
    assert dupefilter._monitor_drain_token is None  # noqa: SLF001
    assert dupefilter._active_monitor_requests == {}  # noqa: SLF001
    dupefilter.close("done")


def test_null_monitor_fast_path_preserves_instrumentation_seams() -> None:
    membership = MemoryMembershipFilter(maxsize=None)
    dupefilter = _dupefilter(membership)
    drained: list[object] = []

    def observing_drain(token: object) -> None:
        drained.append(token)

    dupefilter._drain_monitor_events = observing_drain  # type: ignore[method-assign]
    request = Request("https://example.test/null-seam")
    assert dupefilter.request_seen(request) is False

    assert len(drained) == 1
    assert drained[0] is not None
    assert len(dupefilter._monitor_events) == 1  # noqa: SLF001
    dupefilter.close("done")
    assert not dupefilter._monitor_events  # noqa: SLF001


# --------------------------------------------------------------------- volatile bounds


@pytest.mark.parametrize("limit", [0, -1])
def test_non_positive_volatile_shadow_limit_is_safe(limit: int) -> None:
    membership = MemoryMembershipFilter(maxsize=None)
    dupefilter = _dupefilter(membership)
    dupefilter._volatile_fingerprint_limit = limit

    request = Request("https://example.test/volatile-limit-zero")
    decision = dupefilter.request_seen_with_reservation(request)
    assert decision.reservation is not None
    dupefilter.commit_volatile_reservation(decision.reservation)

    assert not dupefilter._volatile_fingerprints  # noqa: SLF001
    assert dupefilter._volatile_fingerprint_overflow_warned is True  # noqa: SLF001
    dupefilter.close("done")
