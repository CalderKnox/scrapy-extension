"""Coverage-completion tests for round-9 dupefilter, filter, and storage edges."""

from __future__ import annotations

import inspect
import sys
import threading
from collections import OrderedDict
from typing import Any
from unittest.mock import Mock

import pytest
from scrapy.http import Request

import scrapy_extension.core.types as core_types_module
import scrapy_extension.dupefilter.dupefilter as dupefilter_module
import scrapy_extension.dupefilter.filters.base as filter_base_module
from scrapy_extension.dupefilter.dupefilter import BackendDupeFilter
from scrapy_extension.dupefilter.filters.factory import DedupeStrategy
from scrapy_extension.dupefilter.filters.memory_filter import MemoryMembershipFilter
from scrapy_extension.monitor import Monitor, NullMonitor
from scrapy_extension.storage.strategies.batched import BatchedStorageStrategy

pytestmark = pytest.mark.unit


def _dupefilter(
    membership: MemoryMembershipFilter | None = None,
    *,
    monitor: Monitor | None = None,
) -> BackendDupeFilter:
    return BackendDupeFilter(
        None,
        membership_filter=(
            membership
            if membership is not None
            else MemoryMembershipFilter(maxsize=None)
        ),
        monitor=monitor,
        owns_connection_manager=False,
    )


# --------------------------------------------------------------------- URL redaction


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param(object(), "<redacted-url>", id="non-string"),
        pytest.param(b"https://example.test/path", "<redacted-url>", id="bytes"),
        pytest.param("https://[::1", "<redacted-url>", id="invalid-ipv6"),
        pytest.param(
            "https://example.test/AKIAABCDEFGHIJKLMNOP",
            "https://example.test/***REDACTED***",
            id="sensitive-path",
        ),
        pytest.param(
            "https://example.test/path#AKIAABCDEFGHIJKLMNOP",
            "https://example.test/path#***REDACTED***",
            id="sensitive-fragment",
        ),
    ],
)
def test_redact_log_url_covers_rejection_and_component_redaction(
    value: object,
    expected: str,
) -> None:
    assert dupefilter_module._redact_log_url(value) == expected


# --------------------------------------------------------------------- filters base


def test_safe_class_name_handles_non_type_input() -> None:
    assert filter_base_module._safe_class_name(int) == "int"
    assert filter_base_module._safe_class_name(object()) == "object"


def test_safe_type_name_handles_interrupted_type_lookup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fail_type(_value: object) -> type:
        raise KeyboardInterrupt("type lookup interrupted")

    monkeypatch.setattr(core_types_module, "type", fail_type, raising=False)
    assert filter_base_module._safe_type_name(object()) == "object"


# --------------------------------------------------------------------- filter factory


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param(7, "7", id="small-int"),
        pytest.param(10**5000, "<large integer>", id="huge-int"),
        pytest.param(True, "True", id="bool"),
        pytest.param(1.5, "1.5", id="float"),
        pytest.param(None, "None", id="none"),
    ],
)
def test_dedupe_strategy_value_diagnostics_are_bounded(
    value: object,
    expected: str,
) -> None:
    with pytest.raises(ValueError) as exc_info:
        DedupeStrategy(value)  # type: ignore[arg-type]

    message = str(exc_info.value)
    assert f"{expected} is not a valid DedupeStrategy" in message
    assert "Exceeds the limit" not in message


def test_dedupe_strategy_missing_classmethod_rejects_with_message() -> None:
    with pytest.raises(ValueError) as exc_info:
        DedupeStrategy._missing_("bogus")  # type: ignore[arg-type]

    message = str(exc_info.value)
    assert "'bogus' is not a valid DedupeStrategy" in message
    assert "Valid: 'set', 'memory', 'bloom', 'cuckoo'." in message


# --------------------------------------------------------------------- monitor telemetry fast path


class _RecordingMonitor(Monitor):
    def __init__(self) -> None:
        self.miss_keys: list[str] = []

    def on_dedup_miss(self, key: str) -> None:
        self.miss_keys.append(key)


def test_monitor_fast_path_disabled_after_overflow_warning() -> None:
    dupefilter = _dupefilter()
    assert dupefilter._monitor_telemetry_suppressed() is True
    dupefilter._monitor_overflow_warned = True
    assert dupefilter._monitor_telemetry_suppressed() is False


class _TelemetryStateWithoutDict:
    __slots__ = (
        "_active_monitor_requests",
        "_monitor",
        "_monitor_drain_token",
        "_monitor_event_limit",
        "_monitor_events",
        "_monitor_overflow_warned",
    )

    def __init__(self) -> None:
        self._monitor = NullMonitor()
        self._monitor_event_limit = dupefilter_module._DEFAULT_MONITOR_EVENT_LIMIT
        self._monitor_overflow_warned = False
        self._monitor_events: list[object] = []
        self._monitor_drain_token = None
        self._active_monitor_requests: dict[int, object] = {}


def test_monitor_fast_path_fails_open_without_instance_dict() -> None:
    state = _TelemetryStateWithoutDict()
    assert (
        BackendDupeFilter._monitor_telemetry_suppressed(state)  # type: ignore[arg-type]
        is False
    )


# --------------------------------------------------------------------- filter operation scope


def test_filter_operation_scope_restores_previous_request_on_nested_exit() -> None:
    dupefilter = _dupefilter()
    request = Request("https://example.test/nested-filter-scope")
    request_id = id(request)

    with dupefilter._filter_operation_scope(request):
        assert dupefilter._active_filter_requests[request_id] is request
        with dupefilter._filter_operation_scope(request):
            assert dupefilter._active_filter_requests[request_id] is request
        assert dupefilter._active_filter_requests[request_id] is request

    assert request_id not in dupefilter._active_filter_requests
    dupefilter.close("done")


class _AlwaysFailingCondition:
    def __init__(self) -> None:
        self.enter_calls = 0

    def __enter__(self) -> Any:
        self.enter_calls += 1
        raise KeyboardInterrupt("cleanup condition interrupted")

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        del exc_type, exc, tb
        return None


def test_filter_operation_scope_persistent_cleanup_failure_propagates() -> None:
    dupefilter = _dupefilter()
    request = Request("https://example.test/cleanup-failure")
    original_condition = dupefilter._lifecycle_condition
    failing = _AlwaysFailingCondition()

    with pytest.raises(KeyboardInterrupt, match="cleanup condition interrupted"):
        with dupefilter._filter_operation_scope(request):
            dupefilter._lifecycle_condition = failing  # type: ignore[assignment]

    dupefilter._lifecycle_condition = original_condition
    assert failing.enter_calls == 2
    assert dupefilter._active_filter_requests[id(request)] is request
    dupefilter._active_filter_requests.clear()
    dupefilter.close("done")


# --------------------------------------------------------------------- volatile marker shadow


class _FalseyNonEmptyShadow(OrderedDict[bytes, None]):
    def __len__(self) -> int:
        return max(super().__len__(), 1)

    def __bool__(self) -> bool:
        return False


def test_volatile_commit_skips_eviction_for_falsey_shadow_mapping(caplog) -> None:
    dupefilter = _dupefilter()
    dupefilter._volatile_fingerprints = _FalseyNonEmptyShadow()  # type: ignore[assignment]
    dupefilter._volatile_fingerprint_limit = 1
    request = Request("https://example.test/falsey-shadow")
    expected = dupefilter.request_fingerprint(request).encode()

    decision = dupefilter.request_seen_with_reservation(request)
    assert decision.reservation is not None
    dupefilter.commit_volatile_reservation(decision.reservation)

    assert list(dupefilter._volatile_fingerprints) == [expected]
    assert "Volatile queue dedup shadow reached" in caplog.text
    dupefilter.close("done")


def test_volatile_commit_dispatches_monitor_and_warns_once(caplog) -> None:
    monitor = _RecordingMonitor()
    dupefilter = _dupefilter(monitor=monitor)
    dupefilter._volatile_fingerprint_limit = 1
    requests = [
        Request("https://example.test/volatile/one"),
        Request("https://example.test/volatile/two"),
        Request("https://example.test/volatile/three"),
    ]

    for request in requests:
        decision = dupefilter.request_seen_with_reservation(request)
        assert decision.reservation is not None
        dupefilter.commit_volatile_reservation(decision.reservation)

    assert len(monitor.miss_keys) == 3
    assert all(monitor.miss_keys)
    warnings = [
        record.getMessage()
        for record in caplog.records
        if "Volatile queue dedup shadow reached" in record.getMessage()
    ]
    assert len(warnings) == 1
    assert list(dupefilter._volatile_fingerprints) == [
        dupefilter.request_fingerprint(requests[-1]).encode()
    ]
    dupefilter.close("done")


# --------------------------------------------------------------------- forget settlement cleanup


def test_forget_unknown_request_skips_settling_cleanup() -> None:
    dupefilter = _dupefilter()
    dupefilter.forget(Request("https://example.test/unknown-forget"))
    assert dupefilter._active_filter_requests == {}
    dupefilter.close("done")


def test_forget_interrupted_before_settling_flag_leaves_retryable_receipt() -> None:
    membership = MemoryMembershipFilter(maxsize=None)
    dupefilter = _dupefilter(membership)
    request = Request("https://example.test/forget-before-settling")
    assert dupefilter.request_seen(request) is False
    assert dupefilter.consume_reservation(request) is True

    source_lines, start_line = inspect.getsourcelines(BackendDupeFilter.forget)
    target_line = next(
        start_line + index
        for index, line in enumerate(source_lines)
        if "reservation.settling = True" in line
    )
    forget_code = inspect.unwrap(BackendDupeFilter.forget).__code__
    fired = [False]

    def inject(frame: Any, event: str, arg: Any) -> Any:
        del arg
        if (
            event == "line"
            and frame.f_code is forget_code
            and frame.f_lineno == target_line
            and not fired[0]
        ):
            fired[0] = True
            raise KeyboardInterrupt("forget interrupted before settling")
        return inject

    previous_trace = sys.gettrace()
    sys.settrace(inject)
    try:
        with pytest.raises(
            KeyboardInterrupt,
            match="forget interrupted before settling",
        ):
            dupefilter.forget(request)
    finally:
        sys.settrace(previous_trace)

    assert fired[0] is True
    receipt = dupefilter._legacy_handoffs[id(request)][0]
    assert receipt.settling is False
    assert len(membership) == 1

    dupefilter.forget(request)
    assert len(membership) == 0
    assert not dupefilter._legacy_handoffs
    dupefilter.close("done")


# --------------------------------------------------------------------- batched storage


def test_close_reraises_drain_failure_when_buffer_empty(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    strategy = BatchedStorageStrategy(threshold=10)
    failure = RuntimeError("drain failed")

    def fail_drain() -> None:
        raise failure

    monkeypatch.setattr(strategy, "_flush_serialized", fail_drain)

    with pytest.raises(RuntimeError) as exc_info:
        strategy.close()

    assert exc_info.value is failure
    assert strategy._closed is True
    assert strategy.pending == 0


def test_internal_flush_same_thread_reentry_returns_without_locking() -> None:
    strategy = BatchedStorageStrategy(threshold=10)
    strategy._flush_owner_thread = threading.get_ident()
    lock = Mock()
    strategy._flush_lock = lock

    strategy._flush()

    lock.acquire.assert_not_called()
    lock.release.assert_not_called()
    assert strategy._flush_owner_thread == threading.get_ident()


class _OwnerRestoreFailingStrategy(BatchedStorageStrategy):
    fail_owner_restore = False

    def __setattr__(self, name: str, value: object) -> None:
        if name == "_flush_owner_thread" and value is None and self.fail_owner_restore:
            raise SystemExit("owner restore interrupted")
        super().__setattr__(name, value)


def test_flush_swallows_owner_thread_restore_failure() -> None:
    strategy = _OwnerRestoreFailingStrategy(threshold=10)
    strategy.fail_owner_restore = True

    strategy.flush()

    assert strategy._flush_owner_thread == threading.get_ident()
    assert strategy.pending == 0


def test_ensure_flusher_does_not_start_after_close() -> None:
    strategy = BatchedStorageStrategy(threshold=10, max_buffer_age_s=5.0)
    strategy.close()
    assert strategy._flusher is None

    strategy._ensure_flusher()

    assert strategy._flusher is None


def test_close_retries_lock_after_control_exception() -> None:
    strategy = BatchedStorageStrategy(threshold=10)
    interrupted = KeyboardInterrupt("acquire interrupted")
    lock = Mock()
    lock.acquire.side_effect = [interrupted, True]
    strategy._flush_lock = lock

    with pytest.raises(KeyboardInterrupt) as exc_info:
        strategy.close()

    assert exc_info.value is interrupted
    assert lock.acquire.call_count == 2
    lock.release.assert_called_once_with()


def test_close_preserves_primary_stop_error_when_lock_acquire_breaks() -> None:
    strategy = BatchedStorageStrategy(threshold=10)
    stop_error = RuntimeError("stop signal failed")
    stop = Mock()
    stop.set.side_effect = [stop_error, RuntimeError("stop retry failed")]
    strategy._stop = stop
    lock = Mock()
    lock.acquire.side_effect = RuntimeError("lock broken")
    strategy._flush_lock = lock

    with pytest.raises(RuntimeError) as exc_info:
        strategy.close()

    assert exc_info.value is stop_error
    assert stop.set.call_count == 2
    assert lock.acquire.call_count == 1
    lock.release.assert_not_called()
    assert strategy.pending == 0
