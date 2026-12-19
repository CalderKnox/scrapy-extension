"""Round-5 regressions for clear/close lifecycle state ownership."""

from __future__ import annotations

from threading import Event, Thread, current_thread
from typing import Any
from unittest.mock import MagicMock

import pytest
from scrapy.http import Request

from scrapy_extension.dupefilter import dupefilter as dupefilter_module
from scrapy_extension.dupefilter.dupefilter import (
    BackendDupeFilter,
    DupeFilterLifecycleUnavailable,
)
from scrapy_extension.dupefilter.filters.base import MembershipFilter
from scrapy_extension.exceptions.base import BackendOperationTimeout


class _DualBlockingFilter(MembershipFilter):
    """Exact filter whose clear and close can each be held open."""

    def __init__(self) -> None:
        self.items: set[bytes] = set()
        self.clear_started = Event()
        self.clear_release = Event()
        self.close_started = Event()
        self.close_release = Event()
        self.clear_calls = 0
        self.close_calls = 0

    def add(self, item: bytes) -> bool:
        if item in self.items:
            return False
        self.items.add(item)
        return True

    def __contains__(self, item: bytes) -> bool:
        return item in self.items

    def __len__(self) -> int:
        return len(self.items)

    def clear(self) -> None:
        self.clear_calls += 1
        self.clear_started.set()
        if not self.clear_release.wait(timeout=3.0):
            raise RuntimeError("test clear release timed out")
        self.items.clear()

    def close(self) -> None:
        self.close_calls += 1
        self.close_started.set()
        if not self.close_release.wait(timeout=3.0):
            raise RuntimeError("test close release timed out")


def _capture(errors: list[BaseException], call: Any, *args: object) -> None:
    try:
        call(*args)
    except BaseException as exc:  # noqa: BLE001 - test observes outcomes
        errors.append(exc)


def test_clear_wait_failure_keeps_closing_state_for_concurrent_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    membership = MagicMock(spec=MembershipFilter)
    dupefilter = BackendDupeFilter(
        None,
        membership_filter=membership,
        owns_connection_manager=False,
    )
    dupefilter.open()

    clear_wait_entered = Event()
    fail_clear_wait = Event()
    close_waiting_for_clear = Event()
    close_wait_entered = Event()
    release_close_wait = Event()
    real_drain = dupefilter_module.bounded_drain_wait

    def gated_drain(
        condition: Any,
        busy: Any,
        *,
        timeout_s: float,
        operation: str,
    ) -> None:
        thread_name = current_thread().name
        if (
            thread_name == "round5-clear"
            and operation == "backend-dupefilter-quiescence-drain"
        ):
            clear_wait_entered.set()
            while not fail_clear_wait.is_set():
                condition.wait(0.01)
            raise BackendOperationTimeout(operation, timeout_s)
        if operation == "backend-dupefilter-close-clear-drain":
            close_waiting_for_clear.set()
            real_drain(condition, busy, timeout_s=timeout_s, operation=operation)
            return
        if (
            thread_name == "round5-close"
            and operation == "backend-dupefilter-quiescence-drain"
        ):
            close_wait_entered.set()
            while not release_close_wait.is_set():
                condition.wait(0.01)
            return
        real_drain(condition, busy, timeout_s=timeout_s, operation=operation)

    monkeypatch.setattr(dupefilter_module, "bounded_drain_wait", gated_drain)

    clear_errors: list[BaseException] = []
    clear_thread = Thread(
        target=_capture,
        args=(clear_errors, dupefilter.clear),
        name="round5-clear",
    )
    clear_thread.start()
    assert clear_wait_entered.wait(timeout=2.0)

    close_errors: list[BaseException] = []
    close_thread = Thread(
        target=_capture,
        args=(close_errors, dupefilter.close, "teardown"),
        name="round5-close",
    )
    close_thread.start()
    assert close_waiting_for_clear.wait(timeout=2.0)
    assert dupefilter._lifecycle_state == "closing"

    fail_clear_wait.set()
    clear_thread.join(timeout=2.0)
    assert not clear_thread.is_alive()
    assert len(clear_errors) == 1
    assert isinstance(clear_errors[0], BackendOperationTimeout)
    assert close_wait_entered.wait(timeout=2.0)

    # Clear failed before touching the filter, but the pending close already
    # published CLOSING; restoring the pre-clear state must not reopen admission.
    assert dupefilter._lifecycle_state == "closing"
    with pytest.raises(DupeFilterLifecycleUnavailable):
        dupefilter.request_seen(Request("https://example.test/clear-close-window"))
    membership.clear.assert_not_called()

    release_close_wait.set()
    close_thread.join(timeout=2.0)
    assert not close_thread.is_alive()
    assert close_errors == []
    assert dupefilter._lifecycle_state == "closed"
    membership.close.assert_called_once_with()


def test_retried_close_preserves_close_request_over_concurrent_clear(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    membership = _DualBlockingFilter()
    dupefilter = BackendDupeFilter(
        None,
        membership_filter=membership,
        owns_connection_manager=False,
    )
    dupefilter.open()

    clear_errors: list[BaseException] = []
    clear_thread = Thread(
        target=_capture,
        args=(clear_errors, dupefilter.clear),
        name="round5-clear-retry",
    )
    clear_thread.start()
    assert membership.clear_started.wait(timeout=2.0)

    real_drain = dupefilter_module.bounded_drain_wait
    close_clear_waits = 0
    second_close_waiting = Event()

    def gated_drain(
        condition: Any,
        busy: Any,
        *,
        timeout_s: float,
        operation: str,
    ) -> None:
        nonlocal close_clear_waits
        if operation == "backend-dupefilter-close-clear-drain":
            close_clear_waits += 1
            if close_clear_waits == 1:
                raise BackendOperationTimeout(operation, timeout_s)
            second_close_waiting.set()
        real_drain(condition, busy, timeout_s=timeout_s, operation=operation)

    monkeypatch.setattr(dupefilter_module, "bounded_drain_wait", gated_drain)

    first_close_errors: list[BaseException] = []
    first_close = Thread(
        target=_capture,
        args=(first_close_errors, dupefilter.close, "first"),
        name="round5-first-close",
    )
    first_close.start()
    first_close.join(timeout=2.0)
    assert not first_close.is_alive()
    assert len(first_close_errors) == 1
    assert isinstance(first_close_errors[0], BackendOperationTimeout)
    assert dupefilter._lifecycle_state == "closing"
    assert membership.close_calls == 0

    second_close_errors: list[BaseException] = []
    second_close = Thread(
        target=_capture,
        args=(second_close_errors, dupefilter.close, "retry"),
        name="round5-second-close",
    )
    second_close.start()
    assert second_close_waiting.wait(timeout=2.0)

    # A retried close is still waiting on the same clear. When that clear ends,
    # it must keep CLOSING rather than restoring OPEN while close is in flight.
    membership.clear_release.set()
    clear_thread.join(timeout=2.0)
    assert not clear_thread.is_alive()
    assert clear_errors == []
    assert membership.close_started.wait(timeout=2.0)

    assert dupefilter._lifecycle_state == "closing"
    with pytest.raises(DupeFilterLifecycleUnavailable):
        dupefilter.request_seen(Request("https://example.test/retry-close-window"))

    membership.close_release.set()
    second_close.join(timeout=2.0)
    assert not second_close.is_alive()
    assert second_close_errors == []
    assert dupefilter._lifecycle_state == "closed"
    assert membership.close_calls == 1
