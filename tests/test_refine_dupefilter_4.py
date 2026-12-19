"""Round-4 regressions for forget across clear boundaries and interruption."""

from __future__ import annotations

from contextlib import contextmanager
from threading import Event, Thread
from typing import Any

import pytest
from scrapy.http import Request

from scrapy_extension.dupefilter.dupefilter import BackendDupeFilter
from scrapy_extension.dupefilter.filters.base import MembershipFilter
from scrapy_extension.dupefilter.filters.memory_filter import MemoryMembershipFilter
from scrapy_extension.exceptions import BackendConnectionError


class _GatedClearFilter(MembershipFilter):
    """Exact filter whose clear can be held open and optionally fail."""

    def __init__(self, *, fail: bool) -> None:
        self.items: set[bytes] = set()
        self._fail = fail
        self.clear_started = Event()
        self.clear_release = Event()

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
        self.clear_started.set()
        assert self.clear_release.wait(timeout=2.0)
        if self._fail:
            raise BackendConnectionError("transient clear failure")
        self.items.clear()

    def remove(self, item: bytes) -> bool:
        if item not in self.items:
            return False
        self.items.remove(item)
        return True


def test_forget_waits_for_failed_clear_and_removes_retained_marker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    membership = _GatedClearFilter(fail=True)
    dupefilter = BackendDupeFilter(
        None,
        membership_filter=membership,
        owns_connection_manager=False,
    )
    request = Request("https://example.test/forget-during-failing-clear")
    assert dupefilter.request_seen(request) is False

    original_admit = dupefilter._admit_operation
    forget_gate_entered = Event()
    allow_forget_admission = Event()
    forget_admitted = Event()

    @contextmanager
    def gated_admit(operation: str, *, reservation: Any = None):
        if operation == "forget":
            forget_gate_entered.set()
            assert allow_forget_admission.wait(timeout=2.0)
            with original_admit(operation, reservation=reservation) as lease:
                forget_admitted.set()
                yield lease
        else:
            with original_admit(operation, reservation=reservation) as lease:
                yield lease

    monkeypatch.setattr(dupefilter, "_admit_operation", gated_admit)

    forget_errors: list[BaseException] = []
    clear_errors: list[BaseException] = []
    clear_done = Event()

    def run_forget() -> None:
        try:
            assert dupefilter.consume_reservation(request) is True
            dupefilter.forget(request)
        except BaseException as exc:  # noqa: BLE001 - test observes outcomes
            forget_errors.append(exc)

    def run_clear() -> None:
        try:
            dupefilter.clear()
        except BaseException as exc:  # noqa: BLE001 - test observes outcomes
            clear_errors.append(exc)
        finally:
            clear_done.set()

    forget_thread = Thread(target=run_forget, name="dupefilter-forget")
    forget_thread.start()
    assert forget_gate_entered.wait(timeout=2.0)

    clear_thread = Thread(target=run_clear, name="dupefilter-clear")
    clear_thread.start()
    assert membership.clear_started.wait(timeout=2.0)
    assert dupefilter._lifecycle_state == "clearing"

    allow_forget_admission.set()
    # A fixed forget waits on the clear boundary; the legacy path immediately
    # discards its receipt here. Either way release the clear callback after
    # giving the admission attempt a chance to observe CLEARING.
    forget_admitted.wait(timeout=0.5)
    membership.clear_release.set()

    forget_thread.join(timeout=2.0)
    clear_thread.join(timeout=2.0)
    assert not forget_thread.is_alive()
    assert not clear_thread.is_alive()
    assert clear_done.is_set()
    assert len(clear_errors) == 1
    assert isinstance(clear_errors[0], BackendConnectionError)
    assert forget_errors == []

    # The clear failed, so the marker survived; the delayed forget must have
    # removed it rather than dropping its recovery receipt at the boundary.
    assert membership.items == set()
    assert not dupefilter._legacy_reservations
    assert not dupefilter._legacy_handoffs
    assert not dupefilter._retry_allowances
    assert dupefilter._retry_allowance_slots_reserved == 0
    assert dupefilter.request_seen(request.replace()) is False


def test_forget_waiting_across_successful_clear_keeps_new_generation_marker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    membership = _GatedClearFilter(fail=False)
    dupefilter = BackendDupeFilter(
        None,
        membership_filter=membership,
        owns_connection_manager=False,
    )
    request = Request("https://example.test/forget-during-successful-clear")
    assert dupefilter.request_seen(request) is False

    original_admit = dupefilter._admit_operation
    forget_gate_entered = Event()
    allow_forget_admission = Event()
    forget_admitted = Event()

    @contextmanager
    def gated_admit(operation: str, *, reservation: Any = None):
        if operation == "forget":
            forget_gate_entered.set()
            assert allow_forget_admission.wait(timeout=2.0)
        with original_admit(operation, reservation=reservation) as lease:
            if operation == "forget":
                forget_admitted.set()
            yield lease

    monkeypatch.setattr(dupefilter, "_admit_operation", gated_admit)

    forget_errors: list[BaseException] = []

    def run_forget() -> None:
        try:
            assert dupefilter.consume_reservation(request) is True
            dupefilter.forget(request)
        except BaseException as exc:  # noqa: BLE001 - test observes outcomes
            forget_errors.append(exc)

    forget_thread = Thread(target=run_forget, name="dupefilter-forget")
    forget_thread.start()
    assert forget_gate_entered.wait(timeout=2.0)

    clear_thread = Thread(target=dupefilter.clear, name="dupefilter-clear")
    clear_thread.start()
    assert membership.clear_started.wait(timeout=2.0)
    allow_forget_admission.set()
    # While CLEARING is in flight, forget must not be admitted (and must not
    # drop its receipt); it resumes only after the boundary resolves.
    assert not forget_admitted.wait(timeout=0.2)
    membership.clear_release.set()
    clear_thread.join(timeout=2.0)
    assert not clear_thread.is_alive()
    assert dupefilter._lifecycle_state == "new"

    forget_thread.join(timeout=2.0)
    assert not forget_thread.is_alive()
    assert forget_errors == []

    replacement = request.replace()
    assert dupefilter.request_seen(replacement) is False
    # The old-generation forget became a stale no-op after the successful clear
    # and cannot delete the replacement generation's marker.
    assert dupefilter.request_seen(request.replace()) is True


def test_forget_admission_interruption_releases_settling_receipt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    membership = MemoryMembershipFilter(maxsize=None)
    dupefilter = BackendDupeFilter(
        None,
        membership_filter=membership,
        owns_connection_manager=False,
    )
    request = Request("https://example.test/forget-interrupted-admission")
    assert dupefilter.request_seen(request) is False
    assert dupefilter.consume_reservation(request) is True

    original_admit = dupefilter._admit_operation

    def interrupt_forget_admission(operation: str, *, reservation: Any = None):
        if operation == "forget":
            raise KeyboardInterrupt("forget admission interrupted")
        return original_admit(operation, reservation=reservation)

    monkeypatch.setattr(dupefilter, "_admit_operation", interrupt_forget_admission)
    with pytest.raises(KeyboardInterrupt, match="forget admission interrupted"):
        dupefilter.forget(request)

    assert len(membership) == 1
    assert dupefilter._retry_allowance_slots_reserved == 1

    monkeypatch.setattr(dupefilter, "_admit_operation", original_admit)
    dupefilter.forget(request)

    assert len(membership) == 0
    assert dupefilter._retry_allowance_slots_reserved == 0
    assert not dupefilter._legacy_reservations
    assert not dupefilter._legacy_handoffs
    assert not dupefilter._retry_allowances
    assert dupefilter.request_seen(request.replace()) is False


def test_clear_cleanup_interruption_restores_lifecycle_for_retry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    membership = MemoryMembershipFilter(maxsize=None)
    dupefilter = BackendDupeFilter(
        None,
        membership_filter=membership,
        owns_connection_manager=False,
    )
    dupefilter.open()
    assert membership.add(b"stale-marker") is True

    original_clear_retry_allowances = dupefilter._clear_retry_allowances

    def interrupt_retirement(*args: Any, **kwargs: Any) -> None:
        del args, kwargs
        raise KeyboardInterrupt("clear cleanup interrupted")

    monkeypatch.setattr(
        dupefilter,
        "_clear_retry_allowances",
        interrupt_retirement,
    )
    with pytest.raises(KeyboardInterrupt, match="clear cleanup interrupted"):
        dupefilter.clear()

    assert len(membership) == 0
    assert dupefilter._lifecycle_state == "open"
    assert dupefilter._clear_in_progress is False
    assert dupefilter._lifecycle_transition_thread_id is None

    monkeypatch.setattr(
        dupefilter,
        "_clear_retry_allowances",
        original_clear_retry_allowances,
    )
    dupefilter.clear()
    assert dupefilter._lifecycle_state == "open"
    assert dupefilter.request_seen(Request("https://example.test/after-clear")) is False
