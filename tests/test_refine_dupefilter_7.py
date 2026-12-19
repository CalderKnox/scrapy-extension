"""Round-7 regressions for lease publication, release retry, receipt tables."""

from __future__ import annotations

from collections import deque
from typing import Any

import pytest
from scrapy.http import Request

from scrapy_extension.dupefilter.dupefilter import BackendDupeFilter
from scrapy_extension.dupefilter.filters.memory_filter import MemoryMembershipFilter


class _InterruptingThreadMap(dict[int, int]):
    """Thread-count map that injects one asynchronous interruption."""

    def __init__(
        self, *, raise_on_set: bool = False, raise_on_pop: bool = False
    ) -> None:
        super().__init__()
        self._raise_on_set = raise_on_set
        self._raise_on_pop = raise_on_pop
        self._armed = True

    def __setitem__(self, key: int, value: int) -> None:
        super().__setitem__(key, value)
        if self._raise_on_set and self._armed:
            self._armed = False
            raise KeyboardInterrupt("operation admission interrupted")

    def pop(self, key: int, *default: Any) -> Any:
        if self._raise_on_pop and self._armed:
            self._armed = False
            # Interrupt before the mutation so a naive release leaks the entry.
            raise KeyboardInterrupt("operation release interrupted")
        return super().pop(key, *default)


class _CountingMemoryFilter(MemoryMembershipFilter):
    def __init__(self) -> None:
        super().__init__(maxsize=None)
        self.close_calls = 0

    def close(self) -> None:
        self.close_calls += 1
        super().close()


class _InterruptingDeque(deque[Any]):
    def __delitem__(self, index: Any) -> None:
        super().__delitem__(index)
        raise KeyboardInterrupt("receipt table removal interrupted")


def _dupefilter(filter_: MemoryMembershipFilter | None = None) -> BackendDupeFilter:
    return BackendDupeFilter(
        None,
        membership_filter=filter_
        if filter_ is not None
        else MemoryMembershipFilter(maxsize=None),
        owns_connection_manager=False,
    )


def test_admission_publication_interruption_rolls_back_both_counters() -> None:
    dupefilter = _dupefilter()
    dupefilter._active_operation_threads = _InterruptingThreadMap(raise_on_set=True)
    request = Request("https://example.test/admission-interrupted")

    with pytest.raises(KeyboardInterrupt, match="operation admission interrupted"):
        dupefilter.request_seen(request)

    # The shared count and per-thread map must be restored together; a leaked
    # entry would wedge every later lifecycle drain as a re-entered operation.
    assert dupefilter._active_operations == 0
    assert dict(dupefilter._active_operation_threads) == {}

    assert dupefilter.request_seen(request) is False
    assert dupefilter._active_operations == 0
    assert dupefilter.consume_reservation(request) is True
    assert dupefilter.settle_reservation(request) is True
    dupefilter.close("done")
    assert dupefilter._closed is True


def test_release_decrement_interruption_repairs_counts_and_propagates() -> None:
    dupefilter = _dupefilter()
    dupefilter._active_operation_threads = _InterruptingThreadMap(raise_on_pop=True)
    request = Request("https://example.test/release-interrupted")

    with pytest.raises(KeyboardInterrupt, match="operation release interrupted"):
        dupefilter.request_seen(request)

    assert dupefilter._active_operations == 0
    assert dict(dupefilter._active_operation_threads) == {}

    # A leak here would make clear() reject itself as re-entering an active
    # operation on the same thread.
    dupefilter.clear()
    assert dupefilter._lifecycle_state == "new"


def test_interrupted_release_reservation_can_be_retried_by_exact_owner(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    membership = _CountingMemoryFilter()
    dupefilter = _dupefilter(membership)
    dupefilter.open()
    owner = object()
    original_reserve = dupefilter._reserve_release_locked

    def reserve_then_interrupt(
        owner_token: object,
        thread_id: int,
        *,
        attempt_token: object,
        opening_owner: Any = None,
    ) -> bool:
        reserved = original_reserve(
            owner_token,
            thread_id,
            attempt_token=attempt_token,
            opening_owner=opening_owner,
        )
        if reserved:
            raise KeyboardInterrupt("interrupted after release reservation")
        return reserved

    monkeypatch.setattr(dupefilter, "_reserve_release_locked", reserve_then_interrupt)
    with pytest.raises(
        KeyboardInterrupt, match="interrupted after release reservation"
    ):
        dupefilter.release(owner, "first")

    assert dupefilter._lifecycle_state == "closing"
    assert dupefilter._release_in_progress is False
    assert dupefilter._release_thread_id is None
    assert dupefilter._release_attempt_token is None
    assert membership.close_calls == 0

    with pytest.raises(RuntimeError, match="owned by another caller"):
        dupefilter.release(object(), "unrelated")

    monkeypatch.setattr(dupefilter, "_reserve_release_locked", original_reserve)
    dupefilter.release(owner, "retry")
    assert dupefilter._closed is True
    assert membership.close_calls == 1


def test_release_mutation_interruption_abandons_exact_attempt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    membership = _CountingMemoryFilter()
    dupefilter = _dupefilter(membership)
    dupefilter.open()
    owner = object()
    original_set_state = dupefilter._set_lifecycle_state_locked

    def set_state_then_interrupt(state: Any) -> None:
        original_set_state(state)
        if state == "closing":
            raise KeyboardInterrupt("interrupted during release publication")

    monkeypatch.setattr(
        dupefilter, "_set_lifecycle_state_locked", set_state_then_interrupt
    )
    with pytest.raises(
        KeyboardInterrupt, match="interrupted during release publication"
    ):
        dupefilter.release(owner, "first")

    assert dupefilter._release_in_progress is False
    assert dupefilter._release_thread_id is None
    assert dupefilter._release_attempt_token is None
    assert membership.close_calls == 0

    monkeypatch.setattr(dupefilter, "_set_lifecycle_state_locked", original_set_state)
    dupefilter.release(owner, "retry")
    assert dupefilter._closed is True
    assert membership.close_calls == 1


def test_interrupted_receipt_removal_drops_empty_table_key() -> None:
    dupefilter = _dupefilter()
    request = Request("https://example.test/receipt-removal-interrupted")
    assert dupefilter.request_seen(request) is False
    assert dupefilter.consume_reservation(request) is True
    request_id = id(request)
    dupefilter._legacy_handoffs[request_id] = _InterruptingDeque(
        dupefilter._legacy_handoffs[request_id]
    )

    with pytest.raises(KeyboardInterrupt, match="receipt table removal interrupted"):
        dupefilter.settle_reservation(request)

    assert request_id not in dupefilter._legacy_handoffs
    assert dupefilter._retry_allowance_slots_reserved == 0
