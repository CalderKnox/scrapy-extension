"""Round-6 regressions for legacy receipt move and slot-release atomicity."""

from __future__ import annotations

from typing import Any

import pytest
from scrapy.http import Request

from scrapy_extension.dupefilter.dupefilter import BackendDupeFilter
from scrapy_extension.dupefilter.filters.memory_filter import MemoryMembershipFilter


def _dupefilter() -> BackendDupeFilter:
    return BackendDupeFilter(
        None,
        membership_filter=MemoryMembershipFilter(maxsize=None),
        owns_connection_manager=False,
    )


def test_consume_interruption_restores_pending_receipt_and_slot_ownership(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dupefilter = _dupefilter()
    request = Request("https://example.test/consume-interrupted")
    assert dupefilter.request_seen(request) is False
    assert dupefilter._retry_allowance_slots_reserved == 1

    original = dupefilter._discard_retired_request
    interrupt = KeyboardInterrupt("consume interrupted after pending removal")

    def interrupt_cleanup(_request: object) -> None:
        raise interrupt

    monkeypatch.setattr(dupefilter, "_discard_retired_request", interrupt_cleanup)
    with pytest.raises(KeyboardInterrupt) as raised:
        dupefilter.consume_reservation(request)
    assert raised.value is interrupt

    # The receipt never vanished between tables: it is still selectable as a
    # pending receipt, its slot ownership is intact, and the weak pending index
    # still tracks the Request.
    assert request in dupefilter._pending_reservations
    assert dupefilter._legacy_handoffs == {}
    assert len(dupefilter._legacy_reservations[id(request)]) == 1
    assert dupefilter._retry_allowance_slots_reserved == 1
    assert not dupefilter._retry_allowances

    monkeypatch.setattr(dupefilter, "_discard_retired_request", original)
    assert dupefilter.consume_reservation(request) is True
    assert dupefilter.settle_reservation(request) is True
    assert dupefilter._retry_allowance_slots_reserved == 0
    assert not dupefilter._legacy_reservations
    assert not dupefilter._legacy_handoffs


def test_legacy_receipt_removal_releases_slot_owner_before_table_cleanup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dupefilter = _dupefilter()
    request = Request("https://example.test/removal-interrupted")
    assert dupefilter.request_seen(request) is False
    assert dupefilter.consume_reservation(request) is True
    assert dupefilter._retry_allowance_slots_reserved == 1

    original = dupefilter._discard_pending_request
    interrupt = KeyboardInterrupt("pending index cleanup interrupted")

    def interrupt_cleanup(_request: object) -> None:
        raise interrupt

    monkeypatch.setattr(dupefilter, "_discard_pending_request", interrupt_cleanup)
    with pytest.raises(KeyboardInterrupt) as raised:
        dupefilter.settle_reservation(request)
    assert raised.value is interrupt

    # The receipt is already gone, so its admission-slot ownership must have
    # been released first; otherwise the slot would leak until a transition.
    assert dupefilter._retry_allowance_slots_reserved == 0
    assert not dupefilter._legacy_reservations
    assert not dupefilter._legacy_handoffs
    assert dupefilter.request_seen(request.replace()) is True


def test_interrupted_publication_with_handoff_receipt_keeps_slot_owner(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dupefilter = _dupefilter()
    request = Request("https://example.test/publication-handoff")
    original_publish = dupefilter._new_legacy_reservation_locked
    interrupt = KeyboardInterrupt("publication interrupted after consume")

    def publish_then_consume(*args: Any, **kwargs: Any) -> Any:
        original_publish(*args, **kwargs)
        # Simulate a concurrent consume_reservation moving the published
        # receipt to the handoff table before the interrupted invocation's
        # compensation runs.
        assert dupefilter.consume_reservation(request) is True
        raise interrupt

    monkeypatch.setattr(
        dupefilter,
        "_new_legacy_reservation_locked",
        publish_then_consume,
    )
    with pytest.raises(KeyboardInterrupt) as raised:
        dupefilter.request_seen(request)
    assert raised.value is interrupt

    # The handoff receipt already owns the invocation's slot, so compensation
    # must not also grant a retry allowance for the same admission.
    assert not dupefilter._retry_allowances
    assert dupefilter._retry_allowance_slots_reserved == 1
    assert not dupefilter._legacy_add_intents
    assert len(dupefilter._legacy_handoffs[id(request)]) == 1

    assert dupefilter.settle_reservation(request) is True
    assert dupefilter._retry_allowance_slots_reserved == 0
    assert dupefilter.request_seen(request.replace()) is True
