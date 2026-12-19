"""Round-3 regressions for dupefilter slot ownership and weakref safety."""

from __future__ import annotations

from typing import Any

import pytest
from scrapy.http import Request

from scrapy_extension.dupefilter.dupefilter import BackendDupeFilter
from scrapy_extension.dupefilter.filters.base import FilterFull, MembershipFilter
from scrapy_extension.exceptions import BackendConnectionError


class _ExactFilter(MembershipFilter):
    def __init__(self) -> None:
        self.items: set[bytes] = set()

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
        self.items.clear()

    def remove(self, item: bytes) -> bool:
        if item in self.items:
            self.items.remove(item)
            return True
        return False


class _ModeFilter(MembershipFilter):
    def __init__(self, mode: str) -> None:
        self.mode = mode

    def add(self, item: bytes) -> bool:
        del item
        if self.mode == "duplicate":
            return False
        if self.mode == "filter_full":
            raise FilterFull("synthetic full filter")
        if self.mode == "backend_error":
            raise BackendConnectionError("secret backend detail")
        if self.mode == "not_supported":
            raise NotImplementedError
        return True

    def __contains__(self, item: bytes) -> bool:
        del item
        return False

    def __len__(self) -> int:
        return 0

    def clear(self) -> None:
        pass

    def remove(self, item: bytes) -> bool:
        del item
        return False


class _FixedFingerprinter:
    def __init__(self, value: bytes = b"fixed-fingerprint") -> None:
        self.value = value

    def fingerprint(self, request: object) -> bytes:
        del request
        return self.value


class _NonWeakReferenceableRequest:
    """Duck-typed request that cannot participate in a WeakSet/weakref."""

    __slots__ = ()


@pytest.mark.parametrize("operation", ["settle", "forget", "clear"])
def test_non_weakrefable_request_legacy_lifecycle_does_not_fail(
    operation: str,
) -> None:
    membership = _ExactFilter()
    dupefilter = BackendDupeFilter(
        None,
        membership_filter=membership,
        fingerprinter=_FixedFingerprinter(b"non-weak-fp"),
        owns_connection_manager=False,
    )
    request: Any = _NonWeakReferenceableRequest()

    assert dupefilter.request_seen(request) is False
    assert dupefilter._retry_allowance_slots_reserved == 1
    assert dupefilter.consume_reservation(request) is True

    if operation == "settle":
        assert dupefilter.settle_reservation(request) is True
    elif operation == "forget":
        dupefilter.forget(request)
        assert not membership.items
    else:
        dupefilter.clear()

    assert dupefilter._retry_allowance_slots_reserved == 0
    assert not dupefilter._legacy_reservations
    assert not dupefilter._legacy_handoffs
    assert not dupefilter._pending_reservations
    assert not dupefilter._active_monitor_requests


@pytest.mark.parametrize(
    "mode",
    ["duplicate", "filter_full", "backend_error", "not_supported"],
)
def test_interruption_after_slot_release_does_not_grant_spurious_allowance(
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
) -> None:
    membership = _ModeFilter(mode)
    dupefilter = BackendDupeFilter(
        None,
        membership_filter=membership,
        owns_connection_manager=False,
    )
    original_release = dupefilter._release_retry_allowance_slot

    def release_then_interrupt(*args: object, **kwargs: object) -> None:
        original_release(*args, **kwargs)  # type: ignore[arg-type]
        raise KeyboardInterrupt("interrupted after slot release")

    monkeypatch.setattr(
        dupefilter,
        "_release_retry_allowance_slot",
        release_then_interrupt,
    )
    request = Request("https://example.test/release-interrupt")

    with pytest.raises(KeyboardInterrupt, match="interrupted after slot release"):
        dupefilter.request_seen(request)

    assert dupefilter._retry_allowances == {}
    assert dupefilter._retry_allowance_slots_reserved == 0
    assert not dupefilter._legacy_reservations
    assert not dupefilter._legacy_add_intents


def test_interruption_after_allowance_consumption_restores_retry_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    membership = _ExactFilter()
    dupefilter = BackendDupeFilter(
        None,
        membership_filter=membership,
        fingerprinter=_FixedFingerprinter(b"consume-fp"),
        owns_connection_manager=False,
    )
    request = Request("https://example.test/consume-interrupt")
    encoded_fingerprint = dupefilter.request_fingerprint(request).encode()
    assert dupefilter._grant_retry_allowance(encoded_fingerprint)
    original_consume = dupefilter._consume_retry_allowance
    consumed: list[bool] = []

    def consume_then_interrupt(*args: object, **kwargs: object) -> bool:
        result = original_consume(*args, **kwargs)  # type: ignore[arg-type]
        consumed.append(result)
        if result:
            raise KeyboardInterrupt("interrupted after allowance consumption")
        return result

    monkeypatch.setattr(
        dupefilter,
        "_consume_retry_allowance",
        consume_then_interrupt,
    )
    with pytest.raises(
        KeyboardInterrupt,
        match="interrupted after allowance consumption",
    ):
        dupefilter.request_seen(request)

    assert consumed == [True]
    # The consumed allowance was converted back to its retry slot by the
    # interrupted invocation's compensation, so no recovery path was lost.
    assert encoded_fingerprint in dupefilter._retry_allowances
    assert dupefilter._retry_allowance_slots_reserved == 0
    assert not dupefilter._legacy_reservations

    monkeypatch.setattr(dupefilter, "_consume_retry_allowance", original_consume)
    assert dupefilter.request_seen(request) is False
    assert encoded_fingerprint not in dupefilter._retry_allowances
    # The successful retry now owns the admission slot until it is settled.
    assert dupefilter._retry_allowance_slots_reserved == 1
    assert dupefilter.consume_reservation(request) is True
    assert dupefilter.settle_reservation(request) is True
    assert dupefilter._retry_allowance_slots_reserved == 0
