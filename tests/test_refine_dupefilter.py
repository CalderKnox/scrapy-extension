"""Focused regressions for dupefilter ownership and legacy receipt recovery."""

from __future__ import annotations

from typing import Any

import pytest
from scrapy.http import Request
from scrapy.settings import Settings

from scrapy_extension.dupefilter.dupefilter import BackendDupeFilter
from scrapy_extension.dupefilter.filters.base import MembershipFilter
from scrapy_extension.dupefilter.filters.cuckoo_filter import CuckooMembershipFilter
from scrapy_extension.dupefilter.filters.memory_filter import MemoryMembershipFilter


class _AlwaysNewFilter(MembershipFilter):
    """Exact-ish filter that reports every add as newly recorded."""

    def __init__(self) -> None:
        self.items: set[bytes] = set()

    def add(self, item: bytes) -> bool:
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


class _SequenceFingerprinter:
    """Fingerprinter returning predetermined bytes for reused Request objects."""

    def __init__(self, values: list[bytes]) -> None:
        self._values = iter(values)

    def fingerprint(self, request: Request) -> bytes:
        del request
        return next(self._values)


def test_factory_acquired_lease_is_released_even_when_ownership_is_disabled(
    mocker: Any,
) -> None:
    from scrapy_extension.backends.connectors import ConnectionManager

    manager = mocker.Mock(name="acquired-manager")
    lease = mocker.Mock(name="acquired-lease")
    lease.manager = manager
    acquire = mocker.patch.object(
        ConnectionManager,
        "acquire_lease",
        return_value=lease,
    )

    dupefilter = BackendDupeFilter.from_settings(
        Settings({"SCRAPY_BACKEND_TYPE": "redis"}),
        owns_connection_manager=False,
    )

    acquire.assert_called_once_with(backend_type="redis", settings={})
    assert dupefilter.connection_manager is manager

    dupefilter.close("test")

    lease.release.assert_called_once_with()
    manager.close.assert_not_called()


def test_factory_failure_releases_factory_acquired_lease_when_ownership_is_disabled(
    mocker: Any,
) -> None:
    from scrapy_extension.backends.connectors import ConnectionManager

    manager = mocker.Mock(name="acquired-manager")
    lease = mocker.Mock(name="acquired-lease")
    lease.manager = manager
    mocker.patch.object(ConnectionManager, "acquire_lease", return_value=lease)
    original_error = RuntimeError("dupefilter construction failed")
    mocker.patch.object(BackendDupeFilter, "__init__", side_effect=original_error)

    with pytest.raises(RuntimeError) as exc_info:
        BackendDupeFilter.from_settings(
            Settings({"SCRAPY_BACKEND_TYPE": "redis"}),
            owns_connection_manager=False,
        )

    assert exc_info.value is original_error
    lease.release.assert_called_once_with()
    manager.close.assert_not_called()


def test_crawler_factory_failure_releases_factory_acquired_lease(
    mocker: Any,
) -> None:
    from scrapy_extension.backends.connectors import ConnectionManager

    manager = mocker.Mock(name="acquired-manager")
    lease = mocker.Mock(name="acquired-lease")
    lease.manager = manager
    mocker.patch.object(ConnectionManager, "acquire_lease", return_value=lease)
    crawler = mocker.Mock(name="crawler")
    crawler.settings = Settings({"SCRAPY_BACKEND_TYPE": "redis"})
    crawler.stats = mocker.Mock(name="stats")
    original_error = RuntimeError("monitor wiring failed")
    mocker.patch(
        "scrapy_extension.dupefilter.dupefilter.ScrapyStatsMonitor",
        side_effect=original_error,
    )

    with pytest.raises(RuntimeError) as exc_info:
        BackendDupeFilter.from_crawler(crawler)

    assert exc_info.value is original_error
    lease.release.assert_called_once_with()
    manager.close.assert_not_called()


def test_factory_leaves_caller_owned_shared_manager_untouched(mocker: Any) -> None:
    from scrapy_extension.backends.connectors import ConnectionManager

    manager = mocker.Mock(name="shared-manager")
    acquire = mocker.patch.object(
        ConnectionManager,
        "acquire_lease",
        side_effect=AssertionError("shared manager must not be acquired again"),
    )

    dupefilter = BackendDupeFilter.from_settings(
        Settings({"SCRAPY_BACKEND_TYPE": "redis"}),
        connection_manager=manager,
        owns_connection_manager=False,
    )

    acquire.assert_not_called()
    assert dupefilter.connection_manager is manager
    dupefilter.close("test")
    manager.close.assert_not_called()


def test_constructor_keeps_composite_owner_lease_and_manager_unreleased(
    mocker: Any,
) -> None:
    manager = mocker.Mock(name="composite-manager")
    lease = mocker.Mock(name="composite-lease")
    lease.manager = manager
    dupefilter = BackendDupeFilter(
        connection_manager=manager,
        membership_filter=MemoryMembershipFilter(maxsize=10),
        owns_connection_manager=False,
        connection_manager_lease=lease,
    )

    dupefilter.close("composite")

    lease.release.assert_not_called()
    manager.close.assert_not_called()
    assert dupefilter._closed is True


def test_interrupted_receipt_publication_grants_allowance_despite_prior_receipt(
    mocker: Any,
) -> None:
    membership = _AlwaysNewFilter()
    dupefilter = BackendDupeFilter(None, membership_filter=membership)
    request = Request("https://example.test/repeated-receipt")

    assert dupefilter.request_seen(request) is False
    assert dupefilter._retry_allowance_slots_reserved == 1

    def interrupt_publication(*_args: object, **_kwargs: object) -> Any:
        raise KeyboardInterrupt("publication interrupted")

    mocker.patch.object(
        dupefilter,
        "_new_legacy_reservation_locked",
        side_effect=interrupt_publication,
    )

    with pytest.raises(KeyboardInterrupt, match="publication interrupted"):
        dupefilter.request_seen(request)

    # The second invocation wrote a marker but never published its own receipt.
    # The earlier pending receipt must not be mistaken for this invocation's
    # receipt: the second slot is converted into one retry allowance.
    assert len(dupefilter._retry_allowances) == 1
    assert dupefilter._retry_allowance_slots_reserved == 1

    assert dupefilter.consume_reservation(request) is True
    assert dupefilter.settle_reservation(request) is True
    assert dupefilter._retry_allowance_slots_reserved == 0


def test_interrupted_after_receipt_publication_does_not_grant_extra_allowance(
    mocker: Any,
) -> None:
    membership = _AlwaysNewFilter()
    dupefilter = BackendDupeFilter(
        None,
        membership_filter=membership,
        fingerprinter=_SequenceFingerprinter([b"first-fp", b"second-fp"]),
    )
    request = Request("https://example.test/reused-request")
    assert dupefilter.request_seen(request) is False

    original = dupefilter._new_legacy_reservation_locked

    def publish_then_interrupt(*args: Any, **kwargs: Any) -> Any:
        original(*args, **kwargs)
        raise KeyboardInterrupt("interrupted after publication")

    mocker.patch.object(
        dupefilter,
        "_new_legacy_reservation_locked",
        side_effect=publish_then_interrupt,
    )

    with pytest.raises(KeyboardInterrupt, match="interrupted after publication"):
        dupefilter.request_seen(request)

    # The second receipt was published and owns its slot; granting a retry
    # allowance as well would double-account the same admission slot.
    assert dupefilter._retry_allowances == {}
    assert dupefilter._retry_allowance_slots_reserved == 2


@pytest.mark.parametrize(
    "maxsize", [True, False, 1.5, float("nan"), float("inf"), "10"]
)
def test_memory_filter_rejects_non_integer_maxsize(maxsize: object) -> None:
    with pytest.raises(TypeError, match="maxsize"):
        MemoryMembershipFilter(maxsize=maxsize)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "capacity", [True, 1.5, float("nan"), float("inf"), "100", None]
)
def test_cuckoo_filter_rejects_non_integer_capacity(capacity: object) -> None:
    with pytest.raises(TypeError, match="capacity"):
        CuckooMembershipFilter(capacity=capacity, error_rate=0.01)  # type: ignore[arg-type]


@pytest.mark.parametrize("error_rate", [True, 1, "0.01", None])
def test_cuckoo_filter_rejects_non_float_error_rate(error_rate: object) -> None:
    with pytest.raises(TypeError, match="error_rate"):
        CuckooMembershipFilter(capacity=100, error_rate=error_rate)  # type: ignore[arg-type]
