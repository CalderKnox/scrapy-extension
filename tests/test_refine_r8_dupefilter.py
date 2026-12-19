"""Round-8 regressions for epoch capture, retirement, and validation edges."""

from __future__ import annotations

import threading
import traceback
from collections import deque
from typing import Any

import pytest
from scrapy.http import Request
from scrapy.settings import Settings

from scrapy_extension.dupefilter.dupefilter import BackendDupeFilter
from scrapy_extension.dupefilter.filters.base import MembershipFilter
from scrapy_extension.dupefilter.filters.memory_filter import MemoryMembershipFilter
from scrapy_extension.exceptions import ConfigurationError


class _PreferredCapacityFilter(MembershipFilter):
    """Expose configured capacity while poisoning the legacy fallback property."""

    def __init__(self, configured_capacity: int | None) -> None:
        self._items: set[bytes] = set()
        self._configured_capacity = configured_capacity

    @property
    def saturation(self) -> float:
        return len(self._items) / 4.0

    @property
    def configured_capacity(self) -> int | None:
        return self._configured_capacity

    @property
    def capacity(self) -> int:
        raise RuntimeError("capacity fallback must remain lazy")

    def add(self, item: bytes) -> bool:
        before = len(self._items)
        self._items.add(item)
        return len(self._items) != before

    def __contains__(self, item: bytes) -> bool:
        return item in self._items

    def __len__(self) -> int:
        return len(self._items)

    def clear(self) -> None:
        self._items.clear()


class _SaturationMonitor:
    def __init__(self) -> None:
        self.events: list[tuple[str, tuple[object, ...]]] = []

    def on_dedup_miss(self, *args: object) -> None:
        self.events.append(("miss", args))

    def on_filter_saturation(self, *args: object) -> None:
        self.events.append(("saturation", args))


class _GatedCondition:
    """Pause one target thread immediately before it acquires the lifecycle lock."""

    def __init__(self, inner: Any, target_thread_name: str) -> None:
        self._inner = inner
        self._target_thread_name = target_thread_name
        self._armed = True
        self.entered = threading.Event()
        self.release = threading.Event()

    def __enter__(self) -> Any:
        if self._armed and threading.current_thread().name == self._target_thread_name:
            self._armed = False
            self.entered.set()
            if not self.release.wait(timeout=3.0):
                raise RuntimeError("test lifecycle gate timed out")
        return self._inner.__enter__()

    def __exit__(self, *exc_info: Any) -> Any:
        return self._inner.__exit__(*exc_info)

    def wait(self, timeout: float | None = None) -> bool:
        return self._inner.wait(timeout)

    def notify(self, n: int = 1) -> None:
        return self._inner.notify(n)

    def notify_all(self) -> None:
        return self._inner.notify_all()


def _dupefilter(
    filter_: MemoryMembershipFilter | None = None,
    *,
    clear_on_open: bool = False,
) -> BackendDupeFilter:
    return BackendDupeFilter(
        None,
        membership_filter=filter_
        if filter_ is not None
        else MemoryMembershipFilter(maxsize=None),
        clear_on_open=clear_on_open,
        owns_connection_manager=False,
    )


def _capture(errors: list[BaseException], call: Any, *args: object) -> None:
    try:
        call(*args)
    except BaseException as exc:  # noqa: BLE001 - test observes outcomes
        errors.append(exc)


class _InterruptingClearWeakSet:
    """Effect-then-raise wrapper for the pending-request weak index."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner
        self._armed = True

    def clear(self) -> None:
        self._inner.clear()
        if self._armed:
            self._armed = False
            raise KeyboardInterrupt("pending index clear interrupted")

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


class _InterruptingRemoveList(list[Any]):
    """Effect-then-raise list whose ``remove`` interrupts retirement."""

    def remove(self, value: Any) -> None:
        super().remove(value)
        raise KeyboardInterrupt("intent retirement interrupted")


class _InterruptingDeleteDict(dict[int, Any]):
    """Raise before deleting one exact key on the first attempt only."""

    def __init__(self, target_key: int) -> None:
        super().__init__()
        self._target_key = target_key
        self._armed = True

    def __delitem__(self, key: int) -> None:
        if self._armed and key == self._target_key:
            self._armed = False
            raise KeyboardInterrupt("receipt index deletion interrupted")
        super().__delitem__(key)


class _CountingMemoryFilter(MemoryMembershipFilter):
    def __init__(self) -> None:
        super().__init__(maxsize=None)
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


class _InterruptingClearDeque(deque[Any]):
    def __init__(self, values: Any) -> None:
        super().__init__(values)
        self._armed = True

    def clear(self) -> None:
        if self._armed:
            self._armed = False
            raise KeyboardInterrupt("monitor FIFO clear interrupted")
        super().clear()


class _HostileStrategy:
    repr_calls = 0

    def __repr__(self) -> str:
        type(self).repr_calls += 1
        raise RuntimeError("repr must not be called")

    def __str__(self) -> str:
        type(self).repr_calls += 1
        raise RuntimeError("str must not be called")


class _HostileKey(str):
    def replace(self, *args: object, **kwargs: object) -> str:
        raise RuntimeError("str subclass protocol must not be dispatched")


def test_transactional_reservation_uses_epoch_captured_under_lock() -> None:
    dupefilter = _dupefilter()
    gated = _GatedCondition(dupefilter._lifecycle_condition, "epoch-race")
    dupefilter._lifecycle_condition = gated  # type: ignore[assignment]
    request = Request("https://example.test/epoch-race")
    decisions: list[Any] = []
    errors: list[BaseException] = []

    def decide() -> None:
        try:
            decisions.append(
                dupefilter.request_seen_with_reservation(request, object())
            )
        except BaseException as exc:  # noqa: BLE001 - test observes outcomes
            errors.append(exc)

    worker = threading.Thread(target=decide, name="epoch-race")
    worker.start()
    assert gated.entered.wait(timeout=2.0)

    # The request thread has inspected a pre-open state (NEW, epoch 0) and is
    # paused before acquiring the lifecycle lock. Open completes and advances
    # the epoch before the request is admitted.
    dupefilter.open()
    assert dupefilter._reservation_epoch == 1
    gated.release.set()
    worker.join(timeout=2.0)
    assert not worker.is_alive()
    assert errors == []
    assert len(decisions) == 1
    decision = decisions[0]
    assert decision.seen is False
    assert decision.reservation is not None
    assert decision.reservation.epoch == 1

    dupefilter.commit_reservation(decision.reservation)
    assert dupefilter.request_seen_with_reservation(
        Request("https://example.test/epoch-race")
    ).seen
    dupefilter.close("epoch-test")


def test_legacy_add_intent_registration_interruption_cleans_table() -> None:
    dupefilter = _dupefilter()
    request = Request("https://example.test/intent-registration-interrupted")
    original = dupefilter._register_legacy_add_intent_locked
    errors: list[BaseException] = []

    def register_then_interrupt(*args: Any, **kwargs: Any) -> Any:
        intent = original(*args, **kwargs)
        raise KeyboardInterrupt("intent registration interrupted")

    dupefilter._register_legacy_add_intent_locked = (  # type: ignore[method-assign]
        register_then_interrupt
    )
    _capture(errors, dupefilter.request_seen, request)
    assert len(errors) == 1
    assert isinstance(errors[0], KeyboardInterrupt)
    assert dupefilter._legacy_add_intents == {}
    assert dupefilter._retry_allowance_slots_reserved == 0
    assert not dupefilter._retry_allowances
    assert not dupefilter._legacy_reservations

    dupefilter._register_legacy_add_intent_locked = original  # type: ignore[method-assign]
    assert dupefilter.request_seen(request) is False
    assert dupefilter.consume_reservation(request) is True
    assert dupefilter.settle_reservation(request) is True
    dupefilter.close("intent-test")


def test_interrupted_intent_retirement_drops_empty_table_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dupefilter = _dupefilter()
    request = Request("https://example.test/intent-retirement-interrupted")
    original_register = dupefilter._register_legacy_add_intent_locked

    def register_with_interrupting_list(*args: Any, **kwargs: Any) -> Any:
        intent = original_register(*args, **kwargs)
        request_id = id(request)
        dupefilter._legacy_add_intents[request_id] = _InterruptingRemoveList(
            dupefilter._legacy_add_intents[request_id]
        )
        return intent

    monkeypatch.setattr(
        dupefilter,
        "_register_legacy_add_intent_locked",
        register_with_interrupting_list,
    )
    with pytest.raises(KeyboardInterrupt, match="intent retirement interrupted"):
        dupefilter.request_seen(request)

    assert dupefilter._legacy_add_intents == {}
    # The marker was published before the interrupted retirement; its receipt
    # still owns the admission slot and remains settleable.
    assert dupefilter._retry_allowance_slots_reserved == 1
    assert dupefilter.consume_reservation(request) is True
    assert dupefilter.settle_reservation(request) is True
    assert dupefilter._retry_allowance_slots_reserved == 0


def test_clear_retirement_interruption_completes_epoch_retirement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    filter_ = _CountingMemoryFilter()
    dupefilter = _dupefilter(filter_)
    dupefilter.open()
    legacy_request = Request("https://example.test/retire-legacy")
    assert dupefilter.request_seen(legacy_request) is False
    transactional_request = Request("https://example.test/retire-transaction")
    decision = dupefilter.request_seen_with_reservation(transactional_request)
    assert decision.reservation is not None
    dupefilter.commit_volatile_reservation(decision.reservation)
    assert dupefilter._volatile_fingerprints

    dupefilter._pending_reservations = _InterruptingClearWeakSet(
        dupefilter._pending_reservations
    )
    with pytest.raises(KeyboardInterrupt, match="pending index clear interrupted"):
        dupefilter.clear()

    # Retirement completed before the interruption was re-raised: the epoch
    # advanced exactly once for this clear (open already advanced it once).
    assert dupefilter._reservation_epoch == 2
    assert dupefilter._retry_allowance_slots_reserved == 0
    assert not dupefilter._retry_allowances
    assert dupefilter._legacy_reservations == {}
    assert dupefilter._legacy_handoffs == {}
    assert dupefilter._legacy_add_intents == {}
    assert dupefilter._active_reservations == {}
    assert dupefilter._reservations_by_owner == {}
    assert dupefilter._volatile_fingerprints == {}
    assert dupefilter._lifecycle_state == "open"
    assert dupefilter._clear_in_progress is False
    assert dupefilter._lifecycle_transition_thread_id is None
    assert filter_.clear_calls == 1


def test_reservation_discard_interruption_repairs_both_indexes() -> None:
    dupefilter = _dupefilter()
    request = Request("https://example.test/discard-interrupted")
    owner = object()
    decision = dupefilter.request_seen_with_reservation(request, owner)
    reservation = decision.reservation
    assert reservation is not None
    dupefilter._reservations_by_owner = _InterruptingDeleteDict(id(owner))
    # Copy the live reservation back into the replacement mapping.
    dupefilter._reservations_by_owner[id(owner)] = reservation

    with pytest.raises(KeyboardInterrupt, match="receipt index deletion interrupted"):
        dupefilter.rollback_reservation(reservation)

    assert dupefilter._active_reservations == {}
    assert dupefilter._reservations_by_owner == {}
    assert dupefilter._active_operations == 0
    assert dict(dupefilter._active_operation_threads) == {}


def test_open_initial_state_interruption_restores_retryable_new_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    filter_ = _CountingMemoryFilter()
    dupefilter = _dupefilter(filter_)
    original_set_state = dupefilter._set_lifecycle_state_locked
    armed = True

    def set_then_interrupt(state: Any) -> None:
        nonlocal armed
        original_set_state(state)
        if state == "opening" and armed:
            armed = False
            raise KeyboardInterrupt("opening state interrupted")

    monkeypatch.setattr(dupefilter, "_set_lifecycle_state_locked", set_then_interrupt)
    with pytest.raises(KeyboardInterrupt, match="opening state interrupted"):
        dupefilter.open()

    assert dupefilter._lifecycle_state == "new"
    assert dupefilter._open_owner_token is None
    assert dupefilter._opening is False
    assert filter_.open_calls == 0

    monkeypatch.setattr(dupefilter, "_set_lifecycle_state_locked", original_set_state)
    dupefilter.open()
    assert dupefilter._lifecycle_state == "open"
    dupefilter.close("open-state-test")


def test_open_post_clear_interruption_closes_filter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    filter_ = _CountingMemoryFilter()
    dupefilter = _dupefilter(filter_, clear_on_open=True)
    original = dupefilter._clear_retry_allowances
    calls = 0

    def interrupt_post_clear(*args: Any, **kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        if calls == 2:
            raise KeyboardInterrupt("post-clear retirement interrupted")
        return original(*args, **kwargs)

    monkeypatch.setattr(dupefilter, "_clear_retry_allowances", interrupt_post_clear)
    with pytest.raises(KeyboardInterrupt, match="post-clear retirement interrupted"):
        dupefilter.open()

    assert filter_.open_calls == 1
    assert filter_.clear_calls == 1
    assert filter_.close_calls == 1
    assert dupefilter._lifecycle_state == "closed"
    assert dupefilter._closed is True
    assert dupefilter._open_owner_token is None


def test_clear_initial_state_interruption_restores_retryable_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dupefilter = _dupefilter()
    dupefilter.open()
    original_set_state = dupefilter._set_lifecycle_state_locked
    armed = True

    def set_then_interrupt(state: Any) -> None:
        nonlocal armed
        original_set_state(state)
        if state == "clearing" and armed:
            armed = False
            raise KeyboardInterrupt("clearing state interrupted")

    monkeypatch.setattr(dupefilter, "_set_lifecycle_state_locked", set_then_interrupt)
    with pytest.raises(KeyboardInterrupt, match="clearing state interrupted"):
        dupefilter.clear()

    assert dupefilter._lifecycle_state == "open"
    assert dupefilter._clear_in_progress is False
    assert dupefilter._lifecycle_transition_thread_id is None

    monkeypatch.setattr(dupefilter, "_set_lifecycle_state_locked", original_set_state)
    dupefilter.clear()
    assert dupefilter._lifecycle_state == "open"
    dupefilter.close("clear-state-test")


def test_invalid_strategy_error_redacts_without_exception_context() -> None:
    secret = "redis://user:supersecret@example.test/0"
    with pytest.raises(ConfigurationError) as exc_info:
        BackendDupeFilter.from_settings(Settings({"SCRAPY_DEDUP_STRATEGY": secret}))

    error = exc_info.value
    assert error.setting_name == "SCRAPY_DEDUP_STRATEGY"
    assert error.setting_value == "***REDACTED***"
    assert secret not in str(error)
    assert secret not in repr(error)
    assert secret not in repr(error.__dict__)
    assert secret not in "".join(traceback.format_exception(error))
    assert error.__cause__ is None
    assert error.__context__ is None


def test_invalid_strategy_innocent_value_keeps_typed_setting_without_context() -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        BackendDupeFilter.from_settings(Settings({"SCRAPY_DEDUP_STRATEGY": "bogus"}))

    error = exc_info.value
    assert error.setting_name == "SCRAPY_DEDUP_STRATEGY"
    assert error.setting_value == "bogus"
    assert error.__cause__ is None
    assert error.__context__ is None


def test_hostile_strategy_and_key_types_rejected_without_protocol_dispatch() -> None:
    _HostileStrategy.repr_calls = 0
    with pytest.raises(ConfigurationError) as strategy_error:
        BackendDupeFilter.from_settings(
            Settings({"SCRAPY_DEDUP_STRATEGY": _HostileStrategy()})
        )
    assert strategy_error.value.setting_name == "SCRAPY_DEDUP_STRATEGY"
    assert _HostileStrategy.repr_calls == 0

    with pytest.raises(ConfigurationError) as key_error:
        BackendDupeFilter.from_settings(
            Settings(
                {
                    "SCRAPY_DEDUP_STRATEGY": "memory",
                    "SCRAPY_DUPEFILTER_KEY": _HostileKey("dupefilter"),
                }
            )
        )
    assert key_error.value.setting_name == "SCRAPY_DUPEFILTER_KEY"

    with pytest.raises(ConfigurationError):
        BackendDupeFilter(
            None,
            membership_filter=MemoryMembershipFilter(maxsize=None),
            key=123,  # type: ignore[arg-type]
            owns_connection_manager=False,
        )


@pytest.mark.parametrize("configured_capacity", [4, None])
def test_saturation_uses_configured_capacity_without_reading_fallback(
    configured_capacity: int | None,
) -> None:
    filter_ = _PreferredCapacityFilter(configured_capacity)
    monitor = _SaturationMonitor()
    dupefilter = BackendDupeFilter(
        None,
        membership_filter=filter_,
        monitor=monitor,
        owns_connection_manager=False,
    )

    legacy_request = Request("https://example.test/legacy-capacity")
    assert dupefilter.request_seen(legacy_request) is False
    assert ("saturation", (1, configured_capacity)) in monitor.events
    assert dupefilter.consume_reservation(legacy_request) is True
    assert dupefilter.settle_reservation(legacy_request) is True

    transactional_request = Request("https://example.test/transactional-capacity")
    decision = dupefilter.request_seen_with_reservation(transactional_request)
    assert decision.reservation is not None
    dupefilter.commit_reservation(decision.reservation)
    assert ("saturation", (2, configured_capacity)) in monitor.events
    dupefilter.close("capacity-test")


def test_close_monitor_clear_interruption_leaves_closing_retryable() -> None:
    dupefilter = _dupefilter()
    dupefilter.open()
    request = Request("https://example.test/close-clear-interrupted")
    dupefilter._monitor_events = _InterruptingClearDeque(
        [("on_dedup_miss", ("fp",), request)]
    )

    with pytest.raises(KeyboardInterrupt, match="monitor FIFO clear interrupted"):
        dupefilter.close("first")

    assert dupefilter._lifecycle_state == "closing"
    assert dupefilter._release_in_progress is False
    assert dupefilter._release_thread_id is None
    assert dupefilter._release_attempt_token is None
    assert len(dupefilter._monitor_events) == 1

    dupefilter.close("retry")

    assert dupefilter._lifecycle_state == "closed"
    assert not dupefilter._monitor_events
    assert dupefilter._monitor_drain_token is None
