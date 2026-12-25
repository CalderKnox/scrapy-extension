"""Tests for ThrottleQueueStrategy (subsystem ②)."""

from __future__ import annotations

import math
import threading

import pytest

from scrapy_extension.queue.strategies import throttle as throttle_module
from scrapy_extension.queue.strategies.factory import (
    QueueStrategyType,
    build_queue_strategy,
)
from scrapy_extension.queue.strategies.throttle import ThrottleQueueStrategy


def _clock(now: list[float]):
    return lambda: now[0]


class TestThrottleQueueStrategy:
    def test_no_interval_always_pops(self, mock_connection_manager) -> None:
        now = [0.0]
        strat = ThrottleQueueStrategy(mock_connection_manager, clock=_clock(now))
        mock_connection_manager.get_queue_backend().pop.side_effect = [b"a", b"b"]
        assert strat.pop("q") == b"a"
        assert strat.pop("q") == b"b"

    def test_pop_with_ack_threads_mq_token(self, mock_connection_manager) -> None:
        backend = mock_connection_manager.get_queue_backend.return_value
        backend.pop_with_ack.return_value = (b"item", "ack-token-123")
        strat = ThrottleQueueStrategy(mock_connection_manager, min_interval=5.0)

        assert strat.pop_with_ack("q") == (b"item", "ack-token-123")
        backend.pop_with_ack.assert_called_once_with("q", 0.0)
        backend.pop.assert_not_called()

    def test_pop_with_ack_throttled_returns_none_none(
        self, mock_connection_manager
    ) -> None:
        now = [100.0]
        strat = ThrottleQueueStrategy(
            mock_connection_manager, min_interval=5.0, clock=_clock(now)
        )
        backend = mock_connection_manager.get_queue_backend.return_value
        backend.pop_with_ack.return_value = (b"first", "t1")
        assert strat.pop_with_ack("q") == (b"first", "t1")
        now[0] = 103.0  # within min_interval
        assert strat.pop_with_ack("q") == (None, None)
        mock_connection_manager.get_queue_backend.assert_called_once_with()
        backend.pop_with_ack.assert_called_once_with("q", 0.0)

    def test_rate_limit_is_shared_by_pop_methods_but_not_by_instances(
        self, mock_connection_manager
    ) -> None:
        now = [100.0]
        first = ThrottleQueueStrategy(
            mock_connection_manager, min_interval=5.0, clock=_clock(now)
        )
        second = ThrottleQueueStrategy(
            mock_connection_manager, min_interval=5.0, clock=_clock(now)
        )
        backend = mock_connection_manager.get_queue_backend.return_value
        backend.pop_with_ack.return_value = (None, "receipt")
        backend.pop.return_value = b"next"

        assert first.pop_with_ack("q") == (None, "receipt")
        assert first.pop("other") is None
        assert second.pop("q") == b"next"
        assert second.pop_with_ack("q") == (None, None)
        backend.pop.assert_called_once_with("q", 0.0)
        backend.pop_with_ack.assert_called_once_with("q", 0.0)

    def test_throttled_within_interval(self, mock_connection_manager) -> None:
        now = [100.0]
        strat = ThrottleQueueStrategy(
            mock_connection_manager, min_interval=5.0, clock=_clock(now)
        )
        mock_connection_manager.get_queue_backend().pop.return_value = b"a"
        assert strat.pop("q") == b"a"  # first pop ok
        now[0] = 103.0  # within 5s
        assert strat.pop("q") is None  # throttled
        # backend.pop must NOT have been called during the throttled pop
        assert mock_connection_manager.get_queue_backend().pop.call_count == 1

    def test_pop_allowed_after_interval(self, mock_connection_manager) -> None:
        now = [100.0]
        strat = ThrottleQueueStrategy(
            mock_connection_manager, min_interval=5.0, clock=_clock(now)
        )
        mock_connection_manager.get_queue_backend().pop.return_value = b"a"
        assert strat.pop("q") == b"a"
        now[0] = 106.0  # past 5s
        mock_connection_manager.get_queue_backend().pop.return_value = b"b"
        assert strat.pop("q") == b"b"

    @pytest.mark.parametrize(
        ("start", "interval", "eligible_at"),
        [
            (100.0, 0.1, 100.1),
            (1_000_000.0, 1e-12, math.nextafter(1_000_000.0, math.inf)),
        ],
        ids=["decimal", "shorter-than-clock-resolution"],
    )
    def test_rate_gate_reopens_at_the_interval_boundary(
        self, mock_connection_manager, start, interval, eligible_at
    ) -> None:
        now = [start]
        strategy = ThrottleQueueStrategy(
            mock_connection_manager, min_interval=interval, clock=_clock(now)
        )
        backend = mock_connection_manager.get_queue_backend.return_value
        backend.pop_with_ack.return_value = (None, "receipt")
        backend.pop.return_value = b"next"

        assert strategy.pop_with_ack("q") == (None, "receipt")
        now[0] = math.nextafter(eligible_at, -math.inf)
        assert strategy.pop("q", timeout=1.0) is None
        backend.pop.assert_not_called()
        now[0] = eligible_at
        assert strategy.pop("q") == b"next"
        backend.pop.assert_called_once_with("q", 0.0)

    def test_empty_pop_does_not_reset_timer(self, mock_connection_manager) -> None:
        """An empty pop (None) must not count as a successful pop for throttling."""
        now = [100.0]
        strat = ThrottleQueueStrategy(
            mock_connection_manager, min_interval=5.0, clock=_clock(now)
        )
        mock_connection_manager.get_queue_backend().pop.return_value = None
        assert strat.pop("q") is None  # empty
        assert strat._last_pop is None  # timer not set
        now[0] = 101.0  # only 1s later, but timer never started
        mock_connection_manager.get_queue_backend().pop.return_value = b"x"
        assert strat.pop("q") == b"x"  # allowed (no prior successful pop)

    def test_interval_starts_when_blocking_pop_succeeds(
        self, mock_connection_manager
    ) -> None:
        """Backend wait time must not consume the post-success throttle interval."""
        now = [100.0]
        strat = ThrottleQueueStrategy(
            mock_connection_manager, min_interval=5.0, clock=_clock(now)
        )

        def blocking_success(queue_name: str, timeout: float) -> bytes:
            del queue_name, timeout
            now[0] = 105.0
            return b"a"

        mock_connection_manager.get_queue_backend().pop.side_effect = blocking_success
        assert strat.pop("q", timeout=5.0) == b"a"
        assert strat.pop("q") is None
        assert mock_connection_manager.get_queue_backend().pop.call_count == 1

    def test_concurrent_pops_share_one_rate_gate(self, mock_connection_manager) -> None:
        """Only one concurrent caller may pass a positive-interval rate gate."""
        now = [100.0]
        strat = ThrottleQueueStrategy(
            mock_connection_manager, min_interval=5.0, clock=_clock(now)
        )
        first_entered = threading.Event()
        release_first = threading.Event()
        second_entered = threading.Event()
        calls_lock = threading.Lock()
        calls = 0

        def controlled_pop(queue_name: str, timeout: float) -> bytes:
            nonlocal calls
            del queue_name, timeout
            with calls_lock:
                calls += 1
                call_number = calls
            if call_number == 1:
                first_entered.set()
                assert release_first.wait(timeout=2.0)
            else:
                second_entered.set()
            return f"item-{call_number}".encode()

        mock_connection_manager.get_queue_backend().pop.side_effect = controlled_pop
        results: list[bytes | None] = []
        first = threading.Thread(target=lambda: results.append(strat.pop("q")))
        second = threading.Thread(target=lambda: results.append(strat.pop("q")))
        first.start()
        assert first_entered.wait(timeout=1.0)
        second.start()
        try:
            assert not second_entered.wait(timeout=0.1)
        finally:
            release_first.set()
            first.join(timeout=2.0)
            second.join(timeout=2.0)

        assert not first.is_alive()
        assert not second.is_alive()
        assert calls == 1
        assert sorted(result for result in results if result is not None) == [b"item-1"]

    def test_push_delegates_to_backend(self, mock_connection_manager) -> None:
        now = [0.0]
        strat = ThrottleQueueStrategy(mock_connection_manager, clock=_clock(now))
        strat.push("q", b"x", priority=3.0)
        mock_connection_manager.get_queue_backend().push.assert_called_once_with(
            "q", b"x", 3.0
        )

    def test_clear_resets_timer(self, mock_connection_manager) -> None:
        now = [100.0]
        strat = ThrottleQueueStrategy(
            mock_connection_manager, min_interval=5.0, clock=_clock(now)
        )
        mock_connection_manager.get_queue_backend().pop.return_value = b"a"
        strat.pop("q")
        assert strat._last_pop is not None
        strat.clear("q")
        assert strat._last_pop is None
        mock_connection_manager.get_queue_backend().clear_queue.assert_called_once_with(
            "q"
        )

    def test_invalid_interval_raises(self, mock_connection_manager) -> None:
        with pytest.raises(ValueError, match="min_interval"):
            ThrottleQueueStrategy(mock_connection_manager, min_interval=-1.0)

    @pytest.mark.parametrize("min_interval", [True, float("nan"), float("inf")])
    def test_non_finite_or_bool_interval_raises(
        self, mock_connection_manager, min_interval: float
    ) -> None:
        with pytest.raises(ValueError, match="finite"):
            ThrottleQueueStrategy(mock_connection_manager, min_interval=min_interval)

    # ----- R14-F MED: min_interval must be bounded -----

    def test_min_interval_upper_bound_rejects_misconfig(
        self, mock_connection_manager
    ) -> None:
        """R14-F MED: ``min_interval`` above the documented ceiling (3600s = 1h)
        is rejected as a ConfigurationError. A pathologically large value
        (e.g. ``1e9``) would make the queue look permanently empty for the
        process lifetime — a soft DoS via misconfig. Reject loudly instead.
        """
        from scrapy_extension.exceptions import ConfigurationError

        with pytest.raises(ConfigurationError, match="min_interval"):
            ThrottleQueueStrategy(mock_connection_manager, min_interval=3600.1)
        # Exactly at the ceiling is accepted (inclusive bound).
        strat = ThrottleQueueStrategy(mock_connection_manager, min_interval=3600.0)
        assert strat._min_interval == 3600.0

    def test_min_interval_upper_bound_rejects_extreme(
        self, mock_connection_manager
    ) -> None:
        """R14-F MED: extreme misconfig (``1e9``) is rejected, not silently
        accepted as a permanently-empty-looking queue."""
        from scrapy_extension.exceptions import ConfigurationError

        with pytest.raises(ConfigurationError):
            ThrottleQueueStrategy(mock_connection_manager, min_interval=1e9)


class TestFactoryThrottle:
    def test_build_throttle(self, mock_connection_manager) -> None:
        strat = build_queue_strategy(
            QueueStrategyType.THROTTLE, mock_connection_manager, min_interval=2.0
        )
        assert isinstance(strat, ThrottleQueueStrategy)


@pytest.mark.parametrize("method", ["pop", "pop_with_ack"])
@pytest.mark.parametrize(
    ("budget", "gate_cost", "lookup_cost", "remaining"),
    [
        (1.0, 0.0, 0.75, 0.25),
        (1.0, 0.25, 0.5, 0.25),
        (1.0, 0.25, 0.75, 0.0),
        (0.1, 0.0, 0.1, 0.0),
        (1.0, 0.0, 1.25, 0.0),
    ],
    ids=["uncontended", "contended", "at-deadline", "decimal-deadline", "over-budget"],
)
def test_gate_and_backend_lookup_share_one_wait_budget(
    mock_connection_manager, mocker, method, budget, gate_cost, lookup_cost, remaining
):
    wall = mocker.patch.object(throttle_module, "time")
    wall.monotonic.return_value = 100.0
    strategy = ThrottleQueueStrategy(
        mock_connection_manager, min_interval=1.0, clock=lambda: 50.0
    )
    backend = mock_connection_manager.get_queue_backend.return_value
    gate = mocker.patch.object(strategy, "_gate_lock")

    def acquire(blocking=True, timeout=None):
        if not blocking:
            return gate_cost == 0.0
        assert timeout == budget
        wall.monotonic.return_value += gate_cost
        return True

    def lookup():
        wall.monotonic.return_value += lookup_cost
        return backend

    gate.acquire.side_effect = acquire
    mock_connection_manager.get_queue_backend.side_effect = lookup
    delivery = b"" if method == "pop" else (None, "receipt")
    poll = getattr(backend, method)
    poll.return_value = delivery

    assert getattr(strategy, method)("q", timeout=budget) == delivery
    mock_connection_manager.get_queue_backend.assert_called_once_with()
    poll.assert_called_once_with("q", remaining)
    gate.release.assert_called_once_with()
    assert strategy._last_pop == 50.0


@pytest.mark.parametrize("method", ["pop", "pop_with_ack"])
def test_interrupted_wait_measurement_releases_the_gate(
    mock_connection_manager, mocker, method
):
    wall = mocker.patch.object(throttle_module, "time")
    wall.monotonic.side_effect = [100.0, KeyboardInterrupt("interrupted")]
    strategy = ThrottleQueueStrategy(
        mock_connection_manager, min_interval=1.0, clock=lambda: 50.0
    )
    backend = mock_connection_manager.get_queue_backend.return_value
    with pytest.raises(KeyboardInterrupt, match="interrupted"):
        getattr(strategy, method)("q", timeout=1.0)

    assert not strategy._gate_lock.locked()
    assert strategy._last_pop is None
    backend.pop.assert_not_called()
    backend.pop_with_ack.assert_not_called()
    backend.pop.return_value = b"retry"
    assert strategy.pop("q") == b"retry"


def test_throttle_splits_oversized_gate_waits_and_rechecks_the_budget(
    mock_connection_manager, mocker
) -> None:
    strategy = ThrottleQueueStrategy(
        mock_connection_manager, min_interval=5.0, clock=lambda: 100.0
    )
    wall = mocker.patch.object(throttle_module, "time")
    wall.monotonic.return_value = 0.0
    gate = mocker.patch.object(strategy, "_gate_lock")
    backend = mock_connection_manager.get_queue_backend.return_value
    backend.pop.return_value = b"ready"

    def acquire(blocking=True, timeout=None):
        if not blocking:
            return False
        assert timeout is not None
        assert 0 < timeout <= threading.TIMEOUT_MAX
        if timeout == threading.TIMEOUT_MAX:
            wall.monotonic.return_value += timeout
            return False
        wall.monotonic.return_value += 7.0
        return True

    gate.acquire.side_effect = acquire
    assert strategy.pop("q", timeout=threading.TIMEOUT_MAX + 10.0) == b"ready"
    assert gate.acquire.call_args_list == [
        mocker.call(blocking=False),
        mocker.call(timeout=threading.TIMEOUT_MAX),
        mocker.call(timeout=10.0),
    ]
    backend.pop.assert_called_once_with("q", 3.0)
    gate.release.assert_called_once_with()
