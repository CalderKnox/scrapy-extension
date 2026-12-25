"""One wait budget for local release and backend polling, with and without ack."""

from __future__ import annotations

import sys
from unittest.mock import MagicMock

import pytest

from scrapy_extension.queue.strategies.delay import DelayQueueStrategy
from scrapy_extension.queue.strategies.time_wheel import TimeWheelQueueStrategy

pytestmark = pytest.mark.parametrize(
    "strategy_cls", [DelayQueueStrategy, TimeWheelQueueStrategy]
)


@pytest.mark.parametrize("method", ["pop", "pop_with_ack"])
@pytest.mark.parametrize(("publish_time", "remaining"), [(0.75, 0.25), (1.25, 0.0)])
def test_initial_drain_spends_the_caller_budget(
    strategy_cls, method, publish_time, remaining
) -> None:
    now = 0.0
    manager = MagicMock()
    backend = manager.get_queue_backend()
    strategy = strategy_cls(manager, clock=lambda: now)
    strategy.push("q", b"ready", delay=1.0, priority=2.0)
    now = 1.0

    def publish(queue: str, item: bytes, priority: float) -> None:
        nonlocal now
        now += publish_time

    backend.push.side_effect = publish
    poll = getattr(backend, method)
    delivered = b"ready" if method == "pop" else (b"ready", "receipt")
    poll.return_value = delivered

    assert getattr(strategy, method)("q", timeout=1.0) == delivered
    backend.push.assert_called_once_with("q", b"ready", 2.0)
    poll.assert_called_once_with("q", remaining)


@pytest.mark.parametrize("method", ["pop", "pop_with_ack"])
def test_release_during_initial_publication_gets_the_final_probe(
    strategy_cls, method
) -> None:
    now = 0.0
    manager = MagicMock()
    backend = manager.get_queue_backend()
    strategy = strategy_cls(manager, clock=lambda: now)
    strategy.push("q", b"first", delay=1.0)
    strategy.push("q", b"second", delay=2.0)
    now = 1.0

    poll = getattr(backend, method)
    poll.return_value = None if method == "pop" else (None, None)

    def publish(queue: str, item: bytes, priority: float) -> None:
        nonlocal now
        if item == b"first":
            # Another consumer takes the first item as publication finishes.
            now = 2.0
        else:
            poll.return_value = item if method == "pop" else (item, "receipt")

    backend.push.side_effect = publish
    result = getattr(strategy, method)("q", timeout=1.0)
    assert result == (b"second" if method == "pop" else (b"second", "receipt"))
    poll.assert_called_once_with("q", 0.0)


@pytest.mark.parametrize("method", ["pop", "pop_with_ack"])
@pytest.mark.parametrize(
    ("timeout", "oversleep", "second_wait"),
    [(3.0, 0.0, 2.0), (1.0, 0.0, 0.0), (1.25, 0.5, 0.0)],
    ids=["within-budget", "at-deadline", "late-wakeup"],
)
def test_local_release_is_polled_with_only_the_remaining_budget(
    strategy_cls, method, timeout, oversleep, second_wait
) -> None:
    now = 0.0
    manager = MagicMock()
    backend = manager.get_queue_backend()
    strategy = strategy_cls(manager, clock=lambda: now)
    strategy.push("q", b"held", delay=1.0)
    waits = []

    def poll(queue: str, wait: float):
        nonlocal now
        waits.append(wait)
        if backend.push.called:
            return b"held" if method == "pop" else (b"held", "receipt")
        now += wait + oversleep
        return None if method == "pop" else (None, None)

    getattr(backend, method).side_effect = poll
    result = getattr(strategy, method)("q", timeout=timeout)

    assert result == (b"held" if method == "pop" else (b"held", "receipt"))
    assert waits == [1.0, second_wait]
    backend.push.assert_called_once_with("q", b"held", 0.0)


@pytest.mark.parametrize("delay", [None, 2.0])
def test_expired_poll_does_not_probe_again_without_a_due_release(
    strategy_cls, delay
) -> None:
    now = 0.0
    manager = MagicMock()
    backend = manager.get_queue_backend()
    strategy = strategy_cls(manager, clock=lambda: now)
    if delay is not None:
        strategy.push("q", b"future", delay=delay)

    def poll(queue: str, wait: float) -> None:
        nonlocal now
        now += wait

    backend.pop.side_effect = poll
    assert strategy.pop("q", timeout=1.0) is None
    backend.pop.assert_called_once_with("q", 1.0)
    backend.push.assert_not_called()


def test_token_only_delivery_at_deadline_ends_the_poll(strategy_cls) -> None:
    now = 0.0
    manager = MagicMock()
    backend = manager.get_queue_backend()
    strategy = strategy_cls(manager, clock=lambda: now)
    strategy.push("q", b"held", delay=1.0)

    def poll(queue: str, wait: float):
        nonlocal now
        now += wait
        return None, "receipt"

    backend.pop_with_ack.side_effect = poll
    assert strategy.pop_with_ack("q", timeout=1.0) == (None, "receipt")
    backend.pop_with_ack.assert_called_once_with("q", 1.0)
    backend.push.assert_not_called()


def test_deadline_overflow_is_rejected_before_backend_io(strategy_cls) -> None:
    manager = MagicMock()
    strategy = strategy_cls(manager, clock=lambda: sys.float_info.max)

    with pytest.raises(ValueError, match="deadline must be finite"):
        strategy.pop("q", timeout=sys.float_info.max)

    manager.get_queue_backend.assert_not_called()
