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


def test_deadline_overflow_is_rejected_before_backend_io(strategy_cls) -> None:
    manager = MagicMock()
    strategy = strategy_cls(manager, clock=lambda: sys.float_info.max)

    with pytest.raises(ValueError, match="deadline must be finite"):
        strategy.pop("q", timeout=sys.float_info.max)

    manager.get_queue_backend.assert_not_called()
