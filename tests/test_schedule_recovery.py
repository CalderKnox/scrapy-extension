"""Scheduler recovery when backpressure depth is unavailable."""

from unittest.mock import MagicMock

import pytest
from scrapy import Request

from scrapy_extension.backends.circuit_breaker import CircuitBreakerOpenError
from scrapy_extension.exceptions import BackendConnectionError
from scrapy_extension.queue.queue import BackendQueue
from scrapy_extension.schedule.scheduler import BackendScheduler


@pytest.mark.parametrize(
    "depth_error",
    [
        BackendConnectionError("depth unavailable"),
        CircuitBreakerOpenError("redis-queue"),
    ],
)
@pytest.mark.parametrize("paused", [False, True])
def test_depth_failure_still_pops_ready_request(
    depth_error: Exception, paused: bool
) -> None:
    scheduler = BackendScheduler(
        connection_manager=MagicMock(), backpressure_pause_at=10
    )
    queue = MagicMock(spec=BackendQueue)
    scheduler._queue = queue
    if paused:
        queue.__len__.return_value = 10
        assert scheduler.next_request() is None
    queue.__len__.side_effect = depth_error
    ready = Request("https://example.com/ready")
    queue.pop.return_value = ready

    assert scheduler.next_request() is ready
    queue.pop.assert_called_once_with(timeout=0)
    assert scheduler._backpressure_paused is paused
