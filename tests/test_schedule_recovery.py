"""Scheduler recovery when backpressure depth is unavailable."""

from unittest.mock import MagicMock

import pytest
from scrapy import Request

from scrapy_extension.backends.circuit_breaker import CircuitBreakerOpenError
from scrapy_extension.exceptions import (
    BackendConnectionError,
    BackendError,
    BackendOperationTimeout,
)
from scrapy_extension.queue.queue import BackendQueue
from scrapy_extension.schedule.scheduler import BackendScheduler


@pytest.mark.parametrize(
    "depth_error",
    [
        BackendConnectionError("depth unavailable"),
        CircuitBreakerOpenError("redis-queue"),
        BackendError("backend unavailable"),
        BackendOperationTimeout("queue_len", 1.0),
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


@pytest.mark.parametrize(
    "pop_error",
    [
        BackendError("backend unavailable"),
        BackendOperationTimeout("pop", 1.0),
    ],
)
def test_next_request_degrades_on_base_backend_error_from_pop(
    pop_error: Exception,
) -> None:
    """Every BackendError subclass is a transient empty poll, not a crash."""
    scheduler = BackendScheduler(connection_manager=MagicMock())
    queue = MagicMock(spec=BackendQueue)
    queue.pop.side_effect = pop_error
    scheduler._queue = queue

    assert scheduler.next_request() is None
    queue.pop.assert_called_once_with(timeout=0)


@pytest.mark.parametrize(
    "depth_error",
    [
        BackendError("backend unavailable"),
        BackendOperationTimeout("queue_len", 1.0),
    ],
)
def test_has_pending_requests_stays_conservative_on_base_backend_error(
    depth_error: Exception,
) -> None:
    """An unavailable queue depth never reports idle for any BackendError."""
    scheduler = BackendScheduler(connection_manager=MagicMock())
    queue = MagicMock(spec=BackendQueue)
    queue.__len__.side_effect = depth_error
    scheduler._queue = queue

    assert scheduler.has_pending_requests() is True
