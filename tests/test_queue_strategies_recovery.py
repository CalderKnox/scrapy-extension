"""Regression tests for queue strategy recovery."""

from unittest.mock import MagicMock

from pytest_mock import MockerFixture

import scrapy_extension.queue.strategies.ring_buffer as ring_buffer


def test_ring_buffer_restore_logs_after_releasing_lock(mocker: MockerFixture) -> None:
    strategy = ring_buffer.RingBufferQueueStrategy(MagicMock(), capacity=2)
    lock_states: list[bool] = []

    def record_lock_state(*args: object) -> None:
        # Probe the lock rather than deadlocking the test by calling queue_len.
        lock_states.append(strategy._lock.locked())

    mocker.patch.object(ring_buffer.logger, "info", side_effect=record_lock_state)
    strategy.restore(b'{"strategy":"ring_buffer","version":1,"items":["eA=="]}')

    assert lock_states == [False]
    assert strategy.pop("q") == b"x"
