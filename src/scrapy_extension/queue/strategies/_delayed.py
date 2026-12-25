"""Shared polling policy for queues that hold delayed items in process."""

from __future__ import annotations

from abc import abstractmethod
from collections.abc import Callable

from scrapy_extension.queue.strategies.base import (
    QueueStrategy,
    normalize_finite_number,
    normalize_queue_timeout,
)

_Delivery = tuple[bytes | None, object | None]


class _DelayedQueueStrategy(QueueStrategy):
    """Release local work before polling the live queue against one deadline."""

    def bind(self, queue_name: str) -> None:
        """Bind the in-process holding state to one logical queue."""
        try:
            self._bind_single_queue(queue_name)
        except BaseException:
            queue_name = ""
            raise

    @abstractmethod
    def _clock_now(self) -> float:
        """Read the strategy's finite monotonic clock."""

    @abstractmethod
    def _drain_ready(self, queue_name: str) -> None:
        """Publish eligible items to the live queue."""

    @abstractmethod
    def _next_release_at(self) -> float | None:
        """Return the earliest local release time, or None if nothing is held."""

    def pop(self, queue_name: str, timeout: float = 0.0) -> bytes | None:
        """Drain due items, then poll the live queue without requesting a token."""

        def poll(name: str, wait: float) -> tuple[bytes | None, None]:
            return self._connection_manager.get_queue_backend().pop(name, wait), None

        return self._pop_until_deadline(queue_name, timeout, poll)[0]

    def pop_with_ack(self, queue_name: str, timeout: float = 0.0) -> _Delivery:
        """Drain due items, then preserve the live delivery's bound ack token."""
        return self._pop_until_deadline(queue_name, timeout, self._pop_backend_with_ack)

    def _pop_until_deadline(
        self, queue_name: str, timeout: float, poll: Callable[[str, float], _Delivery]
    ) -> _Delivery:
        timeout = normalize_queue_timeout(timeout)
        self.bind(queue_name)
        if timeout == 0.0:
            self._drain_ready(queue_name)
            return poll(queue_name, 0.0)

        # Draining can block on another consumer or on backend publication.
        # Charge that time to the same budget as the subsequent live waits.
        deadline = normalize_finite_number(self._clock_now() + timeout, "deadline")
        while True:
            self._drain_ready(queue_name)
            release_at = self._next_release_at()
            due_by_deadline = release_at is not None and release_at <= deadline
            before = self._clock_now()
            if before >= deadline:
                break
            wake_at = deadline if release_at is None else min(deadline, release_at)
            data, token = poll(queue_name, max(0.0, wake_at - before))
            # A token-only tombstone is a delivery, not a reason to poll again.
            if data is not None or token is not None:
                return data, token
            after = self._clock_now()
            if after <= before:
                return None, None
            if after >= deadline:
                if not due_by_deadline:
                    return None, None
                break

        # A release can fall during either a slow publication or a live wait.
        # Catch up once before the final probe, without starting another wait.
        if due_by_deadline:
            self._drain_ready(queue_name)
        return poll(queue_name, 0.0)
