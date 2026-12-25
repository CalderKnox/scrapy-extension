"""Private timeout accounting shared by queue strategies and backends."""

from __future__ import annotations

import math
import threading
from collections.abc import Callable


class _PopBudget:
    """Share one normalized timeout across lock waits, setup and backend polls."""

    __slots__ = ("_clock", "_started", "timeout")

    def __init__(self, timeout: float, clock: Callable[[], float]) -> None:
        self.timeout = timeout
        self._clock = clock
        self._started = clock() if timeout > 0.0 else None

    def remaining(self) -> float:
        """Charge elapsed time without granting another wait at the deadline."""
        if self._started is None:
            return 0.0
        now = self._clock()
        # A short timeout can round away when added to a large clock reading.
        if now <= self._started:
            return self.timeout
        # At the represented deadline, subtraction can leave a positive residue
        # (e.g. 0.1 - (100.1 - 100.0)) and trigger a whole extra backend poll.
        if now >= self._started + self.timeout:
            return 0.0
        return self.timeout - (now - self._started)

    def remaining_seconds(self) -> int:
        """Round a positive remainder up for brokers with whole-second waits."""
        if self._started is None:
            return 0
        now = self._clock()
        if now <= self._started:
            return math.ceil(self.timeout)
        # Subtract from the represented deadline before rounding. For example,
        # 1.1 - (100.1 - 100.0) is just above one, not a two-second wait.
        return max(0, math.ceil((self._started + self.timeout) - now))

    def acquire(self, lock: threading.Lock | threading.RLock) -> bool:
        """Always try once. Never read the clock while handing off a held lock."""
        if lock.acquire(blocking=False):
            return True
        return self.wait(lambda seconds: lock.acquire(timeout=seconds))

    def wait(self, attempt: Callable[[float], bool]) -> bool:
        """Wait for a lock or notification, splitting oversized finite waits."""
        remaining = self.remaining()
        while remaining > threading.TIMEOUT_MAX:
            if attempt(threading.TIMEOUT_MAX):
                return True
            remaining = self.remaining()
        return remaining > 0.0 and attempt(remaining)
