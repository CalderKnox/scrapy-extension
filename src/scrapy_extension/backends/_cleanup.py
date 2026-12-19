"""Shared bounded cleanup primitives for backend teardown paths."""

from __future__ import annotations

import threading
from collections.abc import Callable

__all__ = ["CLEANUP_ATTEMPTS", "release_lease_token", "run_bounded_cleanup"]

CLEANUP_ATTEMPTS = 3


def run_bounded_cleanup(action: Callable[[], None]) -> BaseException | None:
    """Run one idempotent cleanup action, retrying bounded control interrupts."""
    pending: BaseException | None = None
    for _ in range(CLEANUP_ATTEMPTS):
        try:
            action()
        except BaseException as error:
            if pending is None:
                pending = error
        else:
            return pending
    return pending


def release_lease_token(
    condition: threading.Condition,
    tokens: set[object],
    token: object,
) -> None:
    """Discard one lease token idempotently and wake teardown waiters."""

    def release() -> None:
        with condition:
            tokens.discard(token)
            condition.notify_all()

    pending = run_bounded_cleanup(release)
    if pending is not None:
        raise pending
