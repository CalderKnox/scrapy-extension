"""Round-6 regression tests for queue close ownership and attempt waiters.

Covers:
- A same-thread reentrant close from inside an active strategy cleanup hook
  cannot downgrade the outer owner's cleanup outcome to ``indeterminate``.
- A retry that reclaims ownership from an owner interrupted before publication
  publishes the abandoned attempt's outcome to its waiters instead of stranding
  them through the retry or reporting a terminal cleanup failure.
- A close waiter that observes a dead owner after successful cleanup reports
  success rather than a terminal cleanup failure.
"""

from __future__ import annotations

import threading
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from scrapy_extension.exceptions import QueueError
from scrapy_extension.queue.queue import (
    _STRATEGY_CLEANUP_SUCCEEDED,
    BackendQueue,
)


class _BlockingWaitCondition(threading.Condition):
    """Ignore short liveness polling so reclaim notifications are deterministic."""

    def __init__(self) -> None:
        super().__init__()
        self.waiting = threading.Event()

    def wait(self, timeout: float | None = None) -> bool:
        del timeout
        self.waiting.set()
        return super().wait(timeout=5.0)


def _queue_without_storage(strategy: MagicMock) -> BackendQueue:
    manager = MagicMock(name="queue-manager")
    manager.get_storage_backend.side_effect = NotImplementedError("queue only")
    manager.get_queue_backend.return_value = MagicMock(name="queue-backend")
    return BackendQueue(
        manager,
        "q",
        queue_strategy=strategy,
        monitor=MagicMock(name="monitor"),
    )


def test_reentrant_close_during_strategy_cleanup_preserves_outer_success() -> None:
    strategy = MagicMock(name="strategy")
    strategy.snapshot.return_value = None
    queue = _queue_without_storage(strategy)
    reentry_errors: list[BaseException] = []

    def cleanup() -> None:
        try:
            queue.close()
        except QueueError as error:
            reentry_errors.append(error)

    strategy.close.side_effect = cleanup

    queue.close()

    assert len(reentry_errors) == 1
    assert "already in progress" in str(reentry_errors[0])
    assert queue._strategy_cleanup_state == _STRATEGY_CLEANUP_SUCCEEDED
    assert queue._close_complete is True
    assert queue._close_in_progress is False
    strategy.close.assert_called_once_with()


def test_close_waiter_treats_dead_owner_successful_cleanup_as_success(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    strategy = MagicMock(name="strategy")
    strategy.snapshot.return_value = None
    queue = _queue_without_storage(strategy)
    attempt = 7
    owner = SimpleNamespace(active=True, thread_id=-2)
    queue._close_in_progress = True
    queue._close_attempt = attempt
    queue._close_owner_token = owner  # type: ignore[assignment]
    queue._strategy_cleanup_state = _STRATEGY_CLEANUP_SUCCEEDED

    def owner_unwinds(*, timeout: float | None = None) -> bool:
        del timeout
        owner.active = False
        return True

    monkeypatch.setattr(queue._operation_gate, "wait", owner_unwinds)
    with queue._operation_gate:
        queue._wait_for_close_attempt_locked(attempt)  # noqa: SLF001

    assert attempt not in queue._close_attempt_waiters
    assert attempt not in queue._close_attempt_outcomes
    assert attempt not in queue._close_attempt_terminal


@pytest.mark.timeout(10)
def test_reclaim_publishes_retryable_failure_to_waiter_instead_of_retry_terminal() -> (
    None
):
    store_entered = threading.Event()
    release_store = threading.Event()
    store_calls = 0

    def store(_key: str, _value: bytes) -> None:
        nonlocal store_calls
        store_calls += 1
        if store_calls == 1:
            store_entered.set()
            assert release_store.wait(timeout=2.0)
            raise RuntimeError("first checkpoint write failed")

    storage = MagicMock(name="snapshot-storage")
    storage.retrieve.return_value = None
    storage.store.side_effect = store
    manager = MagicMock(name="queue-manager")
    manager.get_storage_backend.return_value = storage
    manager.get_queue_backend.return_value = MagicMock(name="queue-backend")
    strategy = MagicMock(name="strategy")
    strategy.snapshot.return_value = b"state"
    queue = BackendQueue(
        manager,
        "q",
        queue_strategy=strategy,
        monitor=MagicMock(name="monitor"),
        snapshot_max_bytes=64,
        snapshot_chunk_bytes=8,
    )
    queue._operation_gate = _BlockingWaitCondition()
    original_publish = queue._publish_close_attempt
    interruption = KeyboardInterrupt("owner interrupted before publication")

    def interrupt_publish(*_args: object, **_kwargs: object) -> None:
        raise interruption

    queue._publish_close_attempt = interrupt_publish  # type: ignore[method-assign]
    outcomes: dict[str, BaseException | None] = {}

    def close_owner() -> None:
        try:
            queue.close()
        except BaseException as error:  # capture thread outcome for assertion
            outcomes["owner"] = error
        else:
            outcomes["owner"] = None

    def close_waiter() -> None:
        try:
            queue.close()
        except BaseException as error:  # capture thread outcome for assertion
            outcomes["waiter"] = error
        else:
            outcomes["waiter"] = None

    owner_thread = threading.Thread(target=close_owner, name="owner", daemon=True)
    owner_thread.start()
    assert store_entered.wait(timeout=2.0)
    waiter_thread = threading.Thread(target=close_waiter, name="waiter", daemon=True)
    waiter_thread.start()
    assert queue._operation_gate.waiting.wait(timeout=2.0)

    release_store.set()
    owner_thread.join(timeout=2.0)
    assert not owner_thread.is_alive()
    assert outcomes["owner"] is interruption
    assert queue._close_in_progress is True
    assert queue._close_owner_token is not None
    assert queue._close_owner_token.active is False
    assert queue._close_attempt == 1

    queue._publish_close_attempt = original_publish  # type: ignore[method-assign]
    queue.close()
    waiter_thread.join(timeout=2.0)
    assert not waiter_thread.is_alive()

    waiter_error = outcomes["waiter"]
    assert isinstance(waiter_error, QueueError)
    assert "checkpoint can be retried" in str(waiter_error)
    assert queue._close_complete is True
    assert queue._strategy_cleanup_state == _STRATEGY_CLEANUP_SUCCEEDED
    assert queue._close_attempt_waiters == {}
    assert queue._close_attempt_outcomes == {}
    assert queue._close_attempt_terminal == {}


@pytest.mark.timeout(10)
def test_reclaim_publishes_success_when_cleanup_already_succeeded() -> None:
    cleanup_entered = threading.Event()
    release_cleanup = threading.Event()

    def cleanup() -> None:
        cleanup_entered.set()
        assert release_cleanup.wait(timeout=2.0)

    strategy = MagicMock(name="strategy")
    strategy.snapshot.return_value = None
    strategy.close.side_effect = cleanup
    queue = _queue_without_storage(strategy)
    queue._operation_gate = _BlockingWaitCondition()
    original_publish = queue._publish_close_attempt
    interruption = KeyboardInterrupt("owner interrupted after cleanup")

    def interrupt_publish(*_args: object, **_kwargs: object) -> None:
        raise interruption

    queue._publish_close_attempt = interrupt_publish  # type: ignore[method-assign]
    outcomes: dict[str, BaseException | None] = {}

    def close_owner() -> None:
        try:
            queue.close()
        except BaseException as error:  # capture thread outcome for assertion
            outcomes["owner"] = error
        else:
            outcomes["owner"] = None

    def close_waiter() -> None:
        try:
            queue.close()
        except BaseException as error:  # capture thread outcome for assertion
            outcomes["waiter"] = error
        else:
            outcomes["waiter"] = None

    owner_thread = threading.Thread(target=close_owner, name="owner", daemon=True)
    owner_thread.start()
    assert cleanup_entered.wait(timeout=2.0)
    waiter_thread = threading.Thread(target=close_waiter, name="waiter", daemon=True)
    waiter_thread.start()
    assert queue._operation_gate.waiting.wait(timeout=2.0)

    release_cleanup.set()
    owner_thread.join(timeout=2.0)
    assert not owner_thread.is_alive()
    assert outcomes["owner"] is interruption
    assert queue._strategy_cleanup_state == _STRATEGY_CLEANUP_SUCCEEDED
    assert queue._close_in_progress is True
    assert queue._close_owner_token is not None
    assert queue._close_owner_token.active is False

    queue._publish_close_attempt = original_publish  # type: ignore[method-assign]
    queue.close()
    waiter_thread.join(timeout=2.0)
    assert not waiter_thread.is_alive()

    assert outcomes["waiter"] is None
    assert queue._close_complete is True
    assert queue._close_attempt_waiters == {}
    assert queue._close_attempt_outcomes == {}
    assert queue._close_attempt_terminal == {}
