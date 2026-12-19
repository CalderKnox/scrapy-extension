"""Round-9 regression tests for queue core, monitoring, and shared types.

Covers:
- Hostile metaclass hooks are not dispatched by the exact-type guards in
  ``core.types`` (``BackendType`` rendering and ``normalize_pop_timeout``).
- Invalid queue routing values whose type carries a hostile metaclass still
  surface the static ``QueueError`` rather than executing the metaclass hook.
- Serialized priority normalization catches a numeric subclass whose
  ``__float__`` succeeds but ``__int__`` raises, keeping the static TypeError.
- A control-flow interruption while publishing the push context marker cannot
  strand a stale thread-local push context.
- A close waiter observes the published clean-success cleanup outcome even when
  the owner is interrupted between publishing it and setting its local success
  flag.
- Concurrent pop-monitor timestamp recording is serialized so one recorder
  cannot evict another recorder's fresh timestamp.
"""

from __future__ import annotations

import threading
import time
from collections import deque
from typing import Any
from unittest.mock import MagicMock

import pytest
from scrapy.http import Request

from scrapy_extension.backends.base import JSONSerializer
from scrapy_extension.core.types import (
    BackendType,
    normalize_pop_timeout,
    validate_key_name,
)
from scrapy_extension.exceptions import QueueError
from scrapy_extension.monitor import NullMonitor
from scrapy_extension.queue.queue import BackendQueue


def _queue_without_storage(**kwargs: Any) -> BackendQueue:
    manager = MagicMock(name="queue-manager")
    manager.get_storage_backend.side_effect = NotImplementedError("queue only")
    manager.get_queue_backend.return_value = MagicMock(name="queue-backend")
    options: dict[str, Any] = {
        "queue_strategy": MagicMock(name="strategy"),
        "monitor": NullMonitor(),
    }
    options.update(kwargs)
    return BackendQueue(manager, "q", **options)


class _ExplodingMeta(type):
    """Metaclass whose class-protocol hooks record and fail any dispatch."""

    def __init__(cls, name: str, bases: tuple[type, ...], namespace: dict[str, Any]):
        super().__init__(name, bases, namespace)
        cls.calls: list[str] = []

    def __hash__(cls) -> int:
        cls.calls.append("__hash__")
        raise AssertionError("metaclass __hash__ dispatched")

    def __eq__(cls, other: object) -> bool:
        cls.calls.append("__eq__")
        raise AssertionError("metaclass __eq__ dispatched")

    def __getattribute__(cls, name: str) -> Any:
        if name == "__name__":
            cls.calls.append("__getattribute__:__name__")
            raise AssertionError("metaclass __getattribute__ dispatched")
        return super().__getattribute__(name)


class _HostileValue(metaclass=_ExplodingMeta):
    pass


class _NonBoolHostile(_HostileValue):
    def __bool__(self) -> bool:
        raise ValueError("bool hook")


# ---------------------------------------------------------------------------
# Type/enum helpers
# ---------------------------------------------------------------------------


def test_backend_type_rejects_hostile_metaclass_without_dispatch() -> None:
    hostile = _HostileValue()
    _HostileValue.calls.clear()

    with pytest.raises(ValueError) as exc_info:
        BackendType(hostile)  # type: ignore[arg-type]

    error = exc_info.value
    assert str(error).startswith("<redacted> is not a valid BackendType.")
    assert error.__cause__ is None
    assert error.__context__ is None
    assert _HostileValue.calls == []

    with pytest.raises(ValueError) as missing_exc:
        BackendType._missing_(hostile)  # type: ignore[arg-type]
    assert str(missing_exc.value).startswith("<redacted> is not a valid BackendType.")
    assert _HostileValue.calls == []

    assert BackendType("redis") is BackendType.REDIS
    with pytest.raises(ValueError, match="^123 is not a valid BackendType"):
        BackendType(123)  # type: ignore[arg-type]


def test_normalize_pop_timeout_rejects_hostile_metaclass_without_dispatch() -> None:
    hostile = _HostileValue()
    _HostileValue.calls.clear()

    with pytest.raises(ValueError) as exc_info:
        normalize_pop_timeout(hostile)  # type: ignore[arg-type]

    assert str(exc_info.value) == "timeout must be a finite non-negative number"
    assert exc_info.value.__cause__ is None
    assert exc_info.value.__context__ is None
    assert _HostileValue.calls == []

    assert normalize_pop_timeout(0) == 0.0
    assert normalize_pop_timeout(1.5) == 1.5
    with pytest.raises(ValueError, match="finite non-negative"):
        normalize_pop_timeout(True)  # type: ignore[arg-type]


def test_validate_key_name_rejects_hostile_values_without_dispatch() -> None:
    hostile = _HostileValue()
    _HostileValue.calls.clear()
    for call in (
        lambda: validate_key_name(hostile),  # type: ignore[arg-type]
        lambda: validate_key_name("", hostile),  # type: ignore[arg-type]
        lambda: validate_key_name("q", "key", max_length=hostile),  # type: ignore[arg-type]
    ):
        with pytest.raises(ValueError, match="^Invalid "):
            call()
    assert _HostileValue.calls == []


# ---------------------------------------------------------------------------
# Routing type-name diagnostics
# ---------------------------------------------------------------------------


def test_push_invalid_delay_hostile_metaclass_raises_static_queue_error() -> None:
    queue = _queue_without_storage()
    request = Request(
        "https://example.com/hostile-delay", meta={"delay": _HostileValue()}
    )
    _HostileValue.calls.clear()

    with pytest.raises(QueueError, match=r"Invalid queue delay <_HostileValue>"):
        queue.push(request)
    assert _HostileValue.calls == []


def test_push_invalid_priority_hostile_metaclass_raises_static_queue_error() -> None:
    queue = _queue_without_storage()
    _HostileValue.calls.clear()

    with pytest.raises(QueueError, match=r"Invalid queue priority <_HostileValue>"):
        queue.push(
            Request("https://example.com/hostile-priority"), priority=_HostileValue()
        )
    assert _HostileValue.calls == []


def test_push_invalid_source_hostile_metaclass_raises_static_queue_error() -> None:
    queue = _queue_without_storage()
    request = Request(
        "https://example.com/hostile-source", meta={"source": _NonBoolHostile()}
    )
    _HostileValue.calls.clear()

    with pytest.raises(
        QueueError, match=r"Invalid queue source of type _NonBoolHostile"
    ):
        queue.push(request)
    assert _HostileValue.calls == []
    assert _NonBoolHostile.calls == []  # type: ignore[attr-defined]


def test_wire_validation_type_error_renders_hostile_type_safely() -> None:
    _HostileValue.calls.clear()
    with pytest.raises(TypeError, match=r"got _HostileValue"):
        BackendQueue._validate_request_dict({"flags": _HostileValue()})
    assert _HostileValue.calls == []

    with pytest.raises(TypeError, match=r"must be bytes or NoneType, got str"):
        BackendQueue._validate_request_dict({"body": "not-bytes"})


def test_serialized_priority_broken_int_hook_is_malformed() -> None:
    class _BrokenIntHook(int):
        def __float__(self) -> float:
            return float(int.__int__(self))

        def __int__(self) -> int:
            raise RuntimeError("priority __int__ exploded")

    bad = _BrokenIntHook(1)
    payload: dict[str, object] = {"priority": bad}

    with pytest.raises(
        TypeError, match="queued request field 'priority' must be a finite integer"
    ):
        BackendQueue._validate_serialized_priority(payload)  # type: ignore[arg-type]
    assert payload["priority"] is bad


# ---------------------------------------------------------------------------
# Push context publication window
# ---------------------------------------------------------------------------


class _InterruptingAppendList(list[bool]):
    """List whose ``append`` publishes the entry and then raises control flow."""

    def append(self, value: bool) -> None:
        super().append(value)
        raise KeyboardInterrupt("push context publication interrupted")


def test_push_context_append_interruption_does_not_strand_thread_context() -> None:
    queue = _queue_without_storage()
    contexts = _InterruptingAppendList()
    queue._operation_context.push_commits = contexts
    queue._operation_context.post_commit_push = True  # type: ignore[attr-defined]

    with pytest.raises(KeyboardInterrupt, match="context publication"):
        queue.push(Request("https://example.com/context-interrupt"))

    assert contexts == []
    assert queue._operation_context.post_commit_push is False
    assert queue._active_operations == 0
    assert queue._active_operation_threads == {}
    assert queue._close_called_from_active_operation() is False


# ---------------------------------------------------------------------------
# Close publication / waiter consistency
# ---------------------------------------------------------------------------


class _CleanupPublicationInterrupt(BaseException):
    pass


@pytest.mark.timeout(10)
def test_close_waiter_observes_published_cleanup_success() -> None:
    storage = MagicMock(name="snapshot-storage")
    storage.retrieve.return_value = None
    manager = MagicMock(name="queue-manager")
    manager.get_storage_backend.return_value = storage
    manager.get_queue_backend.return_value = MagicMock(name="queue-backend")
    cleanup_entered = threading.Event()
    release_cleanup = threading.Event()

    def cleanup() -> None:
        cleanup_entered.set()
        assert release_cleanup.wait(timeout=2.0)

    strategy = MagicMock(name="strategy")
    strategy.snapshot.return_value = None
    strategy.close.side_effect = cleanup
    queue = BackendQueue(
        manager,
        "q",
        queue_strategy=strategy,
        monitor=NullMonitor(),
        snapshot_max_bytes=64,
        snapshot_chunk_bytes=4,
    )
    interruption = _CleanupPublicationInterrupt("interrupted after publication")
    original_publish = queue._publish_strategy_cleanup_outcome

    def publish_then_interrupt(outcome: str) -> None:
        original_publish(outcome)
        raise interruption

    queue._publish_strategy_cleanup_outcome = publish_then_interrupt  # type: ignore[method-assign]
    outcomes: dict[str, BaseException | None] = {}

    def close_owner() -> None:
        try:
            queue.close()
        except BaseException as error:
            outcomes["owner"] = error
        else:
            outcomes["owner"] = None

    def close_waiter() -> None:
        try:
            queue.close()
        except BaseException as error:
            outcomes["waiter"] = error
        else:
            outcomes["waiter"] = None

    owner = threading.Thread(target=close_owner, name="close-owner", daemon=True)
    owner.start()
    assert cleanup_entered.wait(timeout=2.0)
    waiter = threading.Thread(target=close_waiter, name="close-waiter", daemon=True)
    waiter.start()
    deadline = time.monotonic() + 2.0
    while not queue._close_attempt_waiters and time.monotonic() < deadline:
        time.sleep(0.001)
    assert queue._close_attempt_waiters
    release_cleanup.set()
    owner.join(timeout=2.0)
    waiter.join(timeout=2.0)
    assert not owner.is_alive()
    assert not waiter.is_alive()

    assert outcomes["owner"] is interruption
    assert outcomes["waiter"] is None
    assert queue._strategy_cleanup_state == "succeeded"
    assert queue._close_complete is True
    assert queue._close_in_progress is False
    strategy.close.assert_called_once_with()
    assert queue._close_attempt_waiters == {}
    assert queue._close_attempt_outcomes == {}


# ---------------------------------------------------------------------------
# Concurrent pop-monitor recording
# ---------------------------------------------------------------------------


class _PausingDeque(deque[float]):
    """Pause the first recorder between its condition check and popleft."""

    def __init__(self, values: list[float]) -> None:
        super().__init__(values)
        self.pause_once = True
        self.ready = threading.Event()
        self.fast_done = threading.Event()

    def __getitem__(self, index: int) -> float:
        value = super().__getitem__(index)
        if (
            index == 0
            and self.pause_once
            and threading.current_thread().name == "slow-pop"
        ):
            self.pause_once = False
            self.ready.set()
            self.fast_done.wait(timeout=0.2)
        return value


@pytest.mark.timeout(10)
def test_concurrent_pop_timestamp_recording_keeps_each_fresh_sample(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    queue = _queue_without_storage(pop_rate_window_s=1.0)
    timestamps = _PausingDeque([0.0])
    queue._pop_timestamps = timestamps  # type: ignore[assignment]
    monkeypatch.setattr(
        "scrapy_extension.queue.queue.time.monotonic",
        lambda: 20.0,
    )
    errors: list[BaseException] = []

    def slow_recorder() -> None:
        try:
            queue._record_pop_timestamp()
        except BaseException as error:  # pragma: no cover - assertion aid
            errors.append(error)

    def fast_recorder() -> None:
        try:
            queue._record_pop_timestamp()
        except BaseException as error:  # pragma: no cover - assertion aid
            errors.append(error)
        finally:
            timestamps.fast_done.set()

    slow = threading.Thread(target=slow_recorder, name="slow-pop", daemon=True)
    slow.start()
    assert timestamps.ready.wait(timeout=2.0)
    fast = threading.Thread(target=fast_recorder, name="fast-pop", daemon=True)
    fast.start()
    slow.join(timeout=2.0)
    fast.join(timeout=2.0)
    assert not slow.is_alive()
    assert not fast.is_alive()
    assert errors == []
    # Both fresh samples are at t=20 inside the 1s window; the aged t=0 entry
    # is evicted exactly once. The concurrent stale check must not remove a
    # fresh sample.
    assert list(timestamps) == [20.0, 20.0]
    assert queue._pop_rate_counter == 0


# ---------------------------------------------------------------------------
# Envelope identity availability
# ---------------------------------------------------------------------------


class _UnavailableNameSpider:
    def __init__(self) -> None:
        self.lookups = 0

    @property
    def name(self) -> str:
        self.lookups += 1
        raise RuntimeError("spider name metadata unavailable")


def test_pop_unavailable_spider_identity_does_not_poison_ack_delivery() -> None:
    manager = MagicMock(name="queue-manager")
    manager.get_storage_backend.side_effect = NotImplementedError("queue only")
    backend = MagicMock(name="queue-backend")
    manager.get_queue_backend.return_value = backend
    spider = _UnavailableNameSpider()
    queue = BackendQueue(
        manager,
        "q",
        spider=spider,  # type: ignore[arg-type]
        project_name="project",
        monitor=MagicMock(name="monitor"),
    )
    queue._pop_with_ack = lambda _timeout: (b"{}", "delivery-token")  # type: ignore[method-assign]

    with pytest.raises(QueueError, match="identity is unavailable") as exc_info:
        queue.pop()

    assert exc_info.value.__cause__ is None
    assert exc_info.value.__context__ is None
    backend.ack.assert_not_called()
    backend.nack.assert_not_called()
    assert spider.lookups == 1


def test_pop_allow_cross_spider_does_not_read_unavailable_name() -> None:
    manager = MagicMock(name="queue-manager")
    manager.get_storage_backend.side_effect = NotImplementedError("queue only")
    backend = MagicMock(name="queue-backend")
    manager.get_queue_backend.return_value = backend
    spider = _UnavailableNameSpider()
    queue = BackendQueue(
        manager,
        "q",
        spider=spider,  # type: ignore[arg-type]
        project_name="project",
        allow_cross_spider=True,
        monitor=NullMonitor(),
    )
    payload = JSONSerializer().serialize({"url": "https://example.com/cross-spider"})
    queue._pop_with_ack = lambda _timeout: (payload, None)  # type: ignore[method-assign]

    request = queue.pop()

    assert request is not None
    assert request.url == "https://example.com/cross-spider"
    assert spider.lookups == 0
    backend.ack.assert_not_called()
    backend.nack.assert_not_called()
