"""Round-7 regression tests for queue routing meta, depth lease, and push telemetry.

Covers:
- A wire payload (crafted or legacy) cannot smuggle elapsed routing controls
  (``delay``/``source``) or an internal ack token back into a popped request's
  meta, where a retry re-push would re-apply the original routing policy.
- The post-pop depth sample runs under an admitted operation lease so close's
  drain waits for it, and is skipped when a monitor hook has already closed the
  queue instead of issuing backend I/O after close.
- The scheduler's direct ``_push_with_durability`` entrypoint reports push
  failures to ``monitor.on_error`` exactly once, matching public ``push``.
"""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest
from scrapy.http import Request

from scrapy_extension.exceptions import QueueError
from scrapy_extension.queue.queue import BACKEND_ACK_TOKEN_META_KEY, BackendQueue


def _queue_with_backend() -> tuple[BackendQueue, MagicMock, MagicMock]:
    manager = MagicMock(name="queue-manager")
    manager.get_storage_backend.side_effect = NotImplementedError("queue only")
    backend = MagicMock(name="queue-backend")
    manager.get_queue_backend.return_value = backend
    monitor = MagicMock(name="monitor")
    return (
        BackendQueue(manager, "q", monitor=monitor),
        backend,
        monitor,
    )


def test_pop_strips_smuggled_routing_meta_from_wire_payload() -> None:
    queue, backend, _monitor = _queue_with_backend()
    payload = queue._request_to_dict(  # noqa: SLF001
        Request("https://example.com/smuggled", meta={"keep": "value"})
    )
    payload["meta"]["delay"] = 30.0
    payload["meta"]["source"] = "pinned-feed"
    payload["meta"][BACKEND_ACK_TOKEN_META_KEY] = "smuggled-token"
    backend.pop.return_value = queue._serializer.serialize(payload)

    restored = queue.pop()

    assert restored is not None
    assert restored.meta == {"keep": "value"}


def test_pop_depth_probe_runs_under_operation_lease() -> None:
    manager = MagicMock(name="queue-manager")
    manager.get_storage_backend.side_effect = NotImplementedError("queue only")
    manager.get_queue_backend.return_value = MagicMock(name="queue-backend")
    strategy = MagicMock(name="strategy")
    strategy.pop_with_ack.return_value = (None, None)
    monitor = MagicMock(name="monitor")
    queue = BackendQueue(
        manager,
        "q",
        queue_strategy=strategy,
        monitor=monitor,
        depth_sample_every=1,
    )
    observations: list[tuple[int, bool]] = []

    def queue_len(_queue_name: str) -> int:
        observations.append(
            (queue._active_operations, queue._close_called_from_active_operation())
        )
        return 0

    strategy.queue_len.side_effect = queue_len

    assert queue.pop() is None

    assert observations == [(1, True)]
    monitor.on_queue_depth.assert_called_once_with("q", 0)


def test_pop_depth_probe_is_skipped_when_monitor_closes_queue() -> None:
    queue_ref: list[BackendQueue] = []
    monitor = MagicMock(name="monitor")

    def close_queue(_queue_name: str) -> None:
        assert queue_ref
        queue_ref[0].close(lossy=True)

    monitor.on_pop.side_effect = close_queue
    manager = MagicMock(name="queue-manager")
    manager.get_storage_backend.side_effect = NotImplementedError("queue only")
    backend = MagicMock(name="queue-backend")
    manager.get_queue_backend.return_value = backend
    backend.pop.return_value = None
    queue = BackendQueue(
        manager,
        "q",
        monitor=monitor,
        depth_sample_every=1,
    )
    queue_ref.append(queue)

    assert queue.pop() is None
    assert queue._close_complete is True
    backend.queue_len.assert_not_called()
    monitor.on_queue_depth.assert_not_called()


def test_direct_durability_push_failure_reports_monitor_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    queue, _backend, monitor = _queue_with_backend()
    failure = QueueError("push failed", queue_name="q", operation="push")
    monkeypatch.setattr(queue, "_push", MagicMock(side_effect=failure))
    request = Request("https://example.com/direct")

    with pytest.raises(QueueError) as raised:
        queue._push_with_durability(request)  # noqa: SLF001
    assert raised.value is failure
    monitor.on_error.assert_called_once_with("push", failure)

    monitor.on_error.reset_mock()
    with pytest.raises(QueueError) as raised:
        queue.push(request)
    assert raised.value is failure
    monitor.on_error.assert_called_once_with("push", failure)
