from concurrent.futures import ThreadPoolExecutor
from threading import Event
from unittest.mock import MagicMock

import pytest
from scrapy import Request

from scrapy_extension.exceptions import (
    QueueError,
)
from scrapy_extension.queue.queue import BackendQueue
from scrapy_extension.queue.strategies.composite import CompositeQueueStrategy
from scrapy_extension.queue.strategies.ring_buffer import RingBufferQueueStrategy


@pytest.fixture
def manager():
    cm = MagicMock()
    state = {}
    storage = cm.get_storage_backend.return_value
    storage.retrieve.side_effect = state.get
    storage.store.side_effect = state.__setitem__
    storage.delete.side_effect = lambda key: state.pop(key, None)
    return cm


def ring(cm, **kwargs):
    return BackendQueue(
        cm, "jobs", queue_strategy=RingBufferQueueStrategy(cm), **kwargs
    )


URL = "https://example.org/"


def test_passthrough_cannot_replace_held_state(manager):
    original = ring(manager)
    original.push(Request(URL))
    original.close()
    other = BackendQueue(manager, "jobs")
    with pytest.raises(QueueError, match="fenced"):
        other.close()
    other.close(lossy=True)
    assert ring(manager).pop().url == URL


@pytest.mark.parametrize("owner", [None, "worker"])
def test_project_isolation(manager, owner):
    a = ring(manager, project_name="alpha", snapshot_owner=owner)
    a.push(Request(URL))
    a.close()
    b = ring(manager, project_name="beta", snapshot_owner=owner)
    assert b.pop() is None
    b.close()
    assert ring(manager, project_name="alpha", snapshot_owner=owner).pop().url == URL


@pytest.mark.parametrize("strategy", [RingBufferQueueStrategy, CompositeQueueStrategy])
def test_close_waits_for_atomic_recovery(manager, strategy, monkeypatch):
    entered, release, closing = Event(), Event(), Event()
    monitor = MagicMock()
    queue = BackendQueue(
        manager, "jobs", queue_strategy=strategy(manager), monitor=monitor
    )
    queue.push(Request(URL))

    def interrupt(_name):
        entered.set()
        release.wait(5)
        raise KeyboardInterrupt

    begin_close = queue._strategy.begin_close

    def closing_started():
        begin_close()
        closing.set()

    monkeypatch.setattr(queue._strategy, "begin_close", closing_started)

    monitor.on_pop.side_effect = interrupt
    with ThreadPoolExecutor(2) as pool:
        pop = pool.submit(queue.pop)
        assert entered.wait(2)
        shutdown = pool.submit(queue.close)
        try:
            assert closing.wait(2)
            assert not shutdown.done()
        finally:
            release.set()
        with pytest.raises(KeyboardInterrupt):
            pop.result(timeout=2)
        shutdown.result(timeout=2)
    restored = BackendQueue(manager, "jobs", queue_strategy=strategy(manager))
    assert restored.pop().url == URL


@pytest.mark.parametrize("failure", [ValueError(), KeyboardInterrupt()])
@pytest.mark.parametrize("permanent", [True, False])
def test_recovery_outcome(manager, failure, permanent):
    strategy = MagicMock()
    queue = BackendQueue(manager, "jobs", queue_strategy=strategy)
    strategy.push.side_effect = [failure] * 3 if permanent else [failure, None]
    result = queue._repush_after_failed_pop(b"data", 0)
    expected = failure if permanent or isinstance(failure, KeyboardInterrupt) else None
    assert result is expected
    assert strategy.push.call_count == (3 if permanent else 2)


def test_named_project_leaves_unattributed_checkpoint_intact(manager):
    original = ring(manager)
    original.push(Request(URL))
    original.close()
    named = ring(manager, project_name="other")
    assert named.pop() is None
    named.close()
    assert ring(manager).pop().url == URL


def test_atomic_monitor_reentrant_close_fails_fast(manager):
    monitor = MagicMock()
    queue = ring(manager, monitor=monitor)
    queue.push(Request(URL))
    errors = []

    def reenter(_name):
        try:
            queue.close()
        except QueueError as error:
            errors.append(error)

    monitor.on_pop.side_effect = reenter
    assert queue.pop().url == URL
    assert len(errors) == 1
    queue.close()
