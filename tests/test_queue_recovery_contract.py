from unittest.mock import MagicMock

import pytest
from scrapy import Request

from scrapy_extension.exceptions import (
    QueueError,
)
from scrapy_extension.queue.queue import BackendQueue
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


def test_named_project_leaves_unattributed_checkpoint_intact(manager):
    original = ring(manager)
    original.push(Request(URL))
    original.close()
    named = ring(manager, project_name="other")
    assert named.pop() is None
    named.close()
    assert ring(manager).pop().url == URL
