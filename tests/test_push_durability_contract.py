"""Check backend durability defaults and per-operation evidence."""

from __future__ import annotations

from dataclasses import FrozenInstanceError
from unittest.mock import Mock

import pytest

from scrapy_extension.backends.base import QueueBackend
from scrapy_extension.backends.elasticsearch import ElasticSearchBackend
from scrapy_extension.backends.kafka import KafkaBackend
from scrapy_extension.backends.mongodb import MongoDBBackend
from scrapy_extension.backends.pulsar import PulsarBackend
from scrapy_extension.backends.redis import RedisBackend
from scrapy_extension.backends.rocketmq import RocketMQBackend
from scrapy_extension.backends.sqs import SqsBackend
from scrapy_extension.queue.strategies.base import _PreparedQueuePush

DURABLE_BACKEND_CLASSES = [
    RedisBackend,
    MongoDBBackend,
    ElasticSearchBackend,
    KafkaBackend,
    PulsarBackend,
    RocketMQBackend,
    SqsBackend,
]


@pytest.mark.parametrize(
    "backend_cls", DURABLE_BACKEND_CLASSES, ids=lambda cls: cls.__name__
)
def test_real_durable_backend_pinned(backend_cls: type[QueueBackend]) -> None:
    # Production durability gate: `self._push_is_durable is True` (base.py:590).
    assert backend_cls._push_is_durable is True


def test_base_default_is_not_durable() -> None:
    """Discrimination proof: the QueueBackend base default is False, so only an
    explicit ``_push_is_durable = True`` declaration passes the pin above — a
    backend that dropped the ClassVar would inherit False and fail."""
    assert QueueBackend._push_is_durable is False


@pytest.mark.parametrize("receipt", [True, False, 1, 0, None, "yes", object()])
def test_prepared_route_accepts_only_literal_true(receipt):
    commit = Mock(return_value=receipt)
    route = _PreparedQueuePush(backend_route=True, _commit=commit)
    with pytest.raises(FrozenInstanceError):
        route.backend_route = False
    assert route.commit(b"payload", require_durable=True) is (receipt is True)
    commit.assert_called_once_with(b"payload", True)
