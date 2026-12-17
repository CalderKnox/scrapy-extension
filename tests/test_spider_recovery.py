"""Regression tests for recovery after spider component construction fails."""

from unittest.mock import MagicMock

import pytest
from scrapy import Spider

from scrapy_extension.backends.base import BackendType
from scrapy_extension.backends.connectors import ConnectionManager
from scrapy_extension.spider.spider_mixin import BackendSpiderMixin


class _Spider(BackendSpiderMixin, Spider):
    backend_type = BackendType.REDIS


def test_invalid_default_queue_key_allows_literal_retry() -> None:
    spider = _Spider(name="a:b")
    manager = MagicMock(spec=ConnectionManager)
    spider._connection_manager = manager

    with pytest.raises(ValueError, match="Identity field 'spider'"):
        spider.get_queue()

    assert "queue" not in spider._component_constructions
    queue = spider.get_queue("literal")
    assert queue.queue_name == "literal"
    spider.close_backend()
    manager.close.assert_called_once_with()
