"""Regression tests for retryable pipeline teardown."""

import threading
from types import SimpleNamespace

import pytest

from scrapy_extension.pipeline.pipeline import BackendPipeline


def test_interrupted_store_wait_allows_close_retry(mocker):
    manager = mocker.MagicMock()
    strategy = mocker.MagicMock()
    pipeline = BackendPipeline(manager, storage_strategy=strategy)
    spider = SimpleNamespace(name="recovery", crawler=None)
    entered = threading.Event()
    release = threading.Event()

    def store(item, _spider):
        entered.set()
        assert release.wait(5)
        return item

    mocker.patch.object(pipeline, "_process_item_unlocked", side_effect=store)
    worker = threading.Thread(target=pipeline._process_item_sync, args=({}, spider))
    worker.start()
    try:
        assert entered.wait(5)
        mocker.patch.object(
            pipeline._store_condition, "wait", side_effect=[KeyboardInterrupt()]
        )
        with pytest.raises(KeyboardInterrupt):
            pipeline.close_spider(spider)
    finally:
        release.set()
        worker.join(5)
    assert not worker.is_alive()
    strategy.close.assert_not_called()
    manager.close.assert_not_called()
    with pytest.raises(RuntimeError, match="pipeline close must be retried"):
        pipeline._process_item_sync({}, spider)

    pipeline.close_spider(spider)
    pipeline.close_spider(spider)
    strategy.close.assert_called_once_with()
    manager.close.assert_called_once_with()
