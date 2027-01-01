"""DynamoDB validation must precede admission to the retry buffer."""

from unittest.mock import MagicMock, patch

import pytest

from scrapy_extension.backends.dynamodb import DynamoDBBackend
from scrapy_extension.exceptions import StorageError
from scrapy_extension.settings import DynamoDBSettings
from scrapy_extension.storage.strategies.batched import BatchedStorageStrategy


def _connected() -> tuple[DynamoDBBackend, MagicMock]:
    backend = DynamoDBBackend(DynamoDBSettings())
    with patch("boto3.session.Session") as session:
        resource = session.return_value.resource.return_value
        resource.Table.return_value.table_status = "ACTIVE"
        backend.connect()
    return backend, resource.meta.client.put_item


@pytest.mark.parametrize("ttl", [None, 60])
def test_oversize_rejected_before_admission(ttl: int | None) -> None:
    backend, put = _connected()
    strategy = BatchedStorageStrategy(threshold=2)
    overhead = len("pkbadvalue_scrapy_revision") + 32
    size = 400 * 1024 - overhead + (1 if ttl is None else 0)
    with pytest.raises(ValueError, match="400 KiB"):
        strategy.store(backend, "bad", b"x" * size, ttl=ttl)
    assert strategy.pending == 0
    put.assert_not_called()
    strategy.store(backend, "good", b"value")
    strategy.close()
    assert strategy.pending == 0
    put.assert_called_once()
    assert put.call_args.kwargs["Item"]["pk"] == "good"


def test_transient_failure_retries_only_unwritten_fifo_tail() -> None:
    backend, put = _connected()
    put.side_effect = [None, ValueError("temporary"), None, None, None]
    strategy = BatchedStorageStrategy(threshold=4)
    for key in ("first", "second", "third"):
        strategy.store(backend, key, b"value")
    with pytest.raises(StorageError):
        strategy.flush()
    assert strategy.pending == 2
    strategy.store(backend, "fourth", b"value")
    strategy.close()
    assert strategy.pending == 0
    assert [call.kwargs["Item"]["pk"] for call in put.call_args_list] == [
        "first",
        "second",
        "second",
        "third",
        "fourth",
    ]
