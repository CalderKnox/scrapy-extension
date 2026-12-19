"""Integration fixes from the round-2 coordinator pass."""

from __future__ import annotations

from typing import Any

import pytest

import scrapy_extension.backends.connectors._manager as manager_module
from scrapy_extension.backends.connectors import ConnectionManager
from scrapy_extension.backends.sqs import (
    SqsQueueNameGeneration,
    _physical_queue_name,
)
from scrapy_extension.exceptions import ConfigurationError
from scrapy_extension.queue.strategies._names import strategy_queue_name
from scrapy_extension.settings import RedisSettings, Settings
from scrapy_extension.settings._broker_endpoints import (
    normalize_kafka_broker_endpoints,
    normalize_rocketmq_namesrv_endpoints,
)
from scrapy_extension.settings._endpoint_validation import parse_endpoint_host
from scrapy_extension.settings.mongodb import _normalize_mongodb_seed_host
from scrapy_extension.settings.redis import normalize_redis_host


@pytest.mark.parametrize(
    ("env_name", "settings_type", "field_name"),
    [
        ("SCRAPY_REDIS_SOCKET_TIMEOUT", RedisSettings, "socket_timeout"),
        ("SCRAPY_RETRY_ATTEMPTS", Settings, "retry_attempts"),
    ],
)
@pytest.mark.parametrize("raw_value", ["nan", "inf", "01", "+1", "1_0"])
def test_environment_scalar_errors_preserve_field_attribution(
    monkeypatch: pytest.MonkeyPatch,
    env_name: str,
    settings_type: type[Any],
    field_name: str,
    raw_value: str,
) -> None:
    monkeypatch.setenv(env_name, raw_value)

    with pytest.raises(ConfigurationError) as exc_info:
        settings_type()

    assert exc_info.value.setting_name == field_name
    assert exc_info.value.setting_value is None


class _BackoffStub:
    _backoff_budget_warned = False

    def _reactor_io_timeout(self) -> float:
        return 5.0


def test_backoff_budget_warning_handles_huge_attempt_counts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    diagnostics: list[str] = []
    monkeypatch.setattr(
        manager_module,
        "_log_diagnostic",
        lambda _log, message, *_args: diagnostics.append(message),
    )
    stub = _BackoffStub()

    ConnectionManager._warn_backoff_budget_once(
        stub,  # type: ignore[arg-type]
        retry_attempts=100_000,
        retry_delay=1.0,
    )

    assert stub._backoff_budget_warned is True
    assert len(diagnostics) == 1
    assert "retry backoff" in diagnostics[0]


def test_backoff_budget_warning_ignores_nonfinite_delay(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    diagnostics: list[str] = []
    monkeypatch.setattr(
        manager_module,
        "_log_diagnostic",
        lambda _log, message, *_args: diagnostics.append(message),
    )
    stub = _BackoffStub()

    ConnectionManager._warn_backoff_budget_once(
        stub,  # type: ignore[arg-type]
        retry_attempts=3,
        retry_delay=float("nan"),
    )

    assert stub._backoff_budget_warned is False
    assert diagnostics == []


@pytest.mark.parametrize("raw_host", ["0x.1", "0x.0", "0X.0X7F", "0x.0.0.0"])
def test_zero_digit_hex_labels_are_rejected_as_numeric_ipv4_lookalikes(
    raw_host: str,
) -> None:
    """``socket.inet_aton`` treats ``0x.1`` as an IPv4 literal; reject it."""
    assert parse_endpoint_host(raw_host) is None
    with pytest.raises(ConfigurationError):
        normalize_kafka_broker_endpoints(f"{raw_host}:9092", "bootstrap_servers")
    with pytest.raises(ConfigurationError):
        normalize_rocketmq_namesrv_endpoints(f"{raw_host}:8081")
    with pytest.raises(ConfigurationError):
        normalize_redis_host(raw_host)
    with pytest.raises(ConfigurationError):
        _normalize_mongodb_seed_host(raw_host, "uri")


@pytest.mark.parametrize("raw_host", ["127.1", "0177.0.0.1", "0x7f.0.0.1"])
def test_mongodb_seed_host_rejects_ambiguous_numeric_ipv4_forms(
    raw_host: str,
) -> None:
    with pytest.raises(ConfigurationError):
        _normalize_mongodb_seed_host(raw_host, "uri")


def test_surrogate_queue_identities_hash_deterministically() -> None:
    """Surrogate identities match the Kafka surrogatepass hashing contract."""
    strategy_name = strategy_queue_name(
        "q", namespace="worker", discriminator="w\ud800"
    )
    assert strategy_name == strategy_queue_name(
        "q", namespace="worker", discriminator="w\ud800"
    )
    assert strategy_name.startswith("scrapyext-v2-worker-")
    physical_sqs_name = _physical_queue_name(
        "scrapy-", "q\ud800", SqsQueueNameGeneration.V2
    )
    assert physical_sqs_name.startswith("scrapyext-v2-")
