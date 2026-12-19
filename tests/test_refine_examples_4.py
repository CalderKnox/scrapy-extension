"""Round-6 regression coverage for examples and the integration harness."""

from __future__ import annotations

import ast
import importlib
import importlib.util
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

_REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
_EXAMPLES_ROOT = _REPOSITORY_ROOT / "examples"
_INTEGRATION_ROOT = _REPOSITORY_ROOT / "tests" / "integration"


def _load_module(path: Path, name: str) -> Any:
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def examples_on_path(monkeypatch: pytest.MonkeyPatch) -> Path:
    """Make the ``examples`` package importable without installing it."""
    monkeypatch.syspath_prepend(str(_EXAMPLES_ROOT))
    return _EXAMPLES_ROOT


def test_connection_manager_example_key_fits_elasticsearch_name_limit(
    examples_on_path: Path,
) -> None:
    """Example keys must satisfy the ES logical-name byte limit for any author."""
    from scrapy_extension.backends.elasticsearch import _validate_elasticsearch_name
    from scrapy_extension.core.types import KEY_NAME_PATTERN

    del examples_on_path
    module = importlib.import_module("examples.spiders.quotes_connection_manager")
    item = module.QuoteItem()
    item["author"] = "Long Author " * 60
    item["text"] = "A very long quote"

    key = module._quote_key(item)  # noqa: SLF001 - tested example helper

    assert len(key.encode("utf-8")) <= 256
    assert KEY_NAME_PATTERN.fullmatch(key)
    _validate_elasticsearch_name(key, "key")
    assert module._quote_key(item) == key  # noqa: SLF001 - deterministic

    other = module.QuoteItem()
    other["author"] = "Long Author " * 59 + "Different"
    other["text"] = "A very long quote"
    other_key = module._quote_key(other)  # noqa: SLF001 - tested example helper
    assert len(other_key.encode("utf-8")) <= 256
    assert other_key != key

    short = module.QuoteItem()
    short["author"] = "Albert Einstein"
    short["text"] = "Curiosity"
    short_key = module._quote_key(short)  # noqa: SLF001 - tested example helper
    assert short_key.startswith("quote:Albert-Einstein:")
    assert len(short_key.encode("utf-8")) < 256


def test_integration_redis_helpers_decode_percent_encoded_userinfo(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """RFC 3986 percent-encoded URL userinfo must reach RedisSettings decoded."""
    redis_module = _load_module(
        _INTEGRATION_ROOT / "test_redis_integration.py",
        "_refine_redis_integration_4",
    )
    settings = redis_module._settings_from_url(  # noqa: SLF001 - tested helper
        "redis://user%40corp:p%40ss%3Aword@localhost:6380/2",
        namespace="inttest-refine",
    )
    assert settings.username == "user@corp"
    assert settings.password is not None
    assert settings.password.get_secret_value() == "p@ss:word"
    assert (settings.host, settings.port, settings.db) == ("localhost", 6380, 2)

    password_only = redis_module._settings_from_url(  # noqa: SLF001 - tested helper
        "redis://:p%40ss@localhost:6379/0",
        namespace="inttest-refine",
    )
    assert password_only.username is None
    assert password_only.password is not None
    assert password_only.password.get_secret_value() == "p@ss"

    multi_module = _load_module(
        _INTEGRATION_ROOT / "test_multi_backend_e2e.py",
        "_refine_multi_backend_e2e_4",
    )
    monkeypatch.setenv(
        "SCRAPY_TEST_REDIS_URL",
        "redis://user%40corp:p%40ss@localhost:6379/1",
    )
    multi_settings = multi_module._redis_settings()  # noqa: SLF001 - tested helper
    assert multi_settings.username == "user@corp"
    assert multi_settings.password is not None
    assert multi_settings.password.get_secret_value() == "p@ss"
    assert multi_settings.db == 1


def test_integration_rabbitmq_helper_decodes_userinfo_and_vhost(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AMQP URL userinfo and vhost components must be percent-decoded."""
    for name in (
        "SCRAPY_TEST_RABBITMQ_USERNAME",
        "SCRAPY_TEST_RABBITMQ_PASSWORD",
        "SCRAPY_TEST_RABBITMQ_SSL_CAFILE",
    ):
        monkeypatch.delenv(name, raising=False)
    module = _load_module(
        _INTEGRATION_ROOT / "test_rabbitmq_integration.py",
        "_refine_rabbitmq_integration_4",
    )

    settings = module._settings_from_url(  # noqa: SLF001 - tested helper
        "amqp://user%40corp:p%40ss@localhost:5672/%2F"
    )
    assert settings.username == "user@corp"
    assert settings.password.get_secret_value() == "p@ss"
    assert settings.virtual_host == "/"

    custom = module._settings_from_url(  # noqa: SLF001 - tested helper
        "amqp://localhost:5672/team%2Dvhost"
    )
    assert custom.virtual_host == "team-vhost"

    monkeypatch.setenv("SCRAPY_TEST_RABBITMQ_USERNAME", "env-user")
    monkeypatch.setenv("SCRAPY_TEST_RABBITMQ_PASSWORD", "env-password")
    overridden = module._settings_from_url(  # noqa: SLF001 - tested helper
        "amqp://encoded%20user:encoded%20pass@localhost:5672/"
    )
    assert overridden.username == "env-user"
    assert overridden.password.get_secret_value() == "env-password"


def test_rocketmq_integration_deadlines_use_monotonic_clock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """RocketMQ polling deadlines must not depend on the wall clock."""
    path = _INTEGRATION_ROOT / "test_rocketmq_integration.py"
    source = path.read_text(encoding="utf-8")
    assert "time.time(" not in source
    assert "time.monotonic()" in source
    ast.parse(source)
    module = _load_module(path, "_refine_rocketmq_integration_4")

    class _Clock:
        def __init__(self) -> None:
            self.now = 0.0
            self.monotonic_calls = 0

        def monotonic(self) -> float:
            self.monotonic_calls += 1
            return self.now

    clock = _Clock()

    class _FakeBackend:
        _receive_error_observer: Any = None

        def __init__(self) -> None:
            self.clock = clock

        def pop_with_ack(self, _queue: str, _timeout: float) -> tuple[None, None]:
            self.clock.now += 1.0
            return None, None

    backend = _FakeBackend()
    monkeypatch.setattr(module, "time", SimpleNamespace(monotonic=clock.monotonic))

    received, npe_hits = module._drain(  # noqa: SLF001 - tested helper
        backend,
        "jobs",
        1,
        deadline_s=2.5,
    )

    assert received == []
    assert npe_hits == 0
    assert clock.monotonic_calls >= 2
    assert backend._receive_error_observer is None  # noqa: SLF001 - helper contract


def test_documented_harness_and_example_guidance_matches_current_behavior() -> None:
    """Checked-in commands and comments must reflect the current test harness."""
    compose = (_INTEGRATION_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    for setting in (
        "SCRAPY_TEST_ES_OUTCOME_SAFETY=1",
        "SCRAPY_TEST_PULSAR_URL=pulsar://localhost:6650",
        "SCRAPY_TEST_MEMCACHED_HOST=127.0.0.1",
        "SCRAPY_TEST_SQS_ENDPOINT=http://localhost:4566",
        "SCRAPY_TEST_DYNAMODB_ENDPOINT=http://localhost:4566",
        "AWS_ACCESS_KEY_ID=test",
    ):
        assert setting in compose, setting

    bench = (_INTEGRATION_ROOT / "bench_es_push_refresh.py").read_text(encoding="utf-8")
    assert "uv run --no-sync python" in bench
    assert "uv run python" not in bench

    rocket_conf = (_INTEGRATION_ROOT / "rocketmq-broker.conf").read_text(
        encoding="utf-8"
    )
    assert "rocketmq-client-python" not in rocket_conf
    assert "brokerIP1=127.0.0.1" in rocket_conf
    rocket_test = (_INTEGRATION_ROOT / "test_rocketmq_integration.py").read_text(
        encoding="utf-8"
    )
    assert "unique per test" in rocket_test

    settings_text = (_EXAMPLES_ROOT / "examples" / "settings.py").read_text(
        encoding="utf-8"
    )
    for backend in ("pulsar", "sqs", "memcached", "dynamodb"):
        assert backend in settings_text
