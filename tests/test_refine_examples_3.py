"""Round-5 regression coverage for examples and the integration harness."""

from __future__ import annotations

import ast
import importlib
import importlib.util
import json
import re
from pathlib import Path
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


def _readme_python_blocks() -> list[str]:
    readme = (_EXAMPLES_ROOT / "README.md").read_text(encoding="utf-8")
    return re.findall(r"```python\n(.*?)```", readme, flags=re.DOTALL)


def _literal_assignments(block: str) -> dict[str, Any]:
    """Return top-level literal assignment values from a snippet."""
    tree = ast.parse(block)
    assignments: dict[str, Any] = {}
    for node in tree.body:
        if (
            isinstance(node, ast.Assign)
            and len(node.targets) == 1
            and isinstance(node.targets[0], ast.Name)
        ):
            try:
                value = ast.literal_eval(node.value)
            except (TypeError, ValueError, SyntaxError):
                continue
            assignments[node.targets[0].id] = value
    return assignments


def test_examples_readme_python_blocks_compile_and_settings_validate() -> None:
    """Every documented settings mode must satisfy its backend model."""
    from scrapy_extension.settings.elasticsearch import ElasticSearchSettings
    from scrapy_extension.settings.kafka import KafkaSettings
    from scrapy_extension.settings.rabbitmq import RabbitMQSettings
    from scrapy_extension.settings.redis import RedisSettings
    from scrapy_extension.settings.rocketmq import RocketMQSettings

    prefixes: dict[str, Any] = {
        "SCRAPY_REDIS_": RedisSettings,
        "SCRAPY_KAFKA_": KafkaSettings,
        "SCRAPY_RABBITMQ_": RabbitMQSettings,
        "SCRAPY_ROCKETMQ_": RocketMQSettings,
        "SCRAPY_ELASTICSEARCH_": ElasticSearchSettings,
    }
    blocks = _readme_python_blocks()
    assert blocks
    validated_prefixes: set[str] = set()
    redis_modes: set[str] = set()
    redis_configs: list[dict[str, Any]] = []
    for block in blocks:
        ast.parse(block)
        assignments = _literal_assignments(block)
        for prefix, model in prefixes.items():
            fields = {
                name.removeprefix(prefix).lower(): value
                for name, value in assignments.items()
                if name.startswith(prefix)
            }
            if not fields:
                continue
            validated_prefixes.add(prefix)
            if prefix == "SCRAPY_REDIS_":
                model(**fields)
                redis_modes.add(str(fields.get("mode", "standalone")))
                redis_configs.append(fields)
            else:
                model(**fields)

    assert validated_prefixes == set(prefixes)
    assert redis_modes >= {"standalone", "sentinel", "cluster"}
    remote_redis_configs = [
        config
        for config in redis_configs
        if config.get("mode") in {"sentinel", "cluster"}
        or str(config.get("host", "")).endswith(".internal")
    ]
    assert remote_redis_configs
    for config in remote_redis_configs:
        assert config.get("ssl_enabled") is True, config
        assert config.get("ssl_cafile"), config

    tenant_blocks = [block for block in blocks if "class TenantSpider" in block]
    assert len(tenant_blocks) == 1
    tenant_tree = ast.parse(tenant_blocks[0])
    tenant_class = next(
        node
        for node in tenant_tree.body
        if isinstance(node, ast.ClassDef) and node.name == "TenantSpider"
    )
    settings_node = next(
        node
        for node in tenant_class.body
        if isinstance(node, ast.Assign)
        and len(node.targets) == 1
        and isinstance(node.targets[0], ast.Name)
        and node.targets[0].id == "backend_settings"
    )
    tenant_settings = ast.literal_eval(settings_node.value)
    assert RedisSettings(**tenant_settings).ssl_enabled is True


def test_example_spider_parse_flows_through_real_pipeline_and_dupefilter(
    examples_on_path: Path,
) -> None:
    """Run an example spider through real extension components without brokers."""
    from scrapy.http import HtmlResponse, Request
    from scrapy.settings import Settings

    from scrapy_extension.dupefilter.dupefilter import BackendDupeFilter
    from scrapy_extension.pipeline.pipeline import BackendPipeline

    del examples_on_path
    items_module = importlib.import_module("examples.items")
    spider_module = importlib.import_module("examples.spiders.quotes_redis")

    class _MemoryStorage:
        def __init__(self) -> None:
            self.stored: dict[str, tuple[bytes, int | None]] = {}

        def store(self, key: str, value: bytes, ttl: int | None = None) -> None:
            self.stored[key] = (value, ttl)

    class _MemoryManager:
        def __init__(self, storage: _MemoryStorage) -> None:
            self.storage = storage
            self.closed = False

        def get_storage_backend(self) -> _MemoryStorage:
            return self.storage

        def close(self) -> None:
            self.closed = True

    storage = _MemoryStorage()
    manager = _MemoryManager(storage)
    spider = spider_module.QuotesRedisSpider()
    html = """
    <html><body>
      <div class="quote">
        <span class="text">\u201cCuriosity has its own reason for existing.\u201d</span>
        <small class="author">Albert Einstein</small>
        <div class="tags"><a class="tag">science</a></div>
      </div>
      <li class="next"><a href="/page/2/">Next</a></li>
    </body></html>
    """
    response = HtmlResponse(
        url="https://quotes.toscrape.com/",
        body=html.encode(),
        encoding="utf-8",
    )
    results = list(spider.parse(response))
    items = [result for result in results if isinstance(result, items_module.QuoteItem)]
    requests = [result for result in results if isinstance(result, Request)]
    assert len(items) == 1
    assert len(requests) == 1

    pipeline = BackendPipeline(manager, key_prefix="items")
    pipeline.open_spider(spider)
    try:
        assert pipeline.process_item(items[0], spider) is items[0]
    finally:
        pipeline.close_spider(spider)
    assert manager.closed is True
    assert len(storage.stored) == 1
    key, (payload, ttl) = next(iter(storage.stored.items()))
    assert key.startswith("items:quotes_redis:")
    assert ttl is None
    assert json.loads(payload.decode()) == {
        "text": "\u201cCuriosity has its own reason for existing.\u201d",
        "author": "Albert Einstein",
        "tags": ["science"],
    }

    dupefilter = BackendDupeFilter.from_settings(
        Settings(
            {
                "SCRAPY_DEDUP_STRATEGY": "memory",
                "SCRAPY_DUPEFILTER_KEY": "dupefilter:{spider}",
            }
        )
    )
    dupefilter.open(spider)
    try:
        assert dupefilter.request_seen(requests[0]) is False
        assert dupefilter.request_seen(requests[0]) is True
    finally:
        dupefilter.close("test-complete")


def test_integration_documented_commands_include_global_gate() -> None:
    """Documented live-suite commands must include the tier opt-in gate."""
    for path in sorted(_INTEGRATION_ROOT.glob("test_*.py")):
        text = path.read_text(encoding="utf-8")
        if "pytest tests/integration" not in text:
            continue
        assert "SCRAPY_TEST_INTEGRATION=1" in text, path.name

    compose = (_INTEGRATION_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    for name in (
        "SCRAPY_TEST_INTEGRATION",
        "SCRAPY_TEST_REDIS_URL",
        "SCRAPY_TEST_MONGODB_URI",
        "SCRAPY_TEST_ES_HOSTS",
        "SCRAPY_TEST_KAFKA_BOOTSTRAP",
        "SCRAPY_TEST_RABBITMQ_URL",
        "SCRAPY_TEST_ROCKETMQ_NAMESRV",
    ):
        assert f"{name}=" in compose, name


def test_es_perf_regression_gate_requires_exact_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A false-y opt-in value must not admit the ES perf test."""
    path = _INTEGRATION_ROOT / "test_es_perf_regression.py"

    def integration_gate_conditions(value: str) -> list[Any]:
        monkeypatch.setenv("SCRAPY_TEST_INTEGRATION", value)
        monkeypatch.delenv("SCRAPY_TEST_ES_HOSTS", raising=False)
        module = _load_module(path, f"_refine_es_perf_{value}")
        marks = module.pytestmark
        if not isinstance(marks, list):
            marks = [marks]
        conditions: list[Any] = []
        for mark in marks:
            raw = getattr(mark, "mark", mark)
            if raw.name == "skipif" and "integration opt-in" in raw.kwargs.get(
                "reason", ""
            ):
                conditions.append(raw.args[0])
        return conditions

    assert integration_gate_conditions("0") == [True]
    assert integration_gate_conditions("false") == [True]
    assert integration_gate_conditions("1") == [False]


@pytest.fixture(scope="module")
def rocketmq_integration() -> Any:
    return _load_module(
        _INTEGRATION_ROOT / "test_rocketmq_integration.py",
        "_refine_rocketmq_integration_3",
    )


def test_rocketmq_precreate_blank_env_overrides_fall_back(
    rocketmq_integration: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Blank overrides must not produce empty argv entries or host-unreachable defaults."""
    module = rocketmq_integration
    for name in (
        "SCRAPY_TEST_ROCKETMQ_TOPIC_PRECREATE",
        "SCRAPY_TEST_ROCKETMQ_MQADMIN_BIN",
        "SCRAPY_TEST_ROCKETMQ_BROKER_CONTAINER",
        "SCRAPY_TEST_ROCKETMQ_BROKER_ADDR",
        "SCRAPY_TEST_ROCKETMQ_INTERNAL_NAMESRV",
    ):
        monkeypatch.delenv(name, raising=False)

    topic = "scrapy-queue_inttest-topic"
    monkeypatch.setenv("SCRAPY_TEST_ROCKETMQ_TOPIC_PRECREATE", "mqadmin")
    assert module._topic_precreate_command(topic) == [
        "mqadmin",
        "updateTopic",
        "-n",
        "localhost:9876",
        "-b",
        "127.0.0.1:10911",
        "-t",
        topic,
    ]

    monkeypatch.setenv("SCRAPY_TEST_ROCKETMQ_MQADMIN_BIN", "   ")
    monkeypatch.setenv("SCRAPY_TEST_ROCKETMQ_INTERNAL_NAMESRV", "  \t ")
    monkeypatch.setenv("SCRAPY_TEST_ROCKETMQ_BROKER_ADDR", "")
    assert module._topic_precreate_command(topic) == [
        "mqadmin",
        "updateTopic",
        "-n",
        "localhost:9876",
        "-b",
        "127.0.0.1:10911",
        "-t",
        topic,
    ]

    monkeypatch.setenv(
        "SCRAPY_TEST_ROCKETMQ_MQADMIN_BIN", " /opt/rocketmq/bin/mqadmin "
    )
    monkeypatch.setenv("SCRAPY_TEST_ROCKETMQ_INTERNAL_NAMESRV", " namesrv:9876 ")
    monkeypatch.setenv("SCRAPY_TEST_ROCKETMQ_BROKER_ADDR", " broker:10911 ")
    assert module._topic_precreate_command(topic) == [
        "/opt/rocketmq/bin/mqadmin",
        "updateTopic",
        "-n",
        "namesrv:9876",
        "-b",
        "broker:10911",
        "-t",
        topic,
    ]

    monkeypatch.setenv("SCRAPY_TEST_ROCKETMQ_TOPIC_PRECREATE", "docker")
    monkeypatch.setenv("SCRAPY_TEST_ROCKETMQ_BROKER_CONTAINER", "   ")
    monkeypatch.setenv("SCRAPY_TEST_ROCKETMQ_INTERNAL_NAMESRV", "")
    monkeypatch.setenv("SCRAPY_TEST_ROCKETMQ_BROKER_ADDR", "  ")
    command = module._topic_precreate_command(topic)
    assert command is not None
    assert command[:5] == [
        "docker",
        "exec",
        "scrapy-ext-rocketmq-broker",
        "sh",
        "-c",
    ]
    assert "-n rocketmq-namesrv:9876" in command[5]
    assert "-b scrapy-ext-rocketmq-broker:10911" in command[5]

    monkeypatch.setenv("SCRAPY_TEST_ROCKETMQ_TOPIC_PRECREATE", "   ")
    assert module._topic_precreate_command(topic) == command


def test_elasticsearch_outcome_safety_helper_formats_ipv6_host_header() -> None:
    path = _INTEGRATION_ROOT / "test_elasticsearch_outcome_safety_integration.py"
    module = _load_module(path, "_refine_es_outcome_safety_3")
    assert module._upstream_host_header("::1", 9200) == "[::1]:9200"
    assert module._upstream_host_header("localhost", 9200) == "localhost:9200"
    assert module._upstream_host_header("127.0.0.1", 9200) == "127.0.0.1:9200"
