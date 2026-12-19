"""Regression coverage for audited examples and integration harness."""

from __future__ import annotations

import importlib
import importlib.util
import json
import re
from pathlib import Path
from typing import Any

import pytest
import tomllib

_REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
_EXAMPLES_ROOT = _REPOSITORY_ROOT / "examples"


@pytest.fixture
def examples_on_path(monkeypatch: pytest.MonkeyPatch) -> Path:
    """Make the ``examples`` package importable without installing it."""
    monkeypatch.syspath_prepend(str(_EXAMPLES_ROOT))
    return _EXAMPLES_ROOT


def _example_spiders() -> dict[str, Any]:
    from scrapy.settings import Settings
    from scrapy.spiderloader import SpiderLoader

    loader = SpiderLoader.from_settings(
        Settings({"SPIDER_MODULES": ["examples.spiders"]})
    )
    return {name: loader.load(name) for name in loader.list()}


def _backend_settings_models() -> dict[Any, type[Any]]:
    from scrapy_extension import BackendType
    from scrapy_extension.settings.dynamodb import DynamoDBSettings
    from scrapy_extension.settings.elasticsearch import ElasticSearchSettings
    from scrapy_extension.settings.kafka import KafkaSettings
    from scrapy_extension.settings.memcached import MemcachedSettings
    from scrapy_extension.settings.mongodb import MongoDBSettings
    from scrapy_extension.settings.pulsar import PulsarSettings
    from scrapy_extension.settings.rabbitmq import RabbitMQSettings
    from scrapy_extension.settings.redis import RedisSettings
    from scrapy_extension.settings.rocketmq import RocketMQSettings
    from scrapy_extension.settings.sqs import SqsSettings

    return {
        BackendType.REDIS: RedisSettings,
        BackendType.MONGODB: MongoDBSettings,
        BackendType.KAFKA: KafkaSettings,
        BackendType.RABBITMQ: RabbitMQSettings,
        BackendType.ELASTICSEARCH: ElasticSearchSettings,
        BackendType.ROCKETMQ: RocketMQSettings,
        BackendType.PULSAR: PulsarSettings,
        BackendType.SQS: SqsSettings,
        BackendType.MEMCACHED: MemcachedSettings,
        BackendType.DYNAMODB: DynamoDBSettings,
    }


@pytest.mark.parametrize(
    "directory",
    [_EXAMPLES_ROOT, _REPOSITORY_ROOT / "tests" / "integration"],
    ids=["examples-sources", "harness-sources"],
)
def test_scope_python_sources_compile_cleanly(directory: Path) -> None:
    paths = sorted(directory.rglob("*.py"))
    assert paths
    for path in paths:
        compile(path.read_text(encoding="utf-8"), str(path), "exec")


def test_every_example_spider_resolves_valid_components(
    examples_on_path: Path,
) -> None:
    from scrapy.settings import Settings

    from scrapy_extension.backends.connectors import resolve_backend_config

    del examples_on_path
    settings_module = importlib.import_module("examples.settings")
    spiders = _example_spiders()
    assert spiders

    for name, spider_cls in spiders.items():
        settings = Settings()
        settings.setmodule(settings_module, priority="project")
        custom_settings = getattr(spider_cls, "custom_settings", None)
        if custom_settings:
            settings.setdict(custom_settings, priority="spider")

        for type_key, settings_key, capability, component in (
            (
                "SCRAPY_QUEUE_BACKEND_TYPE",
                "SCRAPY_QUEUE_BACKEND_SETTINGS",
                {"queue"},
                "queue",
            ),
            (
                "SCRAPY_SET_BACKEND_TYPE",
                "SCRAPY_SET_BACKEND_SETTINGS",
                {"set"},
                "set",
            ),
            (
                "SCRAPY_STORAGE_BACKEND_TYPE",
                "SCRAPY_STORAGE_BACKEND_SETTINGS",
                {"storage"},
                "storage",
            ),
        ):
            backend_type, config = resolve_backend_config(
                settings,
                type_key,
                settings_key,
                required_capabilities=capability,
                component_name=component,
            )
            assert backend_type, name
            assert isinstance(config, dict), name


def test_mixin_example_spiders_validate_their_backend_settings(
    examples_on_path: Path,
) -> None:
    from scrapy_extension import BackendSpiderMixin

    del examples_on_path
    models = _backend_settings_models()
    spiders = _example_spiders()
    saw_mixin_spider = False

    for spider_cls in spiders.values():
        if not issubclass(spider_cls, BackendSpiderMixin):
            continue
        if spider_cls.backend_type is None:
            continue
        saw_mixin_spider = True
        spider = spider_cls()
        merged = spider._build_backend_settings()
        model = models[spider_cls.backend_type]
        validated = model(**merged)
        assert validated is not None

    assert saw_mixin_spider


def _allowed_example_env_names() -> set[str]:
    allowed: set[str] = set()
    for path in (_REPOSITORY_ROOT / "src" / "scrapy_extension").rglob("*.py"):
        allowed.update(
            re.findall(r"SCRAPY_[A-Z0-9_]+", path.read_text(encoding="utf-8"))
        )
    from scrapy_extension.settings.base import Settings

    for model in (Settings, *_backend_settings_models().values()):
        prefix = str(model.model_config.get("env_prefix", ""))
        for field_name in model.model_fields:
            allowed.add((prefix + field_name).upper())
    return allowed


def test_examples_reference_only_known_scrapy_settings(
    examples_on_path: Path,
) -> None:
    del examples_on_path
    allowed = _allowed_example_env_names()
    example_paths = [
        _EXAMPLES_ROOT / "README.md",
        _EXAMPLES_ROOT / "examples" / "settings.py",
        *sorted((_EXAMPLES_ROOT / "examples" / "spiders").glob("*.py")),
    ]
    unknown: set[tuple[str, str]] = set()
    for path in example_paths:
        for name in re.findall(r"SCRAPY_[A-Z0-9_]+", path.read_text(encoding="utf-8")):
            if name.endswith("_"):
                # Prose wildcards such as ``SCRAPY_QUEUE_BACKEND_*``.
                continue
            if name.startswith("SCRAPY_EXAMPLE_"):
                continue
            if name not in allowed:
                unknown.add((path.name, name))

    assert unknown == set()


def test_queue_only_backend_examples_are_component_scoped(
    examples_on_path: Path,
) -> None:
    del examples_on_path
    settings_text = (_EXAMPLES_ROOT / "examples" / "settings.py").read_text(
        encoding="utf-8"
    )
    readme_text = (_EXAMPLES_ROOT / "README.md").read_text(encoding="utf-8")
    for backend in ("kafka", "rabbitmq", "rocketmq"):
        assert f'SCRAPY_BACKEND_TYPE = "{backend}"' not in settings_text
        assert f'SCRAPY_BACKEND_TYPE = "{backend}"' not in readme_text
        assert f'# SCRAPY_QUEUE_BACKEND_TYPE = "{backend}"' in settings_text


def test_examples_readme_elasticsearch_image_tracks_locked_client() -> None:
    readme = (_EXAMPLES_ROOT / "README.md").read_text(encoding="utf-8")
    compose = (
        _REPOSITORY_ROOT / "tests" / "integration" / "docker-compose.yml"
    ).read_text(encoding="utf-8")
    readme_versions = re.findall(
        r"docker\.elastic\.co/elasticsearch/elasticsearch:(\d+\.\d+\.\d+)",
        readme,
    )
    compose_versions = re.findall(
        r"image:\s*docker\.elastic\.co/elasticsearch/elasticsearch:(\d+\.\d+\.\d+)",
        compose,
    )
    assert len(readme_versions) == 1
    assert len(compose_versions) == 1
    assert readme_versions[0] == compose_versions[0]

    lock = tomllib.loads((_REPOSITORY_ROOT / "uv.lock").read_text(encoding="utf-8"))
    locked = next(
        package["version"]
        for package in lock["package"]
        if package["name"] == "elasticsearch"
    )
    assert ".".join(readme_versions[0].split(".")[:2]) == ".".join(
        locked.split(".")[:2]
    )


class _FakeQueueBackend:
    def __init__(self) -> None:
        self.pushed: list[tuple[str, bytes, float]] = []

    def push(self, queue_name: str, item: bytes, priority: float = 0.0) -> None:
        self.pushed.append((queue_name, item, priority))


class _FakeSetBackend:
    def __init__(self, result: bool = True) -> None:
        self.result = result
        self.added: list[tuple[str, bytes]] = []

    def add(self, set_name: str, item: bytes) -> bool:
        self.added.append((set_name, item))
        return self.result


class _FakeStorageBackend:
    def __init__(self) -> None:
        self.stored: dict[str, bytes] = {}

    def store(self, key: str, data: bytes) -> None:
        self.stored[key] = data


class _FakeManager:
    def __init__(self) -> None:
        self.queue = _FakeQueueBackend()
        self.set = _FakeSetBackend()
        self.storage = _FakeStorageBackend()
        self.closed = False

    def get_queue_backend(self) -> _FakeQueueBackend:
        return self.queue

    def get_set_backend(self) -> _FakeSetBackend:
        return self.set

    def get_storage_backend(self) -> _FakeStorageBackend:
        return self.storage

    def close(self) -> None:
        self.closed = True


def test_quotes_connection_manager_example_uses_valid_keys_and_json_storage(
    examples_on_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from scrapy.http import HtmlResponse

    from scrapy_extension.core.types import KEY_NAME_PATTERN, validate_key_name

    del examples_on_path
    module = importlib.import_module("examples.spiders.quotes_connection_manager")
    manager = _FakeManager()
    monkeypatch.setattr(
        module.ConnectionManager,
        "get_manager",
        staticmethod(lambda *args, **kwargs: manager),
    )

    spider = module.QuotesConnectionManagerSpider()
    html = """
    <html><body>
      <div class="quote">
        <span class="text">\u201cCuriosity has its own reason for existing.\u201d</span>
        <small class="author">Albert Einstein</small>
        <div class="tags"><a class="tag">science</a></div>
      </div>
    </body></html>
    """
    response = HtmlResponse(
        url="https://quotes.toscrape.com",
        body=html.encode(),
        encoding="utf-8",
    )

    results = list(spider.parse(response))

    assert len(results) == 1
    assert results[0]["author"] == "Albert Einstein"
    assert len(manager.set.added) == 1
    assert manager.set.added[0][0] == "seen_quotes"
    item_key = next(iter(manager.storage.stored))
    assert KEY_NAME_PATTERN.fullmatch(item_key)
    validate_key_name(item_key)
    assert manager.set.added[0][1] == item_key.encode()
    stored = json.loads(manager.storage.stored[item_key].decode())
    assert stored["author"] == "Albert Einstein"
    assert stored["tags"] == ["science"]
    assert manager.queue.pushed == [("quote_queue", item_key.encode(), 0.0)]

    spider._on_spider_closed(spider)  # noqa: SLF001 - example lifecycle hook
    assert manager.closed is True


def test_multi_mode_example_parses_endpoint_lists_and_validates_defaults(
    examples_on_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from scrapy_extension.settings.redis import RedisSettings

    del examples_on_path
    for name in (
        "SCRAPY_EXAMPLE_REDIS_ALLOW_REMOTE_PLAINTEXT",
        "SCRAPY_EXAMPLE_REDIS_SENTINELS",
        "SCRAPY_EXAMPLE_REDIS_SENTINEL_MASTER",
        "SCRAPY_EXAMPLE_REDIS_CLUSTER_NODES",
        "SCRAPY_EXAMPLE_REDIS_MODE",
        "REDIS_PASSWORD",
        "REDIS_SENTINEL_PASSWORD",
    ):
        monkeypatch.delenv(name, raising=False)

    path = _EXAMPLES_ROOT / "examples" / "spiders" / "quotes_multi_mode.py"
    spec = importlib.util.spec_from_file_location("_refine_quotes_multi_mode", path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    assert RedisSettings(**module.SENTINEL_CONFIG).mode.value == "sentinel"
    assert RedisSettings(**module.CLUSTER_CONFIG).mode.value == "cluster"

    monkeypatch.setenv(
        "SCRAPY_EXAMPLE_REDIS_SENTINELS",
        " sentinel-a:26379 , , sentinel-b:26379 ",
    )
    assert module._env_endpoint_list(  # noqa: SLF001 - tested example helper
        "SCRAPY_EXAMPLE_REDIS_SENTINELS", "127.0.0.1:26379"
    ) == ["sentinel-a:26379", "sentinel-b:26379"]

    monkeypatch.setenv("SCRAPY_EXAMPLE_REDIS_CLUSTER_NODES", " , ")
    assert module._env_endpoint_list(  # noqa: SLF001 - tested example helper
        "SCRAPY_EXAMPLE_REDIS_CLUSTER_NODES", "127.0.0.1:7000"
    ) == ["127.0.0.1:7000"]
