"""Round-8 documentation and API-contract consistency checks.

These tests pin the factual answers to the questions operators and plugin
authors ask from the active documentation: links and anchors, root export
tables, documented settings and defaults, executable configuration snippets,
and the behavior described in the migration, security, tutorial, and playbook
documents.
"""

from __future__ import annotations

import ast
import fnmatch
import importlib
import inspect
import re
import types
import uuid
from enum import Enum
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError
from scrapy.settings import Settings as ScrapySettings

import scrapy_extension
from scrapy_extension.backends._json_codec import JSONSerializer, secret_value
from scrapy_extension.backends.connectors import ConnectionManager
from scrapy_extension.exceptions import ConfigurationError
from scrapy_extension.pipeline.pipeline import BackendPipeline
from scrapy_extension.queue.strategies.factory import (
    QueueStrategyType,
    build_queue_strategy,
)
from scrapy_extension.settings import Settings
from scrapy_extension.settings.mongodb import (
    MongoDBSettings,
    validate_mongodb_write_concern,
)
from scrapy_extension.settings.rabbitmq import RabbitMQSettings

_REPOSITORY_ROOT = Path(__file__).resolve().parents[1]


def _active_markdown() -> list[Path]:
    documents = [
        _REPOSITORY_ROOT / "README.md",
        _REPOSITORY_ROOT / "examples" / "README.md",
        *sorted((_REPOSITORY_ROOT / "docs").rglob("*.md")),
        *sorted((_REPOSITORY_ROOT / ".github").glob("*.md")),
    ]
    return [
        path for path in documents if "08-archive" not in path.parts and path.is_file()
    ]


def _normalized(text: str) -> str:
    return re.sub(r"\s+", " ", text)


def _github_heading_slug(heading: str) -> str:
    slug = heading.strip().lower().replace("`", "")
    slug = re.sub(r"[^\w\s-]", "", slug)
    return re.sub(r"\s", "-", slug)


def _backtick_identifiers(text: str) -> set[str]:
    return set(re.findall(r"`([A-Za-z_][A-Za-z0-9_]*)`", text))


def test_active_documentation_links_anchors_and_fences_are_valid() -> None:
    markdown_link = re.compile(r"\[[^\]]+\]\(([^)]+)\)")
    headings: dict[Path, set[str]] = {}
    documents = _active_markdown()
    for document in documents:
        text = document.read_text(encoding="utf-8")
        headings[document.resolve()] = {
            _github_heading_slug(match.group(1))
            for match in re.finditer(r"^#{1,6}\s+(.*)$", text, flags=re.MULTILINE)
        }

    for document in documents:
        text = document.read_text(encoding="utf-8")
        assert len(re.findall(r"^```", text, flags=re.MULTILINE)) % 2 == 0, document
        for target in markdown_link.findall(text):
            if target.startswith(("http://", "https://", "mailto:", "#")):
                continue
            path_text, _, anchor = target.partition("#")
            path_text = path_text.split(" ", 1)[0]
            if not path_text or path_text.startswith("/"):
                continue
            resolved = (document.parent / path_text).resolve()
            assert resolved.exists(), f"Broken link in {document}: {target}"
            if anchor and resolved.suffix == ".md" and resolved in headings:
                assert anchor in headings[resolved], (
                    f"Broken anchor in {document}: {target}"
                )


def test_package_surface_tables_match_root_public_exports() -> None:
    text = (_REPOSITORY_ROOT / "docs" / "03-api" / "package-surface.md").read_text(
        encoding="utf-8"
    )
    eager_section = text.split("## Eager exports", 1)[1].split("## Lazy exports", 1)[0]
    lazy_section = text.split("## Lazy exports", 1)[1].split("## Backend registry", 1)[
        0
    ]

    eager_documented: set[str] = set()
    for line in eager_section.splitlines():
        if not line.startswith("|") or "---" in line or "Group" in line:
            continue
        cells = line.strip("|").split("|")
        eager_documented |= _backtick_identifiers(cells[1])

    lazy_documented: set[str] = set()
    for line in lazy_section.splitlines():
        if not line.startswith("|") or "---" in line or "Extra" in line:
            continue
        cells = line.strip("|").split("|")
        lazy_documented |= _backtick_identifiers(cells[1])

    lazy_actual = set(scrapy_extension._OPTIONAL_IMPORTS)  # noqa: SLF001
    eager_actual = set(scrapy_extension.__all__) - lazy_actual
    assert eager_documented == eager_actual
    assert lazy_documented == lazy_actual
    assert eager_actual | lazy_actual == set(scrapy_extension.__all__)


def _settings_models() -> list[type[Any]]:
    models: list[type[Any]] = [Settings]
    for module_name in (
        "redis",
        "mongodb",
        "kafka",
        "rabbitmq",
        "elasticsearch",
        "rocketmq",
        "pulsar",
        "memcached",
        "sqs",
        "dynamodb",
    ):
        module = importlib.import_module(f"scrapy_extension.settings.{module_name}")
        for name in dir(module):
            candidate = getattr(module, name)
            if (
                isinstance(candidate, type)
                and name.endswith("Settings")
                and hasattr(candidate, "model_fields")
                and candidate.__module__ == module.__name__
            ):
                models.append(candidate)
    return models


def _model_env_defaults() -> dict[str, tuple[Any, str]]:
    info: dict[str, tuple[Any, str]] = {}
    for model in _settings_models():
        prefix = model.model_config.get("env_prefix") or ""
        for field_name, field in model.model_fields.items():
            if field.is_required():
                rendered = "required"
            else:
                try:
                    default = field.get_default(call_default_factory=True)
                except Exception:  # pragma: no cover - defensive for future fields
                    default = field.default
                if default is None:
                    rendered = "unset"
                elif isinstance(default, Enum):
                    rendered = str(default.value)
                elif isinstance(default, bool):
                    rendered = str(default).lower()
                elif isinstance(default, list):
                    rendered = str(default).replace("'", '"')
                else:
                    rendered = str(default)
            info[f"{prefix}{field_name.upper()}"] = (field.annotation, rendered)
    return info


def test_configuration_reference_documents_every_model_setting_and_default() -> None:
    text = (_REPOSITORY_ROOT / "docs" / "07-reference" / "configuration.md").read_text(
        encoding="utf-8"
    )
    env_defaults = _model_env_defaults()
    for name in env_defaults:
        assert name in text, f"{name} is not documented in configuration.md"

    for line in text.splitlines():
        if not line.startswith("| `SCRAPY_"):
            continue
        cells = [cell.strip() for cell in line.strip("|").split("|")]
        variable_names = re.findall(r"SCRAPY_[A-Z0-9_]+", cells[0])
        if len(variable_names) != 1 or variable_names[0] not in env_defaults:
            continue
        name = variable_names[0]
        _annotation, expected_default = env_defaults[name]
        default_cell = cells[1]
        if expected_default == "required":
            assert "required" in default_cell.lower(), (name, default_cell)
        elif expected_default == "unset":
            assert "unset" in default_cell.lower(), (name, default_cell)
        else:
            assert expected_default in default_cell, (
                name,
                expected_default,
                default_cell,
            )


def _literal_settings_assignments(block: str) -> dict[str, Any]:
    tree = ast.parse(block)
    assignments: dict[str, Any] = {}
    for node in tree.body:
        if (
            isinstance(node, ast.Assign)
            and len(node.targets) == 1
            and isinstance(node.targets[0], ast.Name)
        ):
            try:
                assignments[node.targets[0].id] = ast.literal_eval(node.value)
            except (TypeError, ValueError, SyntaxError):
                continue
    return assignments


def test_active_document_python_settings_snippets_validate() -> None:
    models = {
        "SCRAPY_REDIS_": importlib.import_module(
            "scrapy_extension.settings.redis"
        ).RedisSettings,
        "SCRAPY_MONGO_": MongoDBSettings,
        "SCRAPY_KAFKA_": importlib.import_module(
            "scrapy_extension.settings.kafka"
        ).KafkaSettings,
        "SCRAPY_RABBITMQ_": RabbitMQSettings,
        "SCRAPY_ELASTICSEARCH_": importlib.import_module(
            "scrapy_extension.settings.elasticsearch"
        ).ElasticSearchSettings,
        "SCRAPY_ROCKETMQ_": importlib.import_module(
            "scrapy_extension.settings.rocketmq"
        ).RocketMQSettings,
        "SCRAPY_PULSAR_": importlib.import_module(
            "scrapy_extension.settings.pulsar"
        ).PulsarSettings,
        "SCRAPY_MEMCACHED_": importlib.import_module(
            "scrapy_extension.settings.memcached"
        ).MemcachedSettings,
        "SCRAPY_SQS_": importlib.import_module(
            "scrapy_extension.settings.sqs"
        ).SqsSettings,
        "SCRAPY_DYNAMODB_": importlib.import_module(
            "scrapy_extension.settings.dynamodb"
        ).DynamoDBSettings,
    }
    for document in _active_markdown():
        text = document.read_text(encoding="utf-8")
        for block in re.findall(r"```python\n(.*?)```", text, flags=re.DOTALL):
            if ">>>" in block:
                continue
            try:
                tree = ast.parse(block)
            except SyntaxError as error:  # pragma: no cover - regression guard
                raise AssertionError(f"Invalid Python block in {document}") from error
            del tree
            assignments = _literal_settings_assignments(block)
            for prefix, model in models.items():
                fields = {
                    name.removeprefix(prefix).lower(): value
                    for name, value in assignments.items()
                    if name.startswith(prefix)
                }
                if fields:
                    model(**fields)


def test_security_documentation_matches_key_validation_export_surface() -> None:
    security = (_REPOSITORY_ROOT / ".github" / "SECURITY.md").read_text(
        encoding="utf-8"
    )
    normalized = _normalized(security)
    assert "`backends/base.py` does not re-export it" in normalized
    assert "model_validate()" in normalized
    base_module = importlib.import_module("scrapy_extension.backends.base")
    assert not hasattr(base_module, "validate_key_name")


def test_migration_guide_matches_unknown_environment_handling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    guide = (
        _REPOSITORY_ROOT / "docs" / "06-guides" / "user-guides" / "migration-guide.md"
    ).read_text(encoding="utf-8")
    normalized = _normalized(guide)
    assert "pydantic-settings silently ignores unknown prefixed environment" not in (
        normalized
    )
    assert "raise `ConfigurationError`" in normalized
    assert "bare direct" in normalized
    configuration = (
        _REPOSITORY_ROOT / "docs" / "07-reference" / "configuration.md"
    ).read_text(encoding="utf-8")
    assert "a bare direct settings-model instance still ignores unmatched" in (
        _normalized(configuration).lower()
    )

    monkeypatch.setenv("SCRAPY_RABBITMQ_CLUSTER_NODE_TYPE", "classic")
    monkeypatch.setenv("SCRAPY_RABBITMQ_USERNAME", "user")
    monkeypatch.setenv("SCRAPY_RABBITMQ_PASSWORD", "secret")
    with pytest.raises(ConfigurationError):
        from scrapy_extension.backends.connectors import resolve_backend_config

        resolve_backend_config(
            ScrapySettings(
                {
                    "SCRAPY_QUEUE_BACKEND_TYPE": "rabbitmq",
                    "SCRAPY_RABBITMQ_USERNAME": "user",
                    "SCRAPY_RABBITMQ_PASSWORD": "secret",
                }
            ),
            "SCRAPY_QUEUE_BACKEND_TYPE",
            "SCRAPY_QUEUE_BACKEND_SETTINGS",
        )
    # A bare model constructor ignores unmatched environment variables while
    # still rejecting unknown constructor fields.
    assert RabbitMQSettings().username == "user"
    with pytest.raises(ValidationError):
        RabbitMQSettings(username="user", password="secret", cluster_node_type="x")


def test_migration_guide_matches_mongodb_write_concern_whitespace_handling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    guide = (
        _REPOSITORY_ROOT / "docs" / "06-guides" / "user-guides" / "migration-guide.md"
    ).read_text(encoding="utf-8")
    normalized = _normalized(guide)
    assert (
        "both fields accept only canonical unsigned decimal text (surrounding whitespace"
        not in normalized
    )
    assert "without surrounding whitespace" in normalized
    changelog = (_REPOSITORY_ROOT / ".github" / "CHANGELOG.md").read_text(
        encoding="utf-8"
    )
    assert "`w_timeout_ms` rejects surrounding whitespace" in _normalized(changelog)

    assert validate_mongodb_write_concern(" 2 ", " 50 ") == (2, 50)
    assert MongoDBSettings(w=" 2 ").w == 2

    monkeypatch.setenv("SCRAPY_MONGO_W", " 2 ")
    assert MongoDBSettings().w == 2
    monkeypatch.delenv("SCRAPY_MONGO_W")
    monkeypatch.setenv("SCRAPY_MONGO_W_TIMEOUT_MS", " 50 ")
    with pytest.raises(ConfigurationError) as exc_info:
        MongoDBSettings()
    assert exc_info.value.setting_name == "w_timeout_ms"
    monkeypatch.setenv("SCRAPY_MONGO_W_TIMEOUT_MS", "50")
    assert MongoDBSettings().w_timeout_ms == 50


def test_tutorial_redis_queue_key_glob_matches_physical_layout() -> None:
    tutorial = (
        _REPOSITORY_ROOT / "docs" / "06-guides" / "tutorials" / "first-crawl.md"
    ).read_text(encoding="utf-8")
    assert "`{demo-dev:queue:*}:*`" in tutorial
    assert "`{demo-dev:queue:*}`" not in tutorial

    physical_queue_key = "{demo-dev:queue:scheduler-queue:demo:quotes}:items"
    assert fnmatch.fnmatch(physical_queue_key, "{demo-dev:queue:*}:*")
    assert not fnmatch.fnmatch(physical_queue_key, "{demo-dev:queue:*}")


def test_time_wheel_default_delay_documentation_and_behavior() -> None:
    readme = (_REPOSITORY_ROOT / "README.md").read_text(encoding="utf-8")
    configuration = (
        _REPOSITORY_ROOT / "docs" / "07-reference" / "configuration.md"
    ).read_text(encoding="utf-8")
    runbook = (_REPOSITORY_ROOT / "docs" / "05-runbooks" / "runbook.md").read_text(
        encoding="utf-8"
    )
    assert "`SCRAPY_QUEUE_DELAY_DEFAULT` when no per-request delay is set" in readme
    assert "Default delay seconds for the `delay` and `time_wheel` strategies" in (
        configuration
    )
    assert "`SCRAPY_QUEUE_DELAY_DEFAULT`, `SCRAPY_QUEUE_TIME_WHEEL_SIZE`" in runbook

    class _NoBackend:
        def get_queue_backend(self) -> Any:  # pragma: no cover - must not run
            raise AssertionError("delayed time_wheel push must stay in-process")

    delayed = build_queue_strategy(
        QueueStrategyType.TIME_WHEEL,
        _NoBackend(),  # type: ignore[arg-type]
        default_delay=2.5,
    )
    assert delayed.is_push_durable(delay=0.0, source="default") is False
    delayed.push("queue", b"delayed")
    immediate = build_queue_strategy(
        QueueStrategyType.TIME_WHEEL,
        _NoBackend(),  # type: ignore[arg-type]
        default_delay=0.0,
    )
    assert immediate.is_push_durable(delay=0.0, source="default") is True


def test_json_codec_documentation_matches_uuid_and_helper_behavior() -> None:
    codec_doc = (_REPOSITORY_ROOT / "docs" / "03-api" / "json-codec.md").read_text(
        encoding="utf-8"
    )
    assert "canonical hyphenated UUID string" in codec_doc
    assert "canonical hex string" not in codec_doc
    normalized = _normalized(codec_doc)
    assert "internal `secret_value(s)` helper" in normalized
    assert "not exported by the package root" in normalized

    value = uuid.UUID("12345678-1234-5678-1234-567812345678")
    serializer = JSONSerializer()
    assert serializer.deserialize(serializer.serialize(value)) == str(value)
    assert serializer.serialize(value) == f'"{value}"'.encode()

    base_module = importlib.import_module("scrapy_extension.backends.base")
    assert not hasattr(base_module, "secret_value")
    assert not hasattr(scrapy_extension, "secret_value")
    assert secret_value("plain") == "plain"


def test_backend_plugin_guide_uses_registry_import_and_bundled_capability_wording() -> (
    None
):
    guide = (
        _REPOSITORY_ROOT
        / "docs"
        / "06-guides"
        / "developer-guides"
        / "backend-plugins.md"
    ).read_text(encoding="utf-8")
    normalized = _normalized(guide)
    assert "from core" not in guide
    assert "from `scrapy_extension.backends.registry`" in normalized
    assert "capable bundled backends" in normalized

    from scrapy_extension.backends.connectors import resolve_backend_config

    with pytest.raises(ConfigurationError) as exc_info:
        resolve_backend_config(
            ScrapySettings({"SCRAPY_STORAGE_BACKEND_TYPE": "kafka"}),
            "SCRAPY_STORAGE_BACKEND_TYPE",
            "SCRAPY_STORAGE_BACKEND_SETTINGS",
            required_capabilities={"storage"},
            component_name="storage",
        )
    assert "Capable bundled backends:" in str(exc_info.value)


def test_package_surface_connection_manager_signature_matches_runtime() -> None:
    document = (_REPOSITORY_ROOT / "docs" / "03-api" / "package-surface.md").read_text(
        encoding="utf-8"
    )
    assert "ConnectionManager(backend_type, settings=None)" in _normalized(document)
    parameters = inspect.signature(ConnectionManager.__init__).parameters
    assert list(parameters) == ["self", "backend_type", "settings"]
    assert parameters["settings"].default is None


def test_pipeline_key_documentation_matches_generated_key_format() -> None:
    readme = (_REPOSITORY_ROOT / "README.md").read_text(encoding="utf-8")
    example = (_REPOSITORY_ROOT / "examples" / "examples" / "pipelines.py").read_text(
        encoding="utf-8"
    )
    assert "`{prefix}:{spider_name}:{ISO-8601-timestamp}:{uuid8}`" in _normalized(
        readme
    )
    assert "items:{spider_name}:{ISO-8601-timestamp}:{uuid8}" in example

    pipeline = BackendPipeline(
        connection_manager=object(),  # type: ignore[arg-type]
        owns_connection_manager=False,
    )
    key = pipeline._generate_item_key(types.SimpleNamespace(name="spider"))  # noqa: SLF001
    assert re.fullmatch(
        r"items:spider:\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z:[0-9a-f]{8}",
        key,
    )


def test_playbook_memcached_and_sqs_guidance_matches_runtime() -> None:
    playbook = (_REPOSITORY_ROOT / "docs" / "04-playbooks" / "playbook.md").read_text(
        encoding="utf-8"
    )
    assert "capped at `2**32 - 1`" not in playbook
    assert "values that would exceed `2**32 - 1` are rejected before I/O" in playbook
    assert "SQS names with punctuation" not in playbook
    assert "SQS physical names are hashed under the default `v2` generation" in (
        _normalized(playbook)
    )


def test_readme_redis_pool_documentation_has_no_stale_version_claims() -> None:
    readme = (_REPOSITORY_ROOT / "README.md").read_text(encoding="utf-8")
    normalized = _normalized(readme)
    assert "redis-py 7.3 effectively-unbounded" not in normalized
    assert "redis-py 8's 100-connection default cannot silently cap the pool" in (
        normalized
    )
