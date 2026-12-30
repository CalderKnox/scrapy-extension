"""Round-9 documentation, example, and package-surface consistency checks.

These tests pin the operator-facing fixes made after the round-8 behavior
changes: whole-string name validation, request validation and meta consumption
on push, round-8 backend validation rules, filter allocation caps, URI
credential guidance, DynamoDB's data-plane client contract, CI lifecycle
documentation, and runnable example key limits.
"""

from __future__ import annotations

import ast
import importlib
import re
from pathlib import Path
from typing import Any

import pytest
import yaml
from pydantic import ValidationError

from scrapy_extension.backends.kafka import TOPIC_NAME_PATTERN
from scrapy_extension.core.types import validate_key_name
from scrapy_extension.dupefilter.filters.bloom_filter import BloomMembershipFilter
from scrapy_extension.dupefilter.filters.cuckoo_filter import CuckooMembershipFilter
from scrapy_extension.dupefilter.filters.memory_filter import MemoryMembershipFilter
from scrapy_extension.dupefilter.filters.set_filter import SetMembershipFilter
from scrapy_extension.exceptions import ConfigurationError, SerializationError
from scrapy_extension.monitor import NullMonitor
from scrapy_extension.queue.queue import BackendQueue
from scrapy_extension.settings.elasticsearch import ElasticSearchSettings
from scrapy_extension.settings.kafka import KafkaSettings
from scrapy_extension.settings.mongodb import (
    MongoDBSettings,
    validate_mongodb_write_concern,
)
from scrapy_extension.settings.rabbitmq import RabbitMQSettings
from scrapy_extension.settings.redis import RedisSettings
from scrapy_extension.settings.sqs import SqsSettings

_REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
_README = (_REPOSITORY_ROOT / "README.md").read_text(encoding="utf-8")
_EXAMPLES_README = (_REPOSITORY_ROOT / "examples" / "README.md").read_text(
    encoding="utf-8"
)
_CONFIGURATION = (
    _REPOSITORY_ROOT / "docs" / "07-reference" / "configuration.md"
).read_text(encoding="utf-8")
_MIGRATION = (
    _REPOSITORY_ROOT / "docs" / "06-guides" / "user-guides" / "migration-guide.md"
).read_text(encoding="utf-8")
_RUNBOOK = (_REPOSITORY_ROOT / "docs" / "05-runbooks" / "runbook.md").read_text(
    encoding="utf-8"
)
_PLAYBOOK = (_REPOSITORY_ROOT / "docs" / "04-playbooks" / "playbook.md").read_text(
    encoding="utf-8"
)
_BACKEND_INTERFACES = (
    _REPOSITORY_ROOT / "docs" / "03-api" / "backend-interfaces.md"
).read_text(encoding="utf-8")
_PACKAGE_SURFACE = (
    _REPOSITORY_ROOT / "docs" / "03-api" / "package-surface.md"
).read_text(encoding="utf-8")
_SECURITY = (_REPOSITORY_ROOT / ".github" / "SECURITY.md").read_text(encoding="utf-8")
_CHANGELOG = (_REPOSITORY_ROOT / ".github" / "CHANGELOG.md").read_text(encoding="utf-8")
_PLUGIN_GUIDE = (
    _REPOSITORY_ROOT / "docs" / "06-guides" / "developer-guides" / "backend-plugins.md"
).read_text(encoding="utf-8")


def _normalized(text: str) -> str:
    return re.sub(r"\s+", " ", text)


def test_key_and_topic_patterns_are_documented_whole_string_anchored() -> None:
    for document in (_README, _SECURITY, _PACKAGE_SURFACE, _PLUGIN_GUIDE):
        assert r"^[a-zA-Z0-9._:-]+\Z" in document or r"^[a-z][a-z0-9_]*\Z" in document
    assert r"^[a-zA-Z0-9._:-]+\Z" in _README
    assert r"^[a-zA-Z0-9._:-]+\Z" in _SECURITY
    assert r"^[a-zA-Z0-9._-]+\Z" in _README
    assert r"^[a-zA-Z0-9._-]+\Z" in _SECURITY
    assert r"^[a-z][a-z0-9_]*\Z" in _PACKAGE_SURFACE
    assert r"^[a-z][a-z0-9_]*\Z" in _PLUGIN_GUIDE

    with pytest.raises(ValueError, match="Invalid name"):
        validate_key_name("queue\n")
    assert TOPIC_NAME_PATTERN.match("topic\n") is None
    assert TOPIC_NAME_PATTERN.match("topic") is not None


def test_configuration_documents_round8_validation_rules() -> None:
    text = _normalized(_CONFIGURATION)
    assert "128 characters matching `[a-zA-Z0-9._-]+`" in text
    assert "MongoDB connection URI: exact lowercase" in text
    assert "no userinfo, fragments, or authentication/TLS query options" in text
    assert "Consumer group ID (non-empty, printable, and without whitespace)" in text
    assert "cannot exceed `replication_factor`" in text
    assert "requires non-empty `cluster_nodes`" in text
    assert "requires `ha_mode`" in text
    assert "empty ports and trailing delimiters are rejected" in text
    assert (
        "At connect, a configured value logs a warning that HA policy is not applied via AMQP"
        in text
    )
    assert "Custom HTTP(S) endpoint with a nonzero port" in text
    assert "Semicolon-separated gRPC proxy endpoint(s)" in text
    assert "Bloom and Cuckoo allocations are capped at 128 MiB" in text
    assert "`block` is rejected by `BackendScheduler`" in text

    with pytest.raises(ValidationError):
        RedisSettings(namespace="bad namespace")
    with pytest.raises(ConfigurationError):
        MongoDBSettings(uri="MONGODB://localhost:27017")
    with pytest.raises(ConfigurationError):
        MongoDBSettings(uri="mongodb://user:pass@localhost:27017")
    with pytest.raises(ConfigurationError):
        MongoDBSettings(uri="mongodb://localhost:27017/scrapy?authMechanism=PLAIN")
    with pytest.raises(ConfigurationError):
        MongoDBSettings(uri="mongodb://localhost:27017/a/b")
    with pytest.raises(ConfigurationError):
        KafkaSettings(group_id="bad group")
    with pytest.raises(ConfigurationError):
        KafkaSettings(ssl_cafile="/tmp/ca.pem")
    with pytest.raises(ConfigurationError):
        KafkaSettings(min_insync_replicas=2, replication_factor=1)
    with pytest.raises(ConfigurationError):
        RabbitMQSettings(username="user", password="secret", url="amqp://host:/")
    with pytest.raises(ConfigurationError):
        RabbitMQSettings(username="user", password="secret", url="amqp://@host:5672/")
    with pytest.raises(ConfigurationError):
        RabbitMQSettings(mode="cluster", username="user", password="secret")
    with pytest.raises(ConfigurationError):
        RabbitMQSettings(mode="mirrored_queues", username="user", password="secret")
    with pytest.raises(ConfigurationError):
        ElasticSearchSettings(hosts=["http://localhost:9200?x=1"])
    with pytest.raises(ConfigurationError):
        ElasticSearchSettings(hosts=["http://localhost:0"])
    with pytest.raises(ConfigurationError):
        ElasticSearchSettings(hosts=["http://localhost\\x:9200"])
    with pytest.raises(ConfigurationError):
        ElasticSearchSettings(mode="cloud", cloud_id="deployment:encoded")
    with pytest.raises(ConfigurationError):
        ElasticSearchSettings(
            hosts=["https://es.example:9200"],
            api_key="key",
            verify_certs=False,
        )
    with pytest.raises(ConfigurationError):
        SqsSettings(mode="standalone", endpoint_url="http://localhost:0")


def test_es_and_sqs_endpoint_docs_match_strict_validation() -> None:
    for document in (_CONFIGURATION, _MIGRATION):
        text = _normalized(document)
        assert "nonzero port" in text or "port nonzero" in text
        assert (
            "userinfo, query, or fragment" in text or "userinfo/query/fragment" in text
        )
    config_text = _normalized(_CONFIGURATION)
    assert (
        "must remain true for cloud, remote TLS, or authenticated connections"
        in config_text
    )
    assert "Standalone host URL list; empty list rejected" in config_text
    assert "valid authority (any explicit port nonzero)" in config_text


def test_filter_constructor_and_allocation_cap_documentation() -> None:
    normalized = _normalized(_MIGRATION)
    assert "MemoryMembershipFilter(maxsize=...)" in normalized
    assert "BloomMembershipFilter(capacity=..., error_rate=...)" in normalized
    assert "CuckooMembershipFilter(capacity=..., error_rate=...)" in normalized
    assert "SetMembershipFilter(connection_manager, key)" in normalized
    assert "Bloom and Cuckoo both enforce a 128 MiB allocation budget" in normalized

    with pytest.raises(TypeError):
        BloomMembershipFilter(capacity=True, error_rate=0.01)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        CuckooMembershipFilter(capacity=100, error_rate=1)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        MemoryMembershipFilter(maxsize=True)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        SetMembershipFilter(object(), key=123)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        BloomMembershipFilter(capacity=10**12, error_rate=0.000001)
    with pytest.raises(ValueError):
        CuckooMembershipFilter(capacity=10**12, error_rate=0.001)


def test_name_caps_and_snapshot_gc_capability_documentation() -> None:
    assert "250-byte" in _README
    assert "250-byte" in _SECURITY
    assert "250-byte" in _BACKEND_INTERFACES
    assert "250 bytes" in _CONFIGURATION
    assert "256 UTF-8 bytes" in _BACKEND_INTERFACES
    assert "No bundled backend currently implements" in _README
    assert "No bundled backend currently implements" in _RUNBOOK
    assert "No bundled backend currently implements" in _BACKEND_INTERFACES

    backend_dir = _REPOSITORY_ROOT / "src" / "scrapy_extension" / "backends"
    for path in backend_dir.glob("*.py"):
        if path.name == "base.py":
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"))
        assert not any(
            isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
            and node.name == "list_storage_keys"
            for node in ast.walk(tree)
        ), path


def test_example_connection_manager_key_fits_all_bundled_caps(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.syspath_prepend(str(_REPOSITORY_ROOT / "examples"))
    module = importlib.import_module("examples.spiders.quotes_connection_manager")
    from scrapy_extension.backends.elasticsearch import _validate_elasticsearch_name
    from scrapy_extension.backends.memcached import _validate_memcached_key

    item = module.QuoteItem()
    item["author"] = "Long Author " * 60
    item["text"] = "A very long quote"
    key = module._quote_key(item)  # noqa: SLF001
    assert len(key.encode("utf-8")) <= module._MAX_KEY_BYTES == 250
    _validate_elasticsearch_name(key, "key")
    _validate_memcached_key(key, "key")
    validate_key_name(key)


def test_setup_backend_guidance_is_consistent() -> None:
    assert (
        "do not call `setup_backend()` in a spider `__init__`" not in _EXAMPLES_README
    )
    assert "tolerated" in _EXAMPLES_README
    assert "setup_backend()` from `__init__` is tolerated" in _README


def test_push_validation_and_meta_consumption_documentation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for document in (_README, _SECURITY, _BACKEND_INTERFACES, _MIGRATION):
        assert "wire-invalid" in document or "serialized request fields" in document
    assert 'request.meta["delay"]' in _README
    assert 'request.meta["source"]' in _README
    assert "removes `delay` and `source`" in _normalized(_MIGRATION)

    from types import SimpleNamespace

    from scrapy.http import Request

    class _Backend:
        def __init__(self) -> None:
            self.pushed: list[tuple[str, bytes, float]] = []

        def push(self, queue_name: str, item: bytes, priority: float = 0.0) -> None:
            self.pushed.append((queue_name, item, priority))

    backend = _Backend()

    class _Manager:
        def get_queue_backend(self) -> Any:
            return backend

        def get_storage_backend(self) -> Any:
            raise NotImplementedError

        def _push_queue_with_durability(
            self,
            queue_name: str,
            item: bytes,
            priority: float = 0.0,
            *,
            require_durable: bool = False,
        ) -> Any:
            del require_durable
            backend.push(queue_name, item, priority)
            return SimpleNamespace(worker_crash_durable=False)

    queue = BackendQueue(
        connection_manager=_Manager(),  # type: ignore[arg-type]
        queue_name="doc-push-validation",
        monitor=NullMonitor(),
    )
    invalid = Request("https://example.com/invalid", priority=True)
    invalid.meta["delay"] = 5.0
    invalid.meta["source"] = "feed-r9"
    with pytest.raises(SerializationError):
        queue.push(invalid)
    assert backend.pushed == []
    assert invalid.meta == {"delay": 5.0, "source": "feed-r9"}

    valid = Request("https://example.com/valid", priority=3)
    valid.meta.update({"delay": 2.0, "source": "feed-r9", "keep": "value"})
    queue.push(valid)
    assert len(backend.pushed) == 1
    assert valid.meta == {"keep": "value"}
    payload = backend.pushed[0][1]
    assert b'"delay"' not in payload
    assert b'"source"' not in payload


def test_uri_userinfo_guidance_matches_mongodb_validation() -> None:
    for stale in (
        "Plain URI/DSN fields can contain userinfo",
        "plain URI/DSN fields can contain userinfo",
        "over embedding credentials in the plain-string URI",
        "MongoDB URI is a normal string and its caller/model repr can expose an embedded password",
    ):
        assert stale not in _SECURITY
        assert stale not in _CONFIGURATION
        assert stale not in _EXAMPLES_README

    assert "MongoDB URIs reject userinfo" in _normalized(_EXAMPLES_README)
    assert "reject userinfo and credential-bearing query options" in _normalized(
        _SECURITY
    )
    assert "reject userinfo and credential-bearing query options" in _normalized(
        _CONFIGURATION
    )
    assert "reject userinfo and credential-bearing query options" in _normalized(
        _RUNBOOK
    )
    with pytest.raises(ConfigurationError):
        MongoDBSettings(uri="mongodb://user:password@localhost:27017")


def test_dynamodb_data_plane_documentation_matches_runtime() -> None:
    for document in (_README, _RUNBOOK, _MIGRATION):
        normalized = _normalized(document)
        assert "thread-safe low-level client" in normalized
        assert "operation lock" in normalized or "serialize" in normalized


def test_ci_lifecycle_and_waiver_documentation_matches_workflow() -> None:
    workflow = yaml.safe_load(
        (_REPOSITORY_ROOT / ".github" / "workflows" / "ci.yml").read_text(
            encoding="utf-8"
        )
    )
    jobs = workflow["jobs"]
    gates = {
        "test": {"docs", "unit-tests", "integration-tests"},
        "verify": {"lifecycle-test"},
        "evaluate": {"lifecycle-verify"},
        "confirm": {
            "lifecycle-evaluate",
            "security-scan",
            "provenance-verify",
            "nightly-serial-determinism",
        },
        "accept": {
            "lifecycle-test",
            "lifecycle-verify",
            "lifecycle-evaluate",
            "lifecycle-confirm",
        },
    }
    for number, (stage, required) in enumerate(gates.items(), 1):
        job = jobs[f"lifecycle-{stage}"]
        assert job["name"].startswith(f"{number} / ")
        assert required <= set(job["needs"]), stage
    assert "tools/check_audit_waiver.py" in _PLAYBOOK
    assert "one pinned advisory ignore" not in _PLAYBOOK
    assert "-n auto" in _PLAYBOOK


def test_playbook_recovery_and_monitor_documentation_is_current() -> None:
    assert "`py.typed` is empty on purpose" not in _PLAYBOOK
    assert "`py.typed` is a non-empty PEP 561 marker file" in _PLAYBOOK
    assert "before the v7 empty manifest" in _normalized(_PLAYBOOK)
    assert "full list in" not in _normalized(_PLAYBOOK)
    assert "Monitor` / `ScrapyStatsMonitor` class docstring" in _PLAYBOOK


def test_changelog_and_migration_keep_mongodb_write_concern_wording() -> None:
    assert "`w_timeout_ms` rejects surrounding whitespace" in _normalized(_CHANGELOG)
    assert (
        "both fields accept only canonical unsigned decimal text (surrounding whitespace"
        not in _normalized(_MIGRATION)
    )
    assert "without surrounding whitespace" in _normalized(_MIGRATION)
    assert validate_mongodb_write_concern(" 2 ", " 50 ") == (2, 50)
    assert MongoDBSettings(w=" 2 ").w == 2
    with pytest.raises(ConfigurationError):
        MongoDBSettings(w=True)  # type: ignore[arg-type]


def test_round8_redaction_and_monitor_documentation() -> None:
    normalized_security = _normalized(_SECURITY)
    assert "Auth-scheme matching is linear-time" in normalized_security
    assert (
        "reject hostile numeric bounds without invoking comparison hooks"
        in normalized_security
    )
    assert "legacy `queue/pop_count` alias" in _normalized(_README)
    assert "queue/pop_attempt_count` (legacy alias: `queue/pop_count`)" in _normalized(
        _RUNBOOK
    )
    assert "dupefilter/filter_saturation" in _RUNBOOK


def test_package_surface_documents_validation_sources_and_redaction_registry() -> None:
    normalized = _normalized(_PACKAGE_SURFACE)
    assert "from_attributes=True" in normalized
    assert "programmatic exact-scalar grammar" in normalized
    assert "context-specific exemptions" in normalized
    assert "redaction registry covers" in normalized
