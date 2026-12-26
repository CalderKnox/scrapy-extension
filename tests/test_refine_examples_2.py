"""Round-4 regression coverage for examples and the integration harness."""

from __future__ import annotations

import ast
import importlib.util
import re
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

_REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
_EXAMPLES_ROOT = _REPOSITORY_ROOT / "examples"
_INTEGRATION_ROOT = _REPOSITORY_ROOT / "tests" / "integration"

_OPTIONAL_SDK_ROOTS = {
    "boto3",
    "botocore",
    "bson",
    "elasticsearch",
    "kafka",
    "pika",
    "pulsar",
    "pymemcache",
    "pymongo",
    "redis",
    "rocketmq",
}


def _load_module(path: Path, name: str) -> Any:
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_integration_modules_collect_without_optional_sdks() -> None:
    """Integration collection must not require backend SDKs before skip gates."""
    paths = [str(path) for path in sorted(_INTEGRATION_ROOT.glob("test_*.py"))]
    assert paths
    code = f"""
import importlib.util
import sys

_BLOCKED = {sorted(_OPTIONAL_SDK_ROOTS)!r}


class _Blocker:
    def find_spec(self, fullname, path=None, target=None):
        del path, target
        if fullname.split(".")[0] in _BLOCKED:
            raise ImportError(f"blocked optional SDK: {{fullname}}")
        return None


sys.meta_path.insert(0, _Blocker())
for path in {paths!r}:
    spec = importlib.util.spec_from_file_location("_blocked_integration", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
"""
    result = subprocess.run(
        [sys.executable, "-c", code],
        cwd=_REPOSITORY_ROOT,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr


@pytest.fixture(scope="module")
def rocketmq_integration() -> Any:
    return _load_module(
        _INTEGRATION_ROOT / "test_rocketmq_integration.py",
        "_refine_rocketmq_integration",
    )


def test_rocketmq_pure_helper_tests_are_not_broker_gated(
    rocketmq_integration: Any,
) -> None:
    """Pure classifier/helper tests must run without a live RocketMQ proxy."""
    pure_tests = (
        "test_sdk_loopback_identity_avoids_public_route_probe",
        "test_proxy_receive_classifier_retries_only_known_startup_npe",
        "test_proxy_transient_reconnects_before_retry",
        "test_push_pop_round_trip_fails_when_no_messages_are_delivered",
    )
    live_tests = (
        "test_push_pop_round_trip",
        "test_pop_empty_returns_none",
        "test_queue_len_reports_unsupported",
    )
    for name in pure_tests:
        marks = {
            mark.name
            for mark in getattr(getattr(rocketmq_integration, name), "pytestmark", [])
        }
        assert "integration" not in marks, name
        assert "skipif" not in marks, name
    for name in live_tests:
        marks = {
            mark.name
            for mark in getattr(getattr(rocketmq_integration, name), "pytestmark", [])
        }
        assert {"integration", "skipif"} <= marks, name

    rocketmq_integration.test_proxy_receive_classifier_retries_only_known_startup_npe()
    rocketmq_integration.test_proxy_transient_reconnects_before_retry()


def test_rocketmq_topic_precreate_modes_support_external_brokers(
    rocketmq_integration: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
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
    default_command = module._topic_precreate_command(topic)
    assert default_command is not None
    assert default_command[:5] == [
        "docker",
        "exec",
        "scrapy-ext-rocketmq-broker",
        "sh",
        "-c",
    ]
    assert default_command[5].startswith("cd $ROCKETMQ_HOME/bin && ./mqadmin")
    assert "-n rocketmq-namesrv:9876" in default_command[5]
    assert "-b scrapy-ext-rocketmq-broker:10911" in default_command[5]
    assert f"-t {topic}" in default_command[5]

    monkeypatch.setenv("SCRAPY_TEST_ROCKETMQ_BROKER_CONTAINER", "broker")
    monkeypatch.setenv("SCRAPY_TEST_ROCKETMQ_BROKER_ADDR", "broker:10911")
    monkeypatch.setenv("SCRAPY_TEST_ROCKETMQ_INTERNAL_NAMESRV", "namesrv:9876")
    overridden = module._topic_precreate_command(topic)
    assert overridden is not None
    assert overridden[:5] == ["docker", "exec", "broker", "sh", "-c"]
    assert "namesrv:9876" in overridden[5]
    assert "broker:10911" in overridden[5]

    monkeypatch.setenv("SCRAPY_TEST_ROCKETMQ_TOPIC_PRECREATE", " MQADMIN ")
    monkeypatch.setenv("SCRAPY_TEST_ROCKETMQ_MQADMIN_BIN", "/opt/rocketmq/bin/mqadmin")
    local_command = module._topic_precreate_command(topic)
    assert local_command == [
        "/opt/rocketmq/bin/mqadmin",
        "updateTopic",
        "-n",
        "namesrv:9876",
        "-b",
        "broker:10911",
        "-t",
        topic,
    ]

    monkeypatch.setenv("SCRAPY_TEST_ROCKETMQ_TOPIC_PRECREATE", "none")
    assert module._topic_precreate_command(topic) is None
    calls: list[object] = []
    monkeypatch.setattr(
        module.subprocess,
        "run",
        lambda *args, **kwargs: calls.append((args, kwargs)),
    )
    backend = SimpleNamespace(config=SimpleNamespace(topic_prefix="scrapy-queue"))
    module._ensure_topic(backend, "inttest-topic")
    assert calls == []

    monkeypatch.setenv("SCRAPY_TEST_ROCKETMQ_TOPIC_PRECREATE", "bogus")
    with pytest.raises(AssertionError, match="must be one of"):
        module._topic_precreate_command(topic)


def test_rocketmq_ensure_topic_mqadmin_mode_and_failures(
    rocketmq_integration: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = rocketmq_integration
    monkeypatch.setenv("SCRAPY_TEST_ROCKETMQ_TOPIC_PRECREATE", "mqadmin")
    monkeypatch.setenv("SCRAPY_TEST_ROCKETMQ_MQADMIN_BIN", "/opt/rocketmq/bin/mqadmin")
    monkeypatch.setenv("SCRAPY_TEST_ROCKETMQ_INTERNAL_NAMESRV", "namesrv:9876")
    monkeypatch.setenv("SCRAPY_TEST_ROCKETMQ_BROKER_ADDR", "broker:10911")
    backend = SimpleNamespace(config=SimpleNamespace(topic_prefix="scrapy-queue"))

    recorded: dict[str, Any] = {}

    def successful_run(command: list[str], **kwargs: Any) -> SimpleNamespace:
        recorded["command"] = command
        recorded["kwargs"] = kwargs
        return SimpleNamespace(returncode=0, stderr="")

    monkeypatch.setattr(module.subprocess, "run", successful_run)
    module._ensure_topic(backend, "queue-1")
    assert recorded["command"] == [
        "/opt/rocketmq/bin/mqadmin",
        "updateTopic",
        "-n",
        "namesrv:9876",
        "-b",
        "broker:10911",
        "-t",
        "scrapy-queue_queue-1",
    ]
    assert "docker" not in recorded["command"]
    assert recorded["kwargs"]["timeout"] == 30

    monkeypatch.setattr(
        module.subprocess,
        "run",
        lambda *args, **kwargs: SimpleNamespace(returncode=1, stderr="boom"),
    )
    with pytest.raises(AssertionError, match="rc=1.*boom"):
        module._ensure_topic(backend, "queue-2")

    def missing_executable(*_args: Any, **_kwargs: Any) -> None:
        raise FileNotFoundError("mqadmin")

    monkeypatch.setattr(module.subprocess, "run", missing_executable)
    with pytest.raises(AssertionError, match="auto-creation"):
        module._ensure_topic(backend, "queue-3")


@pytest.mark.parametrize("explicit_retry", [False, True])
def test_multi_backend_e2e_settings_preserve_redis_inputs(
    monkeypatch: pytest.MonkeyPatch,
    explicit_retry: bool,
) -> None:
    """Preserve secrets and distinguish an explicit default from an unset option."""
    from scrapy_extension.backends.connectors import resolve_backend_config

    if explicit_retry:
        monkeypatch.setenv("SCRAPY_REDIS_RETRY_ON_TIMEOUT", "true")
    else:
        monkeypatch.delenv("SCRAPY_REDIS_RETRY_ON_TIMEOUT", raising=False)
    monkeypatch.setenv("SCRAPY_TEST_REDIS_URL", "redis://:s3cret@localhost:6379/2")
    monkeypatch.setenv("SCRAPY_TEST_MONGODB_URI", "mongodb://localhost:27017")
    monkeypatch.setenv("SCRAPY_TEST_ES_HOSTS", "http://localhost:9200")
    module = _load_module(
        _INTEGRATION_ROOT / "test_multi_backend_e2e.py",
        "_refine_multi_backend_e2e",
    )

    settings = module._build_settings("inttest:unit")
    redis_config = settings.get("SCRAPY_QUEUE_BACKEND_SETTINGS")
    assert redis_config["password"].get_secret_value() == "s3cret"
    assert redis_config["port"] == 6379
    assert redis_config["db"] == 2

    backend_type, resolved = resolve_backend_config(
        settings,
        "SCRAPY_QUEUE_BACKEND_TYPE",
        "SCRAPY_QUEUE_BACKEND_SETTINGS",
        required_capabilities={"queue"},
        component_name="queue",
    )
    assert backend_type == "redis"
    assert resolved["password"].get_secret_value() == "s3cret"
    if explicit_retry:
        assert resolved["retry_on_timeout"] is True
    else:
        assert "retry_on_timeout" not in resolved


def _mongo_segments_from_assignments(text: str) -> list[dict[str, Any]]:
    """Split a snippet into mode segments and parse SCRAPY_MONGO_* assignments."""
    segments: list[list[str]] = []
    current: list[str] = []
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if line.startswith("#") or line.startswith("---"):
            if current:
                segments.append(current)
                current = []
            continue
        if line.startswith("SCRAPY_MONGO_"):
            current.append(line)
    if current:
        segments.append(current)

    parsed: list[dict[str, Any]] = []
    for lines in segments:
        tree = ast.parse("\n".join(lines))
        kwargs: dict[str, Any] = {}
        for node in tree.body:
            assert isinstance(node, ast.Assign)
            assert len(node.targets) == 1
            target = node.targets[0]
            assert isinstance(target, ast.Name)
            assert target.id.startswith("SCRAPY_MONGO_")
            field_name = target.id.removeprefix("SCRAPY_MONGO_").lower()
            kwargs[field_name] = ast.literal_eval(node.value)
        parsed.append(kwargs)
    return parsed


def test_examples_mongodb_mode_snippets_validate() -> None:
    """Documented remote MongoDB modes must satisfy the TLS policy."""
    from scrapy_extension.settings.mongodb import MongoDBSettings

    readme_blocks = re.findall(
        r"```python\n(.*?)```",
        (_EXAMPLES_ROOT / "README.md").read_text(encoding="utf-8"),
        flags=re.DOTALL,
    )
    readme_configs = []
    for block in readme_blocks:
        if "SCRAPY_MONGO_MODE" in block:
            readme_configs.extend(_mongo_segments_from_assignments(block))
    assert {config.get("mode") for config in readme_configs} >= {
        "standalone",
        "replica_set",
        "sharded_cluster",
        "atlas",
    }
    for config in readme_configs:
        MongoDBSettings(**config)

    settings_text = (_EXAMPLES_ROOT / "examples" / "settings.py").read_text(
        encoding="utf-8"
    )
    match = re.search(
        r"# MongoDB Configuration[^\n]*\n# =+\n(.*?)\n# =+",
        settings_text,
        flags=re.DOTALL,
    )
    assert match is not None
    commented = "\n".join(
        line.strip()[1:].strip() if line.strip().startswith("#") else line.strip()
        for line in match.group(1).splitlines()
    )
    settings_configs = _mongo_segments_from_assignments(commented)
    assert {config.get("mode") for config in settings_configs} >= {
        None,
        "replica_set",
        "sharded_cluster",
        "atlas",
    }
    for config in settings_configs:
        MongoDBSettings(**config)
