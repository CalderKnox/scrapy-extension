"""Keep concrete adapter imports out of Scrapy components."""

import ast
import subprocess
import sys
from importlib import import_module
from importlib.util import resolve_name
from pathlib import Path

import pytest

from scrapy_extension.backends import _BACKEND_MODULES
from scrapy_extension.backends.base import QueueBackend, SetBackend, StorageBackend
from scrapy_extension.backends.registry import _BUNDLED_DESCRIPTORS

_DRIVERS = {
    "redis",
    "pymongo",
    "kafka",
    "pika",
    "pulsar",
    "rocketmq",
    "elasticsearch",
    "pymemcache",
    "boto3",
    "botocore",
}
_CONCRETE = {
    descriptor.backend_cls_path.rsplit(".", 1)[0]
    for descriptor in _BUNDLED_DESCRIPTORS.values()
} | {f"scrapy_extension.backends.{name}" for name in _BACKEND_MODULES}


def _concrete_imports(source, parent):
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            modules = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            base = resolve_name("." * node.level + (node.module or ""), parent)
            modules = [base, *(f"{base}.{alias.name}" for alias in node.names)]
        else:
            continue
        for module in modules:
            if module.partition(".")[0] in _DRIVERS or module in _CONCRETE:
                yield node.lineno, module


@pytest.mark.parametrize(
    "source",
    [
        "from ..backends import RedisBackend as Client",
        "from scrapy_extension.backends.redis import RedisBackend",
        "import scrapy_extension.backends.redis as redis",
        "from pymongo.collection import Collection",
        "import boto3",
    ],
)
def test_concrete_imports_are_detected(source):
    assert list(_concrete_imports(source, "scrapy_extension.queue"))


def test_components_use_backend_interfaces():
    package = Path(__file__).resolve().parents[1] / "src" / "scrapy_extension"
    violations = []
    for component in (
        "schedule",
        "spider",
        "queue",
        "dupefilter",
        "pipeline",
        "storage",
    ):
        for path in (package / component).rglob("*.py"):
            parent = ".".join(path.parent.relative_to(package.parent).parts)
            for line, module in _concrete_imports(
                path.read_text(encoding="utf-8"), parent
            ):
                violations.append(f"{path}:{line} imports {module}")
    assert not violations, violations


def test_bundled_capabilities_match_implemented_interfaces():
    interfaces = {"queue": QueueBackend, "set": SetBackend, "storage": StorageBackend}
    for name, descriptor in _BUNDLED_DESCRIPTORS.items():
        module, _, cls = descriptor.backend_cls_path.rpartition(".")
        adapter = getattr(import_module(module), cls)
        assert descriptor.capabilities == {
            key
            for key, interface in interfaces.items()
            if issubclass(adapter, interface)
        }, name


def test_registry_import_does_not_load_concrete_adapters():
    package_root = Path(__file__).resolve().parents[1] / "src"
    result = subprocess.run(  # noqa: S603
        [
            sys.executable,
            "-I",
            "-c",
            "import sys; sys.path.insert(0, sys.argv[1]); "
            "import scrapy_extension.backends.registry; "
            "print(*sorted(set(sys.argv[2:]).intersection(sys.modules)))",
            str(package_root),
            *sorted(_CONCRETE),
        ],
        check=True,
        text=True,
        capture_output=True,
        timeout=30,
    )
    assert not result.stdout.strip(), result.stdout
