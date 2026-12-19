"""Executable contracts for source-distribution completeness and hygiene."""

from __future__ import annotations

import re
import tomllib
from pathlib import Path

import yaml

_ROOT = Path(__file__).resolve().parents[1]
_REQUIRED_SOURCE_ENTRIES = {
    ".github/CHANGELOG.md",
    ".github/CONTRIBUTING.md",
    ".github/SECURITY.md",
    ".github/STABILITY.md",
    ".github/audit-fixtures/**",
    ".github/audit-waivers.toml",
    ".github/workflows/**",
    "conftest.py",
    "docs/**",
    "examples/**",
    "tests/**",
    "tools/**",
    "uv.lock",
}
_REQUIRED_EXCLUDES = {
    "**/.claude/**",
    "**/.claude-flow/**",
    "**/.codegraph/**",
    "**/.cursor/**",
    "**/.env*",
    "**/.mcp.json",
    "**/.omc/**",
    "**/.sisyphus/**",
    "**/.swarm/**",
    "**/.coverage.*",
    "./.cache/**",
    "**/.pytest_cache/**",
    "**/.mypy_cache/**",
    "**/.pyre/**",
    "**/.pytype/**",
    "**/.venv*/**",
    "**/venv/**",
    "**/.tox/**",
    "**/.nox/**",
    "**/env/**",
    "**/ENV/**",
    "**/.scrapy/**",
    "**/*.egg-info/**",
    "**/*.pyd",
    "**/*.so",
    "**/*.pem",
    "**/*.key",
    "**/*.log",
    "**/*.rvf",
    "**/*.rvf.lock",
    "**/*.sqlite",
    "**/*.sqlite3",
    "**/coverage.json",
    "**/coverage.xml",
    "**/.DS_Store",
    "**/local_settings.py",
    "**/generated-canary*/**",
    "**/build/**",
    "**/dist/**",
    "**/wheels/**",
    "**/.idea/**",
    "**/.history/**",
    "**/MANIFEST",
    "**/*.spec",
    "**/*.mo",
    "**/[Ll]ib64/**",
    "**/[Tt]humbs.db*",
    "**/[Ee]hthumbs*.db",
    "**/.gstack",
    "docs/08-archive/**",
    "docs/superpowers/**",
    "docs/_build/**",
}
_FORBIDDEN_ARCHIVE_SAMPLES = (
    "scrapy_extension-0.1.0/.claude/settings.json",
    "scrapy_extension-0.1.0/.claude-flow/state.json",
    "scrapy_extension-0.1.0/.codegraph/index.json",
    "scrapy_extension-0.1.0/.cursor/config.json",
    "scrapy_extension-0.1.0/.env.local",
    "scrapy_extension-0.1.0/examples/.mcp.json",
    "scrapy_extension-0.1.0/tests/.omc/state.json",
    "scrapy_extension-0.1.0/.sisyphus/plan.md",
    "scrapy_extension-0.1.0/.swarm/state.json",
    "scrapy_extension-0.1.0/agentdb.rvf",
    "scrapy_extension-0.1.0/agentdb.rvf.lock",
    "scrapy_extension-0.1.0/.coverage",
    "scrapy_extension-0.1.0/.coverage.host.123",
    "scrapy_extension-0.1.0/coverage.json",
    "scrapy_extension-0.1.0/coverage.xml",
    "scrapy_extension-0.1.0/.DS_Store",
    "scrapy_extension-0.1.0/private.key",
    "scrapy_extension-0.1.0/local-settings.py",
    "scrapy_extension-0.1.0/docs/08-archive/audit/old.md",
    "scrapy_extension-0.1.0/docs/superpowers/note.md",
    "scrapy_extension-0.1.0/.venv/lib/python3.11/site-packages/evil.py",
    "scrapy_extension-0.1.0/examples/.venv/lib/python3.11/site-packages/evil.py",
    "scrapy_extension-0.1.0/examples/.venv-package-smoke-all-x/bin/python",
    "scrapy_extension-0.1.0/tests/venv/lib/python3.11/site-packages/evil.py",
    "scrapy_extension-0.1.0/examples/.tox/py312/lib/python3.11/site-packages/evil.py",
    "scrapy_extension-0.1.0/tests/.nox/unit/bin/python",
    "scrapy_extension-0.1.0/examples/env/lib/python3.11/site-packages/evil.py",
    "scrapy_extension-0.1.0/examples/ENV/lib/python3.11/site-packages/evil.py",
    "scrapy_extension-0.1.0/tests/scrapy_extension.egg-info/PKG-INFO",
    "scrapy_extension-0.1.0/examples/stray.pyc",
    "scrapy_extension-0.1.0/examples/native.pyd",
    "scrapy_extension-0.1.0/examples/native.so",
    "scrapy_extension-0.1.0/examples/.scrapy/httpcache/entry",
    "scrapy_extension-0.1.0/docs/.mypy_cache/3.11/meta.json",
    "scrapy_extension-0.1.0/docs/.pyre/state.json",
    "scrapy_extension-0.1.0/docs/.pytype/pyi/module.pyi",
    "scrapy_extension-0.1.0/docs/_build/html/index.html",
    "scrapy_extension-0.1.0/tests/build/leftover.txt",
    "scrapy_extension-0.1.0/examples/dist/output.whl",
    "scrapy_extension-0.1.0/docs/.idea/workspace.xml",
    "scrapy_extension-0.1.0/docs/.history/note.md",
    "scrapy_extension-0.1.0/tests/MANIFEST",
    "scrapy_extension-0.1.0/tests/notes.spec",
    "scrapy_extension-0.1.0/examples/translations.mo",
    "scrapy_extension-0.1.0/examples/Thumbs.db",
    "scrapy_extension-0.1.0/examples/thumbs.db",
    "scrapy_extension-0.1.0/examples/Thumbs.db:encryptable",
    "scrapy_extension-0.1.0/examples/Lib64/libfoo.so",
    "scrapy_extension-0.1.0/.gstack",
)


def _pyproject() -> dict[str, object]:
    with (_ROOT / "pyproject.toml").open("rb") as stream:
        return tomllib.load(stream)


def test_isolated_build_backend_is_exactly_pinned() -> None:
    """The build backend must stay exactly version-pinned (never a range).

    The concrete version is dependency policy owned by pyproject.toml (and its
    dependabot updates); this contract only guarantees the pin SHAPE, so an
    isolated reproducible build can never drift onto a floating backend.
    """
    build_system = _pyproject()["build-system"]
    assert isinstance(build_system, dict)
    requires = build_system["requires"]
    assert isinstance(requires, list)
    assert len(requires) == 1
    assert isinstance(requires[0], str)
    assert re.fullmatch(r"uv_build==\d+\.\d+\.\d+", requires[0]), requires


def test_sdist_configuration_keeps_tests_self_contained_and_clean() -> None:
    tool = _pyproject()["tool"]
    assert isinstance(tool, dict)
    uv = tool["uv"]
    assert isinstance(uv, dict)
    build = uv["build-backend"]
    assert isinstance(build, dict)

    includes = set(build["source-include"])
    excludes = set(build["source-exclude"])
    assert _REQUIRED_SOURCE_ENTRIES <= includes
    assert _REQUIRED_EXCLUDES <= excludes


def _ci_manifest_guard_pattern() -> re.Pattern[str]:
    workflow = yaml.safe_load(
        (_ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    )
    run = next(
        step["run"]
        for step in workflow["jobs"]["unit-tests"]["steps"]
        if step.get("name") == "Verify wheel and source artifact manifests"
    )
    match = re.search(r"forbidden='([^']+)'", run)
    assert match is not None, "manifest guard regex not found"
    return re.compile(match.group(1), re.IGNORECASE)


def test_ci_manifest_guard_rejects_forbidden_and_allows_package_files() -> None:
    guard = _ci_manifest_guard_pattern()
    offenders = [path for path in _FORBIDDEN_ARCHIVE_SAMPLES if not guard.search(path)]
    assert not offenders, f"CI manifest guard misses forbidden paths: {offenders}"

    allowed = (
        "scrapy_extension-0.1.0/pyproject.toml",
        "scrapy_extension-0.1.0/scrapy_extension/queue/snapshot.py",
        "scrapy_extension-0.1.0/tests/test_packaging_contract.py",
        "scrapy_extension-0.1.0/docs/01-adrs/0001-record.md",
        "scrapy_extension-0.1.0/examples/scrapy.cfg",
        "scrapy_extension-0.1.0/.github/workflows/ci.yml",
        "scrapy_extension-0.1.0/scrapy_extension/settings/venv.py",
        "scrapy_extension-0.1.0/tests/test_venv_config.py",
        "scrapy_extension-0.1.0/scrapy_extension/backends/build.py",
        "scrapy_extension-0.1.0/scrapy_extension/queue/environment.py",
        "scrapy_extension-0.1.0/scrapy_extension-0.1.0.dist-info/METADATA",
    )
    false_positives = [path for path in allowed if guard.search(path)]
    assert not false_positives, (
        f"CI manifest guard rejects valid files: {false_positives}"
    )
