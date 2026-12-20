"""Round-3 executable contracts for release, audit, session, and cleanup tooling."""

from __future__ import annotations

import tomllib
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest
import yaml
from tools.verify_dist_manifests import (
    FORBIDDEN_PATTERN,
    REQUIRED_SDIST_ENTRIES,
)

_ROOT = Path(__file__).resolve().parents[1]
_WORKFLOWS = _ROOT / ".github" / "workflows"


def _workflow(name: str) -> dict[str, Any]:
    document = yaml.safe_load((_WORKFLOWS / name).read_text(encoding="utf-8"))
    assert isinstance(document, dict)
    return document


def _steps(job: dict[str, Any]) -> list[dict[str, Any]]:
    return [step for step in job.get("steps", ()) if isinstance(step, dict)]


def _step(job: dict[str, Any], name: str) -> dict[str, Any]:
    return next(step for step in _steps(job) if step.get("name") == name)


def _manifest_step(workflow: dict[str, Any], job_name: str) -> dict[str, Any]:
    return _step(
        workflow["jobs"][job_name],
        "Verify wheel and source artifact manifests",
    )


def _assert_manifest_step_uses_tool(step: dict[str, Any], workflow_name: str) -> None:
    run = str(step["run"])
    assert "tools/verify_dist_manifests.py dist" in run, workflow_name
    assert "forbidden='" not in run, workflow_name
    assert FORBIDDEN_PATTERN


def test_release_build_runs_the_same_manifest_guard_as_ci_before_attesting() -> None:
    """A tagged release must not trust an earlier CI run for artifact contents."""
    ci = _workflow("ci.yml")
    release = _workflow("release.yml")
    ci_step = _manifest_step(ci, "unit-tests")
    release_step = _manifest_step(release, "build")

    _assert_manifest_step_uses_tool(ci_step, "ci.yml")
    _assert_manifest_step_uses_tool(release_step, "release.yml")

    release_steps = _steps(release["jobs"]["build"])
    guard_index = release_steps.index(release_step)
    attest_index = next(
        index
        for index, step in enumerate(release_steps)
        if str(step.get("uses", "")).startswith("actions/attest-build-provenance")
    )
    upload_index = next(
        index
        for index, step in enumerate(release_steps)
        if str(step.get("uses", "")).startswith("actions/upload-artifact")
    )
    assert guard_index < attest_index < upload_index

    required = set(REQUIRED_SDIST_ENTRIES)
    assert {
        "conftest.py",
        "uv.lock",
        ".github/audit-waivers.toml",
        "tests/test_packaging_contract.py",
        "tools/check_audit_waiver.py",
    } <= required


def test_security_scan_publishes_a_waiver_aware_audit_report() -> None:
    """The retained report must apply the same checked waiver as the gate."""
    workflow = _workflow("ci.yml")
    security = workflow["jobs"]["security-scan"]
    publish = _step(security, "Publish audit report")
    run = str(publish["run"])

    assert "tools/check_audit_waiver.py" in run
    assert 'uv audit --locked --ignore "$waiver_id"' in run
    assert "> audit-report.txt 2>&1 || true" in run

    upload = next(
        step
        for step in _steps(security)
        if str(step.get("uses", "")).startswith("actions/upload-artifact")
    )
    assert upload["if"] == "always()"
    assert upload["with"]["retention-days"] == 14


def _root_conftest() -> ModuleType:
    spec = spec_from_file_location("root_conftest_round3", _ROOT / "conftest.py")
    assert spec is not None
    assert spec.loader is not None
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_root_conftest_clears_unexpected_skips_between_sessions() -> None:
    """Repeated in-process pytest sessions cannot inherit stale skip failures."""
    module = _root_conftest()
    module._UNEXPECTED_SKIPS.append(
        ("tests/test_example.py::test_skip", "Skipped: previous session")
    )

    module.pytest_sessionstart(SimpleNamespace())

    assert module._UNEXPECTED_SKIPS == []

    class _Terminal:
        def __init__(self) -> None:
            self.lines: list[str] = []

        def write_sep(self, *_args: object) -> None:
            pass

        def write_line(self, line: str) -> None:
            self.lines.append(line)

    terminal = _Terminal()
    config = SimpleNamespace(
        pluginmanager=SimpleNamespace(get_plugin=lambda _name: terminal)
    )
    session = SimpleNamespace(config=config, exitstatus=0)
    module._UNEXPECTED_SKIPS.append(
        ("tests/test_example.py::test_skip", "Skipped: current session")
    )

    module.pytest_sessionfinish(session, 0)

    assert session.exitstatus == pytest.ExitCode.TESTS_FAILED
    assert terminal.lines
    assert module._UNEXPECTED_SKIPS == []


def test_poe_clean_removes_generated_ci_outputs() -> None:
    """Local clean must remove every artifact the CI lanes write to the tree."""
    with (_ROOT / "pyproject.toml").open("rb") as stream:
        pyproject = tomllib.load(stream)

    clean = pyproject["tool"]["poe"]["tasks"]["clean"]
    shell = clean["shell"] if isinstance(clean, dict) else clean
    tokens = set(shell.split())

    for generated in (
        "coverage.json",
        "benchmark-smoke.json",
        "audit-report.txt",
        "dist",
        ".artifact-build-*",
        ".artifact-hashes-*",
        ".coverage.*",
        ".venv-package-smoke-*",
    ):
        assert generated in tokens, f"poe clean does not remove {generated}"
