"""Round-7 executable contracts for CI interpreter checks and sdist manifests."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import yaml
from tools.verify_dist_manifests import REQUIRED_SDIST_ENTRIES

_ROOT = Path(__file__).resolve().parents[1]
_WORKFLOWS = _ROOT / ".github" / "workflows"


def _workflow(name: str) -> dict[str, Any]:
    document = yaml.safe_load((_WORKFLOWS / name).read_text(encoding="utf-8"))
    assert isinstance(document, dict)
    return document


def _steps(job: dict[str, Any]) -> list[dict[str, Any]]:
    return [step for step in job.get("steps", ()) if isinstance(step, dict)]


def _run(step: dict[str, Any]) -> str:
    return str(step.get("run", ""))


def test_every_ci_synced_python_job_verifies_its_interpreter() -> None:
    """Each lane that syncs a uv environment must prove the active Python version."""
    workflow = _workflow("ci.yml")
    verified_jobs: set[str] = set()

    for job_name, job in workflow["jobs"].items():
        steps = _steps(job)
        setup_versions = [
            str(step["with"]["python-version"])
            for step in steps
            if str(step.get("uses", "")).startswith("actions/setup-python")
            and isinstance(step.get("with"), dict)
            and "python-version" in step["with"]
        ]
        if not setup_versions or not any("uv sync" in _run(step) for step in steps):
            continue

        verify_indices = [
            index
            for index, step in enumerate(steps)
            if "sys.version_info[:2] ==" in _run(step)
        ]
        assert verify_indices, f"{job_name} syncs uv without verifying its interpreter"
        assert len(verify_indices) == 1, job_name
        verify_index = verify_indices[0]
        verify_run = _run(steps[verify_index])

        if any("${{ matrix.python-version }}" in version for version in setup_versions):
            assert (
                "expected = tuple(map(int, '${{ matrix.python-version }}'.split('.')))"
                in verify_run
            ), job_name
            assert "sys.version_info[:2] == expected" in verify_run, job_name
        else:
            major, minor = setup_versions[0].split(".")[:2]
            assert f"sys.version_info[:2] == ({major}, {minor})" in verify_run, job_name

        gate_indices = [
            index
            for index, step in enumerate(steps)
            if index != verify_index
            and ("pytest" in _run(step) or "uv audit" in _run(step))
        ]
        for gate_index in gate_indices:
            assert gate_index > verify_index, (
                f"{job_name}: interpreter check must precede tests/audit"
            )
        verified_jobs.add(job_name)

    assert verified_jobs == {
        "unit-tests",
        "integration-tests",
        "nightly-serial-determinism",
        "security-scan",
    }


def test_every_workflow_job_using_python_pins_its_interpreter() -> None:
    for name in ("ci.yml", "release.yml"):
        for job_name, job in _workflow(name)["jobs"].items():
            steps = _steps(job)
            python_steps = [
                index
                for index, step in enumerate(steps)
                if re.search(r"(?<![\w/.-])python3?\s", _run(step))
            ]
            if not python_steps:
                continue
            setup_steps = [
                index
                for index, step in enumerate(steps)
                if str(step.get("uses", "")).startswith("actions/setup-python")
            ]
            assert setup_steps, f"{name}:{job_name} runs python without setup-python"
            assert setup_steps[0] < python_steps[0], (
                f"{name}:{job_name} runs python before setup-python"
            )


def _required_sdist_entries(workflow_name: str, job_name: str) -> list[str]:
    workflow = _workflow(workflow_name)
    run = next(
        _run(step)
        for step in _steps(workflow["jobs"][job_name])
        if step.get("name") == "Verify wheel and source artifact manifests"
    )
    assert "tools/verify_dist_manifests.py dist" in run, workflow_name
    return list(REQUIRED_SDIST_ENTRIES)


def test_sdist_manifest_guards_require_license_and_readme() -> None:
    """Release archives must retain the license text and user-facing README."""
    for workflow_name, job_name in (("ci.yml", "unit-tests"), ("release.yml", "build")):
        required = _required_sdist_entries(workflow_name, job_name)
        assert "LICENSE" in required, workflow_name
        assert "README.md" in required, workflow_name
        assert required == _required_sdist_entries("ci.yml", "unit-tests"), (
            workflow_name
        )
