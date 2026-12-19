"""Round-6 executable contracts for CI evidence parity, Python pinning, and PR gates."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import pytest
import yaml
from tools.evaluate_ci_evidence import (
    EvidenceError,
    benchmark_results,
    coverage_results,
)

_ROOT = Path(__file__).resolve().parents[1]
_WORKFLOWS = _ROOT / ".github" / "workflows"

pytest_plugins = ("pytester",)


def _workflow() -> dict[str, Any]:
    document = yaml.safe_load((_WORKFLOWS / "ci.yml").read_text(encoding="utf-8"))
    assert isinstance(document, dict)
    return document


def _steps(job: dict[str, Any]) -> list[dict[str, Any]]:
    return [step for step in job.get("steps", ()) if isinstance(step, dict)]


def _step(job: dict[str, Any], name: str) -> dict[str, Any]:
    return next(step for step in _steps(job) if step.get("name") == name)


def _normalized(value: object) -> str:
    return " ".join(str(value).split())


def _heredoc_script(run: str) -> str:
    match = re.search(r"<<'PY'\n(?P<script>.*?)\n\s*PY(?:\n|$)", run, flags=re.DOTALL)
    assert match is not None, "CI evidence heredoc not found"
    return match.group("script")


def _run_gate(
    script: str,
    filename: str,
    payload: object,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    (tmp_path / filename).write_text(json.dumps(payload), encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    exec(compile(script, f"<ci-{filename}-gate>", "exec"), {})


def _coverage_script() -> str:
    step = _step(
        _workflow()["jobs"]["unit-tests"],
        "Unit tests with statement and branch coverage (integration deselected)",
    )
    return _heredoc_script(str(step["run"]))


def _benchmark_smoke_script() -> str:
    step = _step(
        _workflow()["jobs"]["unit-tests"],
        "Benchmark smoke (five measurements)",
    )
    return _heredoc_script(str(step["run"]))


def _benchmark_payload(
    *,
    rounds: object = 1,
    mean: object = 0.0,
    count: int = 5,
) -> dict[str, object]:
    return {
        "benchmarks": [
            {"stats": {"rounds": rounds, "mean": mean}} for _ in range(count)
        ]
    }


def test_every_ci_uv_sync_pins_the_job_python_version() -> None:
    """Security-scan must not silently use `.python-version` (3.11) over setup 3.12."""
    workflow = _workflow()
    for job_name, job in workflow["jobs"].items():
        setup_versions = [
            str(step["with"]["python-version"])
            for step in _steps(job)
            if str(step.get("uses", "")).startswith("actions/setup-python")
            and isinstance(step.get("with"), dict)
            and "python-version" in step["with"]
        ]
        if not setup_versions:
            continue
        if any("${{ matrix.python-version }}" in version for version in setup_versions):
            expected = "${{ matrix.python-version }}"
        else:
            expected = setup_versions[0]
        for step in _steps(job):
            run = str(step.get("run", ""))
            if "uv sync" not in run:
                continue
            assert f"--python {expected}" in run, (
                f"{job_name}: {step.get('name')} syncs uv without --python {expected}"
            )


@pytest.mark.parametrize(
    "totals",
    [
        {
            "covered_lines": 0,
            "num_statements": 0,
            "covered_branches": 0,
            "num_branches": 0,
        },
        {
            "covered_lines": 95,
            "num_statements": 100,
            "covered_branches": 0,
            "num_branches": 0,
        },
        {
            "covered_lines": -1,
            "num_statements": 100,
            "covered_branches": 91,
            "num_branches": 100,
        },
        {
            "covered_lines": 101,
            "num_statements": 100,
            "covered_branches": 91,
            "num_branches": 100,
        },
        {
            "covered_lines": True,
            "num_statements": 100,
            "covered_branches": 91,
            "num_branches": 100,
        },
        {
            "covered_lines": 95.0,
            "num_statements": 100,
            "covered_branches": 91,
            "num_branches": 100,
        },
    ],
)
def test_ci_coverage_gate_rejects_malformed_totals_like_the_evaluator(
    totals: dict[str, object],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Zero/malformed counts must not satisfy the inline percentage gate."""
    with pytest.raises(AssertionError):
        _run_gate(
            _coverage_script(),
            "coverage.json",
            {"totals": totals},
            tmp_path,
            monkeypatch,
        )
    with pytest.raises(EvidenceError):
        coverage_results({"totals": totals})


@pytest.mark.parametrize(
    "payload",
    [
        {"benchmarks": {}},
        _benchmark_payload(count=4),
        _benchmark_payload(rounds=0),
        _benchmark_payload(rounds=-1),
        _benchmark_payload(rounds=True),
        _benchmark_payload(rounds=1.5),
        _benchmark_payload(mean=-1),
        _benchmark_payload(mean=True),
        _benchmark_payload(mean=None),
        _benchmark_payload(mean=float("nan")),
        _benchmark_payload(mean=float("inf")),
    ],
)
def test_ci_benchmark_smoke_gate_matches_the_evaluator(
    payload: dict[str, object],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Timing evidence must be validated identically before and after upload."""
    with pytest.raises(AssertionError):
        _run_gate(
            _benchmark_smoke_script(),
            "benchmark-smoke.json",
            payload,
            tmp_path,
            monkeypatch,
        )
    with pytest.raises(EvidenceError):
        benchmark_results(payload)


def test_ci_evidence_gates_accept_valid_boundary_evidence(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The stricter validation keeps exact-boundary evidence passing."""
    totals = {
        "covered_lines": 95,
        "num_statements": 100,
        "covered_branches": 91,
        "num_branches": 100,
    }
    _run_gate(
        _coverage_script(),
        "coverage.json",
        {"totals": totals},
        tmp_path,
        monkeypatch,
    )
    _, passed = coverage_results({"totals": totals})
    assert passed is True

    benchmark_payload = _benchmark_payload(mean=0)
    _run_gate(
        _benchmark_smoke_script(),
        "benchmark-smoke.json",
        benchmark_payload,
        tmp_path,
        monkeypatch,
    )
    assert len(benchmark_results(benchmark_payload)) == 5


def test_integration_timeout_override_respects_explicit_marker(
    pytester: pytest.Pytester,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A module/class timeout marker must not be shadowed by the 120s default."""
    root_conftest = _ROOT / "conftest.py"
    pytester.makeconftest(
        f"""
from importlib.util import module_from_spec, spec_from_file_location

_spec = spec_from_file_location("root_conftest_round6", {str(root_conftest)!r})
assert _spec is not None and _spec.loader is not None
_module = module_from_spec(_spec)
_spec.loader.exec_module(_module)
pytest_collection_modifyitems = _module.pytest_collection_modifyitems
"""
    )
    monkeypatch.setenv("SCRAPY_TEST_INTEGRATION", "1")
    pytester.makepyfile(
        """
import pytest

pytestmark = [pytest.mark.integration, pytest.mark.timeout(7)]


def test_explicit_timeout(request):
    marker = request.node.get_closest_marker("timeout")
    assert marker is not None
    assert marker.args == (7,), marker.args
"""
    )

    result = pytester.runpytest()

    result.assert_outcomes(passed=1)


def test_dependabot_prs_skip_attestation_provenance_and_security_scan() -> None:
    """Dependabot PRs have a read-only token and no OIDC, like fork PRs."""
    workflow = _workflow()
    attest_step = next(
        step
        for job in workflow["jobs"].values()
        for step in _steps(job)
        if str(step.get("uses", "")).startswith("actions/attest-build-provenance")
    )
    assert "github.event.pull_request.user.login != 'dependabot[bot]'" in _normalized(
        attest_step["if"]
    )

    for job_name in ("security-scan", "provenance-verify"):
        condition = _normalized(workflow["jobs"][job_name]["if"])
        assert "github.event.pull_request.user.login != 'dependabot[bot]'" in condition
        assert (
            "github.event.pull_request.head.repo.owner.login == github.repository_owner"
            in condition
        )
        assert (
            "github.event.pull_request.head.repo.full_name == github.repository"
            in condition
        )

    confirm_step = next(
        step
        for step in _steps(workflow["jobs"]["lifecycle-confirm"])
        if "FORK" in (step.get("env") or {})
    )
    fork = _normalized(confirm_step["env"]["FORK"])
    provenance_fork = _normalized(confirm_step["env"]["PROVENANCE_FORK"])
    assert "github.event.pull_request.user.login == 'dependabot[bot]'" in fork
    assert (
        "github.event.pull_request.user.login == 'dependabot[bot]'" in provenance_fork
    )
    assert fork == provenance_fork

    # The 3.11 unit lane still performs the locked dependency audit for every
    # event, so skipping the separate security-scan job loses no dependency gate.
    audit_step = _step(workflow["jobs"]["unit-tests"], "Dependency vulnerability audit")
    assert _normalized(audit_step["if"]) == "matrix.python-version == '3.11'"
    assert "uv audit --locked" in str(audit_step["run"])
