"""Round-4 executable contracts for CI coverage and release evidence gates."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import warnings
from pathlib import Path
from typing import Any

import pytest
import yaml
from tools.evaluate_ci_evidence import EvidenceError, coverage_results

_ROOT = Path(__file__).resolve().parents[1]
_CI_WORKFLOW = _ROOT / ".github" / "workflows" / "ci.yml"
_RELEASE_WORKFLOW = _ROOT / ".github" / "workflows" / "release.yml"


def _workflow(path: Path) -> dict[str, Any]:
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    assert isinstance(document, dict)
    return document


def test_ci_coverage_step_uses_the_shared_evaluator() -> None:
    """The CI lane and the lifecycle evaluator must share one floor check.

    Integer cross-multiplication refuses to let binary floating-point
    rounding turn a just-below ratio (e.g. 94.9999999999999999%) into a
    passing 95.0%; the workflow invokes the shared tool instead of
    duplicating that arithmetic.
    """
    workflow = _workflow(_CI_WORKFLOW)
    coverage_step = next(
        step
        for step in workflow["jobs"]["unit-tests"]["steps"]
        if step.get("name")
        == "Unit tests with statement and branch coverage (integration deselected)"
    )
    run = str(coverage_step["run"])
    assert "tools/evaluate_ci_evidence.py" in run
    assert "--coverage coverage.json" in run
    assert "<<'PY'" not in run

    passing = {
        "covered_lines": 95,
        "num_statements": 100,
        "covered_branches": 91,
        "num_branches": 100,
    }
    _, evaluator_passed = coverage_results({"totals": passing})
    assert evaluator_passed is True

    precision = 10**18
    for covered_key, total_key, floor in (
        ("covered_lines", "num_statements", 95),
        ("covered_branches", "num_branches", 91),
    ):
        below_floor = {
            **passing,
            total_key: precision,
            covered_key: floor * precision // 100 - 1,
        }
        _, evaluator_passed = coverage_results({"totals": below_floor})
        assert evaluator_passed is False
        with pytest.raises(EvidenceError):
            coverage_results({"totals": {**passing, total_key: 0}})


@pytest.mark.parametrize(
    ("first_event", "last_event", "last_conclusion", "allowed"),
    [
        ("pull_request", "push", "success", True),
        ("pull_request", "pull_request", "success", False),
        ("push", "pull_request", "failure", False),
        ("push", "workflow_dispatch", "cancelled", False),
        ("push", "workflow_dispatch", None, True),
    ],
)
def test_release_ci_precondition_across_pages(
    tmp_path: Path,
    first_event: str,
    last_event: str,
    last_conclusion: str | None,
    allowed: bool,
) -> None:
    """Exercise the real gate offline, including a deciding run on page two."""
    sha = "a" * 40
    first = {
        "head_sha": sha,
        "status": "completed",
        "event": first_event,
        "conclusion": "success",
        "html_url": "https://example.org/first",
    }
    last = {
        "id": 101,
        "head_sha": sha,
        "status": "completed" if last_conclusion else "in_progress",
        "event": last_event,
        "conclusion": last_conclusion,
        "html_url": "https://example.org/last",
    }
    pages = [
        {
            "total_count": 101,
            "workflow_runs": [dict(first, id=i) for i in range(1, 101)],
        },
        {"total_count": 101, "workflow_runs": [last]},
    ]
    result = _run_release_ci_gate(tmp_path, sha, pages)
    assert result.returncode == (0 if allowed else 1), result.stderr
    summary = (tmp_path / "summary").read_text(encoding="utf-8")
    assert f"{first_event} success: https://example.org/first" in summary
    assert (last["html_url"] in summary) == bool(last_conclusion)


@pytest.mark.parametrize(
    ("total", "ids"),
    [(2, [1]), (2, [1, 1]), (1000, range(1000))],
    ids=["missing-run", "overlapping-pages", "search-cap"],
)
def test_release_ci_precondition_rejects_incomplete_history(
    tmp_path: Path, total: int, ids: list[int] | range
) -> None:
    sha = "a" * 40
    run = {
        "head_sha": sha,
        "status": "completed",
        "event": "push",
        "conclusion": "success",
    }
    pages = [{"total_count": total, "workflow_runs": [dict(run, id=i) for i in ids]}]
    result = _run_release_ci_gate(tmp_path, sha, pages)
    assert result.returncode != 0
    assert "Incomplete or inconsistent CI run history" in result.stderr


def _run_release_ci_gate(
    tmp_path: Path, sha: str, pages: list[dict[str, Any]]
) -> subprocess.CompletedProcess[str]:
    if not shutil.which("bash") or not shutil.which("jq"):
        pytest.skip("release evidence checks require Bash and jq")
    release = _workflow(_RELEASE_WORKFLOW)["jobs"]["release"]
    step = next(
        step
        for step in release["steps"]
        if step.get("name") == "Require a successful CI run for the tagged commit"
    )
    return subprocess.run(
        ["bash", "-c", "gh() { cat; }\n" + step["run"]],
        input=json.dumps(pages),
        cwd=tmp_path,
        env={
            "PATH": os.environ["PATH"],
            "GITHUB_REPOSITORY": "example/repo",
            "GITHUB_SHA": sha,
            "GITHUB_STEP_SUMMARY": str(tmp_path / "summary"),
        },
        text=True,
        capture_output=True,
        timeout=10,
    )


def test_backends_test_module_compiles_without_syntax_warnings() -> None:
    """Invalid escape sequences (e.g. ``\\Z`` in a docstring) warn at compile time."""
    source = (_ROOT / "tests" / "test_backends.py").read_text(encoding="utf-8")
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        compile(source, "tests/test_backends.py", "exec")
