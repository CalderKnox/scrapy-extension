"""Round-4 executable contracts for CI coverage and release evidence gates."""

from __future__ import annotations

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


def test_release_ci_precondition_requires_a_successful_push_event_run() -> None:
    """A PR or merge-ref CI pass cannot stand in for post-merge main CI."""
    workflow = _workflow(_RELEASE_WORKFLOW)
    release = workflow["jobs"]["release"]
    step = next(
        step
        for step in release["steps"]
        if step.get("name") == "Require a successful CI run for the tagged commit"
    )
    run = str(step["run"])

    assert "--json headSha,status,conclusion,event,url" in run
    assert 'select(.event == "push" and .conclusion == "success")' in run
    # Non-successful completed runs still block, regardless of which event made
    # them, so a failing PR or dispatch run for the same commit is not ignored.
    assert '[.[] | select(.conclusion != "success")] | length' in run
    assert 'select(.event == "push" and .conclusion != "success")' not in run
    assert "select(.headSha == $sha)" in run
    assert 'select(.status == "completed")' in run


def test_backends_test_module_compiles_without_syntax_warnings() -> None:
    """Invalid escape sequences (e.g. ``\\Z`` in a docstring) warn at compile time."""
    source = (_ROOT / "tests" / "test_backends.py").read_text(encoding="utf-8")
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        compile(source, "tests/test_backends.py", "exec")
