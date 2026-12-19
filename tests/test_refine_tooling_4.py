"""Round-4 executable contracts for CI coverage and release evidence gates."""

from __future__ import annotations

import json
import re
import warnings
from pathlib import Path
from typing import Any

import pytest
import yaml
from tools.evaluate_ci_evidence import coverage_results

_ROOT = Path(__file__).resolve().parents[1]
_CI_WORKFLOW = _ROOT / ".github" / "workflows" / "ci.yml"
_RELEASE_WORKFLOW = _ROOT / ".github" / "workflows" / "release.yml"


def _workflow(path: Path) -> dict[str, Any]:
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    assert isinstance(document, dict)
    return document


def _coverage_gate_script() -> str:
    workflow = _workflow(_CI_WORKFLOW)
    coverage_step = next(
        step
        for step in workflow["jobs"]["unit-tests"]["steps"]
        if step.get("name")
        == "Unit tests with statement and branch coverage (integration deselected)"
    )
    run = str(coverage_step["run"])
    heredoc = re.search(
        r"<<'PY'\n(?P<script>.*?)\n\s*PY(?:\n|$)",
        run,
        flags=re.DOTALL,
    )
    assert heredoc is not None
    return heredoc.group("script")


def _execute_gate(
    script: str,
    totals: dict[str, int],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    (tmp_path / "coverage.json").write_text(
        json.dumps({"totals": totals}), encoding="utf-8"
    )
    monkeypatch.chdir(tmp_path)
    exec(compile(script, "<ci-coverage-gate>", "exec"), {})


def test_ci_coverage_gate_cross_multiplies_exactly_like_the_evaluator(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Floating-point rates can round a below-floor ratio up to the floor.

    With very large counts, ``100 * covered / total`` rounds to the exact
    threshold in binary floating point even though the ratio is strictly below
    it. The inline CI gate must cross-multiply integers, matching
    ``tools/evaluate_ci_evidence.py``.
    """
    script = _coverage_gate_script()
    assert "statement_floor = 95\n" in script
    assert "branch_floor = 91\n" in script
    assert "covered_lines * 100 >= num_statements * statement_floor" in script
    assert "covered_branches * 100 >= num_branches * branch_floor" in script
    assert "statement_rate" not in script
    assert "branch_rate" not in script

    passing = {
        "covered_lines": 95,
        "num_statements": 100,
        "covered_branches": 91,
        "num_branches": 100,
    }
    _execute_gate(script, passing, tmp_path, monkeypatch)
    _, evaluator_passed = coverage_results({"totals": passing})
    assert evaluator_passed is True

    precision = 10**18
    for label, covered_key, total_key, floor in (
        ("statement", "covered_lines", "num_statements", 95),
        ("branch", "covered_branches", "num_branches", 91),
    ):
        below_floor = {
            **passing,
            total_key: precision,
            covered_key: floor * precision // 100 - 1,
        }
        with pytest.raises(AssertionError, match=label):
            _execute_gate(script, below_floor, tmp_path, monkeypatch)
        _, evaluator_passed = coverage_results({"totals": below_floor})
        assert evaluator_passed is False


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
