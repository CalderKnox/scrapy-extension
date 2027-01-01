"""Round-8 executable contracts for packaging, workflow security, and tooling."""

from __future__ import annotations

import re
import shutil
import tomllib
from datetime import date
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest
import yaml
from tools.check_audit_waiver import WaiverPolicyError, validate_waivers
from tools.verify_dist_manifests import FORBIDDEN_PATTERN

_ROOT = Path(__file__).resolve().parents[1]
_WORKFLOWS = _ROOT / ".github" / "workflows"


def _workflow(name: str) -> dict[str, Any]:
    document = yaml.safe_load((_WORKFLOWS / name).read_text(encoding="utf-8"))
    assert isinstance(document, dict)
    return document


def _steps(job: dict[str, Any]) -> list[dict[str, Any]]:
    return [step for step in job.get("steps", ()) if isinstance(step, dict)]


def _pyproject() -> dict[str, Any]:
    with (_ROOT / "pyproject.toml").open("rb") as stream:
        return tomllib.load(stream)


def test_every_workflow_checkout_does_not_persist_credentials() -> None:
    """Credentials must never be written into the checked-out repository config."""
    checkouts = [
        step
        for path in sorted(_WORKFLOWS.glob("*.yml"))
        for job in _workflow(path.name)["jobs"].values()
        for step in _steps(job)
        if str(step.get("uses", "")).startswith("actions/checkout@")
    ]
    assert len(checkouts) >= 8

    for step in checkouts:
        options = step.get("with")
        assert isinstance(options, dict), step
        assert options.get("persist-credentials") is False, step


def test_every_workflow_declares_pr_scoped_concurrency() -> None:
    """Superseded PR runs cancel, while main and scheduled runs stay complete."""
    ci_concurrency = _workflow("ci.yml")["concurrency"]
    codeql_concurrency = _workflow("codeql.yml")["concurrency"]
    release_concurrency = _workflow("release.yml")["concurrency"]

    expected_pr_cancel = "${{ github.event_name == 'pull_request' }}"
    expected_group = (
        "${{ github.workflow }}-${{ github.event_name }}-"
        "${{ github.event_name == 'pull_request' && github.ref || github.run_id }}"
    )
    assert codeql_concurrency["group"] == expected_group
    assert codeql_concurrency["cancel-in-progress"] == expected_pr_cancel
    assert codeql_concurrency["group"] == ci_concurrency["group"]
    assert ci_concurrency["cancel-in-progress"] == expected_pr_cancel
    assert release_concurrency["cancel-in-progress"] is False


def test_workflow_action_refs_are_release_tags_and_permissions_are_least_privilege() -> (
    None
):
    """Remote actions use release tags, and write scopes stay on owning jobs."""
    remote_ref = re.compile(r"^[^@\s]+@v\d+(?:\.\d+\.\d+)?$")
    expected_job_permissions = {
        ("ci.yml", "provenance-attest"): {
            "contents": "read",
            "id-token": "write",
            "attestations": "write",
        },
        ("ci.yml", "provenance-verify"): {
            "contents": "read",
            "attestations": "read",
        },
        ("codeql.yml", "analyze"): {
            "security-events": "write",
            "packages": "read",
            "actions": "read",
            "contents": "read",
        },
        ("release.yml", "build"): {
            "contents": "read",
            "id-token": "write",
            "attestations": "write",
        },
        ("release.yml", "verify"): {
            "contents": "read",
            "attestations": "read",
        },
        ("release.yml", "release"): {
            "contents": "write",
            "actions": "read",
        },
    }
    actual_job_permissions: dict[tuple[str, str], dict[str, str]] = {}
    for path in sorted(_WORKFLOWS.glob("*.yml")):
        workflow = _workflow(path.name)
        assert workflow.get("permissions") == {"contents": "read"}, path.name
        for job_name, job in workflow["jobs"].items():
            assert isinstance(job, dict)
            if "permissions" in job:
                actual_job_permissions[(path.name, job_name)] = dict(job["permissions"])
            for step in _steps(job):
                uses = step.get("uses")
                if isinstance(uses, str) and not uses.startswith("./"):
                    assert remote_ref.fullmatch(uses), f"{path.name}: {uses}"
    assert actual_job_permissions == expected_job_permissions


def test_source_excludes_cover_python_bytecode_artifacts() -> None:
    """Dirty-checkout builds must exclude every bytecode suffix the guard rejects."""
    build = _pyproject()["tool"]["uv"]["build-backend"]
    excludes = set(build["source-exclude"])
    assert {"**/*.pyc", "**/*.pyo"} <= excludes

    manifest_run = next(
        str(step.get("run", ""))
        for step in _steps(_workflow("ci.yml")["jobs"]["unit-tests"])
        if step.get("name") == "Verify wheel and source artifact manifests"
    )
    assert "tools/verify_dist_manifests.py dist" in manifest_run
    guard = re.compile(FORBIDDEN_PATTERN, re.IGNORECASE)
    for sample in (
        "scrapy_extension-0.1.0/examples/stray.pyc",
        "scrapy_extension-0.1.0/examples/stray.pyo",
    ):
        assert guard.search(sample), sample


def test_poe_clean_removes_hypothesis_cache() -> None:
    """The local clean task must also remove the property-test example cache."""
    clean = _pyproject()["tool"]["poe"]["tasks"]["clean"]
    shell = clean["shell"] if isinstance(clean, dict) else clean
    assert ".hypothesis" in shell.split()


def test_poe_python_matrix_tasks_are_locked() -> None:
    """Local verification lanes must use the checked-in lock without rewriting it."""
    tasks = _pyproject()["tool"]["poe"]["tasks"]
    for version in ("3.11", "3.12", "3.13", "3.14", "3.14t"):
        task = tasks[f"test-py{version.replace('.', '')}"]
        shell = task["shell"] if isinstance(task, dict) else task
        tokens = shell.split()
        assert "--locked" in tokens, shell
        assert "--python" in tokens, shell
        assert tokens[tokens.index("--python") + 1] == version, shell
        assert "--group" in tokens, shell
        assert tokens[tokens.index("--group") + 1] == "test", shell


def _policy_checkout(root: Path) -> Path:
    (root / ".github").mkdir(parents=True)
    shutil.copy2(_ROOT / "uv.lock", root / "uv.lock")
    shutil.copy2(
        _ROOT / ".github" / "audit-waivers.toml",
        root / ".github" / "audit-waivers.toml",
    )
    shutil.copytree(
        _ROOT / ".github" / "audit-fixtures",
        root / ".github" / "audit-fixtures",
    )
    return root


def _rewrite_policy_field(checkout: Path, field: str, value: str) -> None:
    policy_path = checkout / ".github" / "audit-waivers.toml"
    text = policy_path.read_text(encoding="utf-8")
    rewritten, count = re.subn(
        rf"^{re.escape(field)} = .*$",
        f"{field} = {value}",
        text,
        count=1,
        flags=re.MULTILINE,
    )
    assert count == 1, field
    policy_path.write_text(rewritten, encoding="utf-8")


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("waived-lock-range", '"   "', "waived-lock-range"),
        ("affected-range", '"   "', "affected-range"),
        ("owner", '"@"', "accountable @owner"),
        ("owner", '"@bad owner"', "accountable @owner"),
        ("rationale", '"' + (" " * 60) + '"', "rationale"),
    ],
)
def test_audit_waiver_rejects_blank_or_unanchored_policy_fields(
    tmp_path: Path,
    field: str,
    value: str,
    message: str,
) -> None:
    """Whitespace must not turn an empty range into an unbounded waiver."""
    checkout = _policy_checkout(tmp_path / "repo")
    _rewrite_policy_field(checkout, field, value)

    with pytest.raises(WaiverPolicyError, match=message):
        validate_waivers(checkout, today=date(2026, 12, 25))


def test_audit_waiver_rejects_non_table_lock_package_entries(tmp_path: Path) -> None:
    checkout = _policy_checkout(tmp_path / "repo")
    (checkout / "uv.lock").write_text(
        'version = 1\npackage = ["not-a-table"]\n',
        encoding="utf-8",
    )

    with pytest.raises(WaiverPolicyError, match="package entries must be tables"):
        validate_waivers(checkout, today=date(2026, 12, 25))


def test_audit_waiver_rejects_symlinked_fixture_directory_escape(
    tmp_path: Path,
) -> None:
    """A symlinked fixtures directory must not escape the repository root."""
    checkout = _policy_checkout(tmp_path / "repo")
    fixtures = checkout / ".github" / "audit-fixtures"
    outside = tmp_path / "outside-fixtures"
    shutil.move(str(fixtures), str(outside))
    try:
        fixtures.symlink_to(outside, target_is_directory=True)
    except OSError:
        pytest.skip("symbolic links are unavailable")

    with pytest.raises(WaiverPolicyError, match="inside the repository root"):
        validate_waivers(checkout, today=date(2026, 12, 25))


def _root_conftest() -> ModuleType:
    spec = spec_from_file_location("root_conftest_round8", _ROOT / "conftest.py")
    assert spec is not None
    assert spec.loader is not None
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_strict_skip_gate_allows_xfail_but_rejects_unclassified_skip(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Expected failures are explicit outcomes, not hidden unit skips."""
    monkeypatch.setenv("SCRAPY_TEST_FAIL_ON_UNEXPECTED_SKIP", "1")
    module = _root_conftest()
    module._UNEXPECTED_SKIPS.clear()

    module.pytest_runtest_logreport(
        SimpleNamespace(
            skipped=True,
            wasxfail="known limitation",
            nodeid="tests/test_example.py::test_known_failure",
            longrepr=(
                "tests/test_example.py",
                1,
                "Skipped: @pytest.mark.xfail(reason='known limitation')",
            ),
        )
    )
    assert module._UNEXPECTED_SKIPS == []

    module.pytest_runtest_logreport(
        SimpleNamespace(
            skipped=True,
            nodeid="tests/test_example.py::test_unclassified_skip",
            longrepr=("tests/test_example.py", 2, "Skipped: a new unit skip"),
        )
    )
    assert module._UNEXPECTED_SKIPS == [
        ("tests/test_example.py::test_unclassified_skip", "Skipped: a new unit skip")
    ]
    module._UNEXPECTED_SKIPS.clear()
