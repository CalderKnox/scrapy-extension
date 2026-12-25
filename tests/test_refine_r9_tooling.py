"""Round-9 executable contracts for packaging, workflows, waivers, and pytest gates."""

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

_ROOT = Path(__file__).resolve().parents[1]
_WORKFLOWS = _ROOT / ".github" / "workflows"

pytest_plugins = ("pytester",)


def _workflow(name: str) -> dict[str, Any]:
    document = yaml.safe_load((_WORKFLOWS / name).read_text(encoding="utf-8"))
    assert isinstance(document, dict)
    return document


def _workflow_paths() -> list[Path]:
    return sorted(_WORKFLOWS.glob("*.yml")) + sorted(_WORKFLOWS.glob("*.yaml"))


def _run_blocks(workflow: dict[str, Any]) -> list[str]:
    return [
        str(step["run"])
        for job in workflow["jobs"].values()
        for step in job.get("steps", ())
        if isinstance(step, dict) and isinstance(step.get("run"), str)
    ]


def _join_continuations(run: str) -> str:
    return re.sub(r"\\\n\s*", " ", run)


def _pyproject() -> dict[str, Any]:
    with (_ROOT / "pyproject.toml").open("rb") as stream:
        return tomllib.load(stream)


def _task_shell(tasks: dict[str, Any], name: str) -> str:
    task = tasks[name]
    return str(task["shell"]) if isinstance(task, dict) else str(task)


def test_release_ci_precondition_rejects_non_success_from_any_event() -> None:
    """The push-event success is required, but any failing run blocks release."""
    release = _workflow("release.yml")
    step = next(
        step
        for step in release["jobs"]["release"]["steps"]
        if isinstance(step, dict)
        and step.get("name") == "Require a successful CI run for the tagged commit"
    )
    run = str(step["run"])

    assert 'select(.event == "push" and .conclusion == "success")' in run
    assert '[.[] | select(.conclusion != "success")] | length' in run
    assert 'select(.event == "push" and .conclusion != "success")' not in run


def test_workflows_install_one_exact_pinned_uv_version() -> None:
    """Every workflow must install the same exact uv CLI version, never floating."""
    pins: set[str] = set()
    for path in _workflow_paths():
        for run in _run_blocks(_workflow(path.name)):
            for line in _join_continuations(run).splitlines():
                match = re.search(
                    r"python3?\s+-m\s+pip\s+install\s+(.+)$", line.strip()
                )
                if match is None:
                    continue
                for requirement in match.group(1).split():
                    pin = re.fullmatch(r"uv==(\d+\.\d+\.\d+)", requirement)
                    assert pin is not None, (path.name, requirement)
                    pins.add(pin.group(1))
    assert len(pins) == 1, pins


def test_workflow_uv_sync_audit_run_and_lock_assert_the_lock() -> None:
    """CI must never silently rewrite uv.lock or resolve a drifting environment."""
    for path in _workflow_paths():
        for run in _run_blocks(_workflow(path.name)):
            for line in _join_continuations(run).splitlines():
                stripped = line.strip()
                if not stripped or stripped.startswith("#"):
                    continue
                tokens = stripped.split()
                if re.search(r"\buv sync\b", stripped):
                    assert "--locked" in tokens, (path.name, stripped)
                if re.search(r"\buv audit\b", stripped):
                    assert "--locked" in tokens, (path.name, stripped)
                if re.search(r"\buv run\b", stripped):
                    assert {"--no-sync", "--locked"} & set(tokens), (
                        path.name,
                        stripped,
                    )
                if re.search(r"\buv lock\b", stripped):
                    assert "--check" in tokens, (path.name, stripped)


def test_poe_verification_tasks_are_locked_and_read_only() -> None:
    """Local verification commands must not resolve or rewrite the worktree."""
    tasks = _pyproject()["tool"]["poe"]["tasks"]
    assert tasks["full"] == ["check", "audit"]

    audit_tokens = _task_shell(tasks, "audit").split()
    assert audit_tokens[:2] == ["uv", "run"]
    assert "--isolated" in audit_tokens
    assert "--locked" in audit_tokens
    # deptry needs installed runtime metadata to distinguish transitive
    # imports (DEP003) from missing packages (DEP001).
    assert "--only-group" not in audit_tokens
    assert "--no-default-groups" in audit_tokens
    assert audit_tokens[audit_tokens.index("--group") + 1] == "audit"
    assert audit_tokens[-2:] == ["deptry", "."]

    for version in ("3.11", "3.12", "3.13", "3.14", "3.14t"):
        shell = _task_shell(tasks, f"test-py{version.replace('.', '')}")
        assert "--locked" in shell.split(), shell

    for name in ("format-check", "lint-check", "type-check", "security-check"):
        shell = _task_shell(tasks, name)
        assert "--fix" not in shell.split(), (name, shell)
        assert "--unsafe-fixes" not in shell.split(), (name, shell)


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


def _rewrite_file(path: Path, old: str, new: str) -> None:
    text = path.read_text(encoding="utf-8")
    assert old in text, old
    path.write_text(text.replace(old, new, 1), encoding="utf-8")


@pytest.mark.parametrize(
    ("old", "new", "message"),
    [
        (
            'affected-range = ">=0.7,<2.20.0"',
            'affected-range = ">=not-a-version"',
            "affected-range is not a valid version specifier",
        ),
        (
            'waived-lock-range = "==2.20.0"',
            'waived-lock-range = ">not-a-version"',
            "waived-lock-range is not a valid version specifier",
        ),
        (
            'advisory = "PYSEC-2017-83"',
            'advisory = "PYSEC 2017 83"',
            "must not contain whitespace",
        ),
        (
            'package = "scrapy"',
            'package = "scra py"',
            "must not contain whitespace",
        ),
    ],
)
def test_audit_waiver_rejects_malformed_specifiers_and_whitespace_ids(
    tmp_path: Path,
    old: str,
    new: str,
    message: str,
) -> None:
    checkout = _policy_checkout(tmp_path / "repo")
    _rewrite_file(checkout / ".github" / "audit-waivers.toml", old, new)

    with pytest.raises(WaiverPolicyError, match=message):
        validate_waivers(checkout, today=date(2026, 12, 25))


def test_audit_waiver_rejects_invalid_locked_version(tmp_path: Path) -> None:
    checkout = _policy_checkout(tmp_path / "repo")
    lock_path = checkout / "uv.lock"
    original = lock_path.read_text(encoding="utf-8")
    mutated = re.sub(
        r'(name = "scrapy"\nversion = ")[^"]+(")',
        r"\g<1>not-a-version\g<2>",
        original,
        count=1,
    )
    assert mutated != original
    lock_path.write_text(mutated, encoding="utf-8")

    with pytest.raises(WaiverPolicyError, match="not a valid PEP 440 version"):
        validate_waivers(checkout, today=date(2026, 12, 25))


def test_audit_waiver_rejects_invalid_fixture_json(tmp_path: Path) -> None:
    checkout = _policy_checkout(tmp_path / "repo")
    fixture_path = checkout / ".github" / "audit-fixtures" / "PYSEC-2017-83.json"
    fixture_path.write_text("{", encoding="utf-8")

    with pytest.raises(WaiverPolicyError, match="invalid JSON"):
        validate_waivers(checkout, today=date(2026, 12, 25))


def _root_conftest() -> ModuleType:
    spec = spec_from_file_location("root_conftest_round9", _ROOT / "conftest.py")
    assert spec is not None
    assert spec.loader is not None
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_strict_skip_gate_records_collection_level_skips(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A skipped module must not silently disappear from a strict CI run."""
    monkeypatch.setenv("SCRAPY_TEST_FAIL_ON_UNEXPECTED_SKIP", "1")
    module = _root_conftest()
    module._UNEXPECTED_SKIPS.clear()

    module.pytest_collectreport(
        SimpleNamespace(
            skipped=True,
            nodeid="tests/test_plain.py",
            longrepr=("tests/test_plain.py", 1, "Skipped: module-level skip"),
        )
    )
    assert module._UNEXPECTED_SKIPS == [
        ("tests/test_plain.py", "Skipped: module-level skip")
    ]

    module.pytest_collectreport(
        SimpleNamespace(
            skipped=True,
            nodeid="tests/integration/test_optional.py",
            longrepr=(
                "tests/integration/test_optional.py",
                4,
                "Skipped: Set SCRAPY_TEST_OPTIONAL_URL to run this test.",
            ),
        )
    )
    assert module._UNEXPECTED_SKIPS == [
        ("tests/test_plain.py", "Skipped: module-level skip")
    ]
    module._UNEXPECTED_SKIPS.clear()


def test_strict_skip_gate_fails_an_end_to_end_module_level_skip(
    pytester: pytest.Pytester,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("SCRAPY_TEST_FAIL_ON_UNEXPECTED_SKIP", "1")
    root_conftest = _ROOT / "conftest.py"
    pytester.makeconftest(
        f"""
from importlib.util import module_from_spec, spec_from_file_location

_spec = spec_from_file_location("root_conftest_round9_pytester", {str(root_conftest)!r})
assert _spec is not None and _spec.loader is not None
_module = module_from_spec(_spec)
_spec.loader.exec_module(_module)
pytest_collectreport = _module.pytest_collectreport
pytest_runtest_logreport = _module.pytest_runtest_logreport
pytest_sessionstart = _module.pytest_sessionstart
pytest_sessionfinish = _module.pytest_sessionfinish
"""
    )
    pytester.makepyfile(
        test_module_skip="""
import pytest

pytest.skip("module-level skip in a unit module", allow_module_level=True)


def test_never_collected():
    assert True
"""
    )

    result = pytester.runpytest()

    result.assert_outcomes(skipped=1)
    assert result.ret != 0
    result.stdout.fnmatch_lines("*unexpected skips*")
    result.stdout.fnmatch_lines("*test_module_skip.py*")
