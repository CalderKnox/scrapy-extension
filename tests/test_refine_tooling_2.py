"""Round-2 executable contracts for workflow hygiene and opt-in env gates."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml

_ROOT = Path(__file__).resolve().parents[1]
_WORKFLOWS = _ROOT / ".github" / "workflows"

pytest_plugins = ("pytester",)


def _workflow(name: str) -> dict[str, Any]:
    document = yaml.safe_load((_WORKFLOWS / name).read_text(encoding="utf-8"))
    assert isinstance(document, dict)
    return document


def _normalized(value: object) -> str:
    return " ".join(str(value).split())


def _install_root_hooks(pytester: pytest.Pytester) -> None:
    root_conftest = _ROOT / "conftest.py"
    pytester.makeconftest(
        f"""
from importlib.util import module_from_spec, spec_from_file_location

_spec = spec_from_file_location("root_conftest", {str(root_conftest)!r})
assert _spec is not None and _spec.loader is not None
_module = module_from_spec(_spec)
_spec.loader.exec_module(_module)
pytest_collection_modifyitems = _module.pytest_collection_modifyitems
pytest_runtest_logreport = _module.pytest_runtest_logreport
pytest_sessionfinish = _module.pytest_sessionfinish
"""
    )


@pytest.mark.parametrize("value", ["0", "false", "off", "2"])
def test_integration_opt_in_requires_documented_one(
    pytester: pytest.Pytester,
    monkeypatch: pytest.MonkeyPatch,
    value: str,
) -> None:
    """A conventional false-y value must not admit the live-broker tier."""
    monkeypatch.setenv("SCRAPY_TEST_INTEGRATION", value)
    _install_root_hooks(pytester)
    pytester.makepyfile(
        """
import pytest


@pytest.mark.integration
def test_integration_gate():
    pass
"""
    )

    result = pytester.runpytest()

    result.assert_outcomes(skipped=1)


def test_integration_opt_in_accepts_documented_one(
    pytester: pytest.Pytester,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("SCRAPY_TEST_INTEGRATION", "1")
    _install_root_hooks(pytester)
    pytester.makepyfile(
        """
import pytest


@pytest.mark.integration
def test_integration_gate():
    pass
"""
    )

    result = pytester.runpytest()

    result.assert_outcomes(passed=1)


@pytest.mark.parametrize("value", ["0", "false", "off"])
def test_unexpected_skip_gate_requires_documented_one(
    pytester: pytest.Pytester,
    monkeypatch: pytest.MonkeyPatch,
    value: str,
) -> None:
    """Disabling strict skip mode with ``=0`` must not fail unclassified skips."""
    monkeypatch.setenv("SCRAPY_TEST_FAIL_ON_UNEXPECTED_SKIP", value)
    _install_root_hooks(pytester)
    pytester.makepyfile(
        """
import pytest


def test_unclassified_skip():
    pytest.skip("local diagnostic skip")
"""
    )

    result = pytester.runpytest()

    result.assert_outcomes(skipped=1)
    assert result.ret == 0


def test_security_scan_and_confirmation_skip_only_identity_verified_forks() -> None:
    """Owner-only fork detection misreads a same-owner fork as trusted."""
    workflow = _workflow("ci.yml")
    security_if = _normalized(workflow["jobs"]["security-scan"].get("if", ""))
    for fragment in (
        "github.event_name != 'pull_request'",
        "github.event.pull_request.head.repo.owner.login == github.repository_owner",
        "github.event.pull_request.head.repo.full_name == github.repository",
    ):
        assert fragment in security_if

    confirm_step = next(
        step
        for step in workflow["jobs"]["lifecycle-confirm"]["steps"]
        if isinstance(step, dict) and "FORK" in (step.get("env") or {})
    )
    fork = _normalized(confirm_step["env"]["FORK"])
    provenance_fork = _normalized(confirm_step["env"]["PROVENANCE_FORK"])
    assert fork == provenance_fork
    assert (
        "github.event.pull_request.head.repo.owner.login != github.repository_owner"
        in fork
    )
    assert "github.event.pull_request.head.repo.full_name != github.repository" in fork


def test_every_workflow_job_is_time_bounded_and_defaults_to_read_only() -> None:
    """A stalled runner cannot consume Actions' multi-hour default timeout."""
    for path in sorted(_WORKFLOWS.glob("*.y*ml")):
        workflow = _workflow(path.name)
        permissions = workflow.get("permissions")
        if permissions is not None:
            assert permissions == {"contents": "read"}, path.name
        for job_name, job in workflow["jobs"].items():
            timeout = job.get("timeout-minutes")
            message = f"{path.name}:{job_name} needs a bounded timeout-minutes"
            assert isinstance(timeout, int), message
            assert not isinstance(timeout, bool), message
            assert 0 < timeout <= 60, message
