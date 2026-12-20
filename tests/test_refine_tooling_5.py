"""Round-5 executable contracts for collection gates and packaging guards."""

from __future__ import annotations

import re
import tomllib
from pathlib import Path

import pytest
import yaml
from tools.verify_dist_manifests import FORBIDDEN_PATTERN

_ROOT = Path(__file__).resolve().parents[1]
_WORKFLOWS = _ROOT / ".github" / "workflows"

pytest_plugins = ("pytester",)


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
"""
    )


def test_unmarked_integration_directory_tests_run_without_live_opt_in(
    pytester: pytest.Pytester,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Directory basename keywords must not gate pure tests as live-broker ones."""
    monkeypatch.delenv("SCRAPY_TEST_INTEGRATION", raising=False)
    monkeypatch.delenv("SCRAPY_TEST_FAIL_ON_UNEXPECTED_SKIP", raising=False)
    _install_root_hooks(pytester)
    pytester.mkdir("tests")
    pytester.mkdir("tests/integration")
    pytester.makepyfile(
        **{
            "tests/integration/test_pure_helper.py": """
def test_pure_helper(request):
    assert request.node.get_closest_marker("integration") is None
    assert request.node.get_closest_marker("timeout") is None
""",
            "tests/integration/test_live_broker.py": """
import pytest


@pytest.mark.integration
def test_live_broker():
    pass
""",
        }
    )

    result = pytester.runpytest()

    result.assert_outcomes(passed=1, skipped=1)

    selected = pytester.runpytest("-m", "not integration")

    selected.assert_outcomes(passed=1, deselected=1)


def test_unmarked_benchmark_directory_tests_run_without_benchmark_opt_in(
    pytester: pytest.Pytester,
) -> None:
    """A directory named benchmark is a keyword, not a benchmark marker."""
    _install_root_hooks(pytester)
    pytester.mkdir("benchmark")
    pytester.makepyfile(
        **{
            "benchmark/test_pure_helper.py": """
def test_pure_helper():
    assert True
"""
        }
    )

    result = pytester.runpytest()

    result.assert_outcomes(passed=1)


def test_benchmark_marker_still_requires_explicit_opt_in(
    pytester: pytest.Pytester,
) -> None:
    _install_root_hooks(pytester)
    pytester.makepyfile(
        """
import pytest


@pytest.mark.benchmark
def test_measurement():
    pass
"""
    )

    result = pytester.runpytest()

    result.assert_outcomes(skipped=1)


def _manifest_guard(workflow_name: str, job_name: str) -> re.Pattern[str]:
    workflow = yaml.safe_load((_WORKFLOWS / workflow_name).read_text(encoding="utf-8"))
    run = next(
        str(step.get("run", ""))
        for step in workflow["jobs"][job_name]["steps"]
        if step.get("name") == "Verify wheel and source artifact manifests"
    )
    assert "tools/verify_dist_manifests.py dist" in run, workflow_name
    return re.compile(FORBIDDEN_PATTERN, re.IGNORECASE)


def test_manifest_guards_and_source_excludes_reject_virtualenvs() -> None:
    """Nested virtualenvs are ignored by Git but can sit inside included trees."""
    with (_ROOT / "pyproject.toml").open("rb") as stream:
        pyproject = tomllib.load(stream)
    excludes = set(pyproject["tool"]["uv"]["build-backend"]["source-exclude"])
    assert {"**/.venv*/**", "**/venv/**"} <= excludes

    guards = (
        _manifest_guard("ci.yml", "unit-tests"),
        _manifest_guard("release.yml", "build"),
    )
    assert guards[0].pattern == guards[1].pattern

    forbidden = (
        "scrapy_extension-0.1.0/.venv/bin/python",
        "scrapy_extension-0.1.0/.venv/pyvenv.cfg",
        "scrapy_extension-0.1.0/venv/bin/python",
        "scrapy_extension-0.1.0/examples/.venv/lib/python3.11/site-packages/x.py",
        "scrapy_extension-0.1.0/examples/.venv-package-smoke-all-x/bin/python",
        "scrapy_extension-0.1.0/tests/venv/lib/python3.11/site-packages/x.py",
    )
    allowed = (
        "scrapy_extension-0.1.0/scrapy_extension/settings/venv.py",
        "scrapy_extension-0.1.0/tests/test_venv_config.py",
    )
    for guard in guards:
        assert not [path for path in forbidden if not guard.search(path)]
        assert not [path for path in allowed if guard.search(path)]
