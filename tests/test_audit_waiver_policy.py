"""Regression tests for the temporary dependency-audit waiver policy."""

from __future__ import annotations

import re
import shutil
from datetime import date
from pathlib import Path

import pytest
from tools.check_audit_waiver import WaiverPolicyError, validate_waivers

_ROOT = Path(__file__).resolve().parents[1]


def _policy_checkout(tmp_path: Path) -> Path:
    (tmp_path / ".github").mkdir()
    shutil.copy2(_ROOT / "uv.lock", tmp_path / "uv.lock")
    shutil.copy2(
        _ROOT / ".github" / "audit-waivers.toml",
        tmp_path / ".github" / "audit-waivers.toml",
    )
    shutil.copytree(
        _ROOT / ".github" / "audit-fixtures",
        tmp_path / ".github" / "audit-fixtures",
    )
    return tmp_path


def test_checked_in_waiver_matches_lock_and_fixture_before_expiry() -> None:
    assert validate_waivers(_ROOT, today=date(2026, 12, 30)) == ["PYSEC-2017-83"]


def test_waiver_fails_on_expiry_date() -> None:
    with pytest.raises(WaiverPolicyError, match="expired on 2026-12-31"):
        validate_waivers(_ROOT, today=date(2026, 12, 31))


def test_waiver_fails_when_locked_package_leaves_justified_range(
    tmp_path: Path,
) -> None:
    checkout = _policy_checkout(tmp_path)
    lock_path = checkout / "uv.lock"
    original = lock_path.read_text(encoding="utf-8")
    # Mutation must track whatever version is currently locked so the
    # negative test keeps exercising the "left waiver range" branch across
    # routine lock updates instead of silently no-op'ing on a stale literal.
    mutated = re.sub(
        r'(name = "scrapy"\nversion = ")[^"]+(")',
        r"\g<1>3.0.0\g<2>",
        original,
        count=1,
    )
    assert mutated != original, "scrapy lock entry not found; mutation no-op"
    lock_path.write_text(mutated, encoding="utf-8")

    with pytest.raises(WaiverPolicyError, match="left waiver range"):
        validate_waivers(checkout, today=date(2026, 8, 18))


def test_waiver_fails_when_advisory_disappears_from_locked_fixture(
    tmp_path: Path,
) -> None:
    checkout = _policy_checkout(tmp_path)
    fixture_path = checkout / ".github" / "audit-fixtures" / "PYSEC-2017-83.json"
    fixture_path.write_text(
        fixture_path.read_text(encoding="utf-8").replace(
            '"advisory": "PYSEC-2017-83"',
            '"advisory": "REMOVED"',
        ),
        encoding="utf-8",
    )

    with pytest.raises(WaiverPolicyError, match="fixture does not match"):
        validate_waivers(checkout, today=date(2026, 8, 18))


def test_ci_applies_only_the_machine_checked_waiver() -> None:
    workflow = (_ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")

    assert "python tools/check_audit_waiver.py" in workflow
    assert 'uv audit --locked --ignore "$waiver_id"' in workflow
    assert "uv audit --locked --ignore PYSEC-2017-83" not in workflow


def _rewrite_waiver(checkout: Path, old: str, new: str) -> None:
    waiver_path = checkout / ".github" / "audit-waivers.toml"
    text = waiver_path.read_text(encoding="utf-8")
    assert old in text, f"waiver field not found: {old}"
    waiver_path.write_text(text.replace(old, new, 1), encoding="utf-8")


def test_waiver_fails_when_locked_package_enters_affected_range(
    tmp_path: Path,
) -> None:
    checkout = _policy_checkout(tmp_path)
    lock_path = checkout / "uv.lock"
    original = lock_path.read_text(encoding="utf-8")
    mutated = re.sub(
        r'(name = "scrapy"\nversion = ")[^"]+(")',
        r"\g<1>2.15.2\g<2>",
        original,
        count=1,
    )
    assert mutated != original, "scrapy lock entry not found; mutation no-op"
    lock_path.write_text(mutated, encoding="utf-8")

    with pytest.raises(WaiverPolicyError, match="documented affected range"):
        validate_waivers(checkout, today=date(2026, 8, 18))


def test_waiver_rejects_multiple_locked_versions_for_a_package(
    tmp_path: Path,
) -> None:
    checkout = _policy_checkout(tmp_path)
    lock_path = checkout / "uv.lock"
    lock_path.write_text(
        lock_path.read_text(encoding="utf-8")
        + '\n[[package]]\nname = "scrapy"\nversion = "2.20.0"\n',
        encoding="utf-8",
    )

    with pytest.raises(WaiverPolicyError, match="multiple locked versions"):
        validate_waivers(checkout, today=date(2026, 8, 18))


def test_waiver_allows_unrelated_package_with_multiple_locked_versions(
    tmp_path: Path,
) -> None:
    """uv.lock legitimately pins several versions of one unrelated package."""
    checkout = _policy_checkout(tmp_path)
    lock_path = checkout / "uv.lock"
    lock_path.write_text(
        lock_path.read_text(encoding="utf-8")
        + '\n[[package]]\nname = "multi-version-example"\nversion = "1.0.0"\n'
        + '\n[[package]]\nname = "multi-version-example"\nversion = "2.0.0"\n',
        encoding="utf-8",
    )

    assert validate_waivers(checkout, today=date(2026, 8, 18)) == ["PYSEC-2017-83"]


@pytest.mark.parametrize(
    ("old", "new"),
    [
        ('package = "scrapy"', "package = 1"),
        ("expires = 2026-12-31", "expires = 2026-12-31T00:00:00"),
        ('affected-range = ">=0.7,<=2.15.2"', "affected-range = 1"),
        (
            'evidence-fixture = ".github/audit-fixtures/PYSEC-2017-83.json"',
            "evidence-fixture = 1",
        ),
    ],
)
def test_waiver_rejects_malformed_field_types(
    tmp_path: Path,
    old: str,
    new: str,
) -> None:
    checkout = _policy_checkout(tmp_path)
    _rewrite_waiver(checkout, old, new)

    with pytest.raises(WaiverPolicyError):
        validate_waivers(checkout, today=date(2026, 8, 18))


def test_waiver_rejects_fixture_outside_audit_fixtures(tmp_path: Path) -> None:
    checkout = _policy_checkout(tmp_path)
    shutil.copy2(
        checkout / ".github" / "audit-fixtures" / "PYSEC-2017-83.json",
        checkout / "outside.json",
    )
    _rewrite_waiver(
        checkout,
        'evidence-fixture = ".github/audit-fixtures/PYSEC-2017-83.json"',
        'evidence-fixture = "outside.json"',
    )

    with pytest.raises(WaiverPolicyError, match="evidence-fixture must stay"):
        validate_waivers(checkout, today=date(2026, 8, 18))


def test_waiver_rejects_fixture_traversal_outside_repository(tmp_path: Path) -> None:
    checkout = _policy_checkout(tmp_path)
    outside = tmp_path.parent / f"{tmp_path.name}-outside.json"
    shutil.copy2(
        checkout / ".github" / "audit-fixtures" / "PYSEC-2017-83.json",
        outside,
    )
    try:
        _rewrite_waiver(
            checkout,
            'evidence-fixture = ".github/audit-fixtures/PYSEC-2017-83.json"',
            'evidence-fixture = "../' + outside.name + '"',
        )

        with pytest.raises(WaiverPolicyError, match="evidence-fixture must stay"):
            validate_waivers(checkout, today=date(2026, 8, 18))
    finally:
        outside.unlink(missing_ok=True)


def test_waiver_rejects_non_object_fixture(tmp_path: Path) -> None:
    checkout = _policy_checkout(tmp_path)
    fixture_path = checkout / ".github" / "audit-fixtures" / "PYSEC-2017-83.json"
    fixture_path.write_text("[]", encoding="utf-8")

    with pytest.raises(WaiverPolicyError, match="JSON object"):
        validate_waivers(checkout, today=date(2026, 8, 18))
