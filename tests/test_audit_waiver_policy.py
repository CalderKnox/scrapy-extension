"""Regression tests for the temporary dependency-audit waiver policy."""

from __future__ import annotations

import json
import re
import shutil
from datetime import UTC, date, datetime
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


def test_checked_in_waiver_matches_lock_and_fixture_while_current() -> None:
    # Use the same clock as the CI check so an expired checked-in waiver
    # fails the unit suite instead of staying hidden behind a pinned date.
    today = datetime.now(UTC).date()
    assert validate_waivers(_ROOT, today=today) == ["PYSEC-2017-83"]


def test_waiver_fails_on_expiry_date() -> None:
    with pytest.raises(WaiverPolicyError, match="expired on 2026-12-31"):
        validate_waivers(_ROOT, today=date(2026, 12, 31))


def test_waiver_fails_when_locked_package_leaves_justified_range(
    tmp_path: Path,
) -> None:
    checkout = _policy_checkout(tmp_path)
    lock_path = checkout / "uv.lock"
    original = lock_path.read_text(encoding="utf-8")
    # Even a post-release of the current lock needs a new review.
    mutated = re.sub(
        r'(name = "scrapy"\nversion = "[^"]+)(")',
        r"\g<1>.post1\g<2>",
        original,
        count=1,
    )
    assert mutated != original, "scrapy lock entry not found; mutation no-op"
    lock_path.write_text(mutated, encoding="utf-8")

    with pytest.raises(WaiverPolicyError, match="left waiver range"):
        validate_waivers(checkout, today=date(2026, 12, 25))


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
        validate_waivers(checkout, today=date(2026, 12, 25))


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
        r"\g<1>2.19.0\g<2>",
        original,
        count=1,
    )
    assert mutated != original, "scrapy lock entry not found; mutation no-op"
    lock_path.write_text(mutated, encoding="utf-8")

    with pytest.raises(WaiverPolicyError, match="documented affected range"):
        validate_waivers(checkout, today=date(2026, 12, 25))


def test_waiver_rejects_multiple_locked_versions_for_a_package(
    tmp_path: Path,
) -> None:
    checkout = _policy_checkout(tmp_path)
    lock_path = checkout / "uv.lock"
    lock_path.write_text(
        lock_path.read_text(encoding="utf-8")
        + '\n[[package]]\nname = "scrapy"\nversion = "2.19.0"\n',
        encoding="utf-8",
    )

    with pytest.raises(WaiverPolicyError, match="multiple locked versions"):
        validate_waivers(checkout, today=date(2026, 12, 25))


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

    assert validate_waivers(checkout, today=date(2026, 12, 25)) == ["PYSEC-2017-83"]


@pytest.mark.parametrize(
    ("old", "new"),
    [
        ('package = "scrapy"', "package = 1"),
        ("expires = 2026-12-31", "expires = 2026-12-31T00:00:00"),
        ('affected-range = ">=0.7,<2.20.0"', "affected-range = 1"),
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
        validate_waivers(checkout, today=date(2026, 12, 25))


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
        validate_waivers(checkout, today=date(2026, 12, 25))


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
            validate_waivers(checkout, today=date(2026, 12, 25))
    finally:
        outside.unlink(missing_ok=True)


def test_waiver_rejects_non_object_fixture(tmp_path: Path) -> None:
    checkout = _policy_checkout(tmp_path)
    fixture_path = checkout / ".github" / "audit-fixtures" / "PYSEC-2017-83.json"
    fixture_path.write_text("[]", encoding="utf-8")

    with pytest.raises(WaiverPolicyError, match="JSON object"):
        validate_waivers(checkout, today=date(2026, 12, 25))


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("report_source", "http://osv.dev/vulnerability/PYSEC-2017-83", "HTTPS URL"),
        ("first_patched_version", "not-a-version", "PEP 440 version"),
        ("reviewed_on", "2026-12-26", "future"),
        ("fix_versions", [1], "list of strings"),
    ],
)
def test_waiver_rejects_untrusted_fixture_evidence(
    tmp_path: Path, field: str, value: object, message: str
) -> None:
    checkout = _policy_checkout(tmp_path)
    fixture_path = checkout / ".github" / "audit-fixtures" / "PYSEC-2017-83.json"
    fixture = json.loads(fixture_path.read_text(encoding="utf-8"))
    fixture[field] = value
    fixture_path.write_text(json.dumps(fixture), encoding="utf-8")

    with pytest.raises(WaiverPolicyError, match=message):
        validate_waivers(checkout, today=date(2026, 12, 25))


def test_waiver_rejects_malformed_advisory_and_owner(tmp_path: Path) -> None:
    advisory_dir = tmp_path / "advisory"
    advisory_dir.mkdir()
    checkout = _policy_checkout(advisory_dir)
    _rewrite_waiver(
        checkout,
        'advisory = "PYSEC-2017-83"',
        'advisory = "not-an-advisory-id"',
    )
    with pytest.raises(WaiverPolicyError, match="uppercase identifier"):
        validate_waivers(checkout, today=date(2026, 12, 25))

    owner_dir = tmp_path / "owner"
    owner_dir.mkdir()
    owner_checkout = _policy_checkout(owner_dir)
    _rewrite_waiver(owner_checkout, 'owner = "@azwpayne"', 'owner = "@bad!owner"')
    with pytest.raises(WaiverPolicyError, match="accountable @owner"):
        validate_waivers(owner_checkout, today=date(2026, 12, 25))


def test_waiver_canonicalizes_package_name_for_lock_lookup(tmp_path: Path) -> None:
    checkout = _policy_checkout(tmp_path)
    _rewrite_waiver(checkout, 'package = "scrapy"', 'package = "Scrapy"')

    assert validate_waivers(checkout, today=date(2026, 12, 25)) == ["PYSEC-2017-83"]


def test_waiver_rejects_multiple_waivers(tmp_path: Path) -> None:
    checkout = _policy_checkout(tmp_path)
    fixture_path = checkout / ".github" / "audit-fixtures" / "PYSEC-2017-83.json"
    fixture = json.loads(fixture_path.read_text(encoding="utf-8"))
    fixture["advisory"] = "PYSEC-2017-84"
    fixture_path.with_name("PYSEC-2017-84.json").write_text(
        json.dumps(fixture), encoding="utf-8"
    )
    waiver_path = checkout / ".github" / "audit-waivers.toml"
    policy = waiver_path.read_text(encoding="utf-8")
    # Keep both entries valid even when the reviewed lock or its range changes.
    waiver = policy[policy.index("[[waivers]]") :]
    second = waiver.replace("PYSEC-2017-83", "PYSEC-2017-84")
    waiver_path.write_text(f"{policy}\n{second}", encoding="utf-8")

    with pytest.raises(WaiverPolicyError, match="exactly one waiver"):
        validate_waivers(checkout, today=date(2026, 12, 25))


def test_waiver_rejects_lock_package_missing_name(tmp_path: Path) -> None:
    checkout = _policy_checkout(tmp_path)
    (checkout / "uv.lock").write_text(
        'version = 1\n[[package]]\nversion = "1.0.0"\n',
        encoding="utf-8",
    )

    with pytest.raises(WaiverPolicyError, match="missing a name"):
        validate_waivers(checkout, today=date(2026, 12, 25))
