"""Validate the bounded dependency-audit waiver before CI applies it."""

from __future__ import annotations

import json
import re
import sys
import tomllib
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from packaging.specifiers import SpecifierSet
from packaging.utils import canonicalize_name
from packaging.version import Version

# Advisory identifiers from OSV/PyPA/GitHub/CVE feeds: an uppercase namespace
# followed by at least one hyphen-separated alphanumeric segment.
_ADVISORY_ID_PATTERN = re.compile(r"^[A-Z][A-Z0-9]*(?:-[A-Za-z0-9]+)+$")
# GitHub-style @owner handle; reject punctuation, spaces, and bare "@".
_OWNER_PATTERN = re.compile(r"^@[A-Za-z0-9][A-Za-z0-9-]*$")


class WaiverPolicyError(ValueError):
    """The audit waiver is stale, incomplete, or inconsistent with the lock."""


def _validate_fixture_evidence(
    advisory: str,
    fixture: dict[str, Any],
    *,
    affected: SpecifierSet,
    today: date,
) -> None:
    """Validate provenance metadata retained with a checked-in audit fixture."""
    report_source = fixture.get("report_source")
    parsed_source = urlparse(report_source) if isinstance(report_source, str) else None
    if (
        parsed_source is None
        or parsed_source.scheme != "https"
        or not parsed_source.netloc
    ):
        raise WaiverPolicyError(
            f"{advisory} fixture report_source must be an HTTPS URL"
        )

    first_patched = fixture.get("first_patched_version")
    if not isinstance(first_patched, str):
        raise WaiverPolicyError(
            f"{advisory} fixture first_patched_version must be a PEP 440 version"
        )
    try:
        patched_version = Version(first_patched)
    except ValueError as error:
        raise WaiverPolicyError(
            f"{advisory} fixture first_patched_version is not a valid PEP 440 version"
        ) from error
    if patched_version in affected:
        raise WaiverPolicyError(
            f"{advisory} fixture first_patched_version is in the affected range"
        )

    reviewed_on = fixture.get("reviewed_on")
    if not isinstance(reviewed_on, str):
        raise WaiverPolicyError(f"{advisory} fixture reviewed_on must be an ISO date")
    try:
        reviewed_date = date.fromisoformat(reviewed_on)
    except ValueError as error:
        raise WaiverPolicyError(
            f"{advisory} fixture reviewed_on is not an ISO date"
        ) from error
    if reviewed_date > today:
        raise WaiverPolicyError(
            f"{advisory} fixture reviewed_on cannot be in the future"
        )

    fix_versions = fixture.get("fix_versions")
    if not isinstance(fix_versions, list) or any(
        not isinstance(version, str) for version in fix_versions
    ):
        raise WaiverPolicyError(
            f"{advisory} fixture fix_versions must be a list of strings"
        )


def _read_toml(path: Path) -> dict[str, Any]:
    with path.open("rb") as stream:
        return tomllib.load(stream)


def _locked_versions(lock_path: Path) -> dict[str, set[str]]:
    lock = _read_toml(lock_path)
    versions: dict[str, set[str]] = {}
    for package in lock["package"]:
        if not isinstance(package, dict):
            raise WaiverPolicyError("uv.lock package entries must be tables")
        if "version" not in package:
            continue
        if "name" not in package:
            raise WaiverPolicyError("uv.lock package entry is missing a name")
        name = package["name"]
        version = package["version"]
        if not isinstance(name, str) or not isinstance(version, str):
            raise WaiverPolicyError("uv.lock package name and version must be strings")
        versions.setdefault(canonicalize_name(name), set()).add(version)
    return versions


def validate_waivers(root: Path, *, today: date) -> list[str]:
    """Return approved advisory IDs after validating policy, lock, and fixture."""
    policy = _read_toml(root / ".github" / "audit-waivers.toml")
    if type(policy.get("version")) is not int or policy["version"] != 1:
        raise WaiverPolicyError("unsupported audit-waiver policy version")

    waivers = policy.get("waivers")
    if not isinstance(waivers, list) or not waivers:
        raise WaiverPolicyError("at least one documented waiver is required")

    locked_versions = _locked_versions(root / "uv.lock")
    root_resolved = root.resolve()
    fixtures_root = (root / ".github" / "audit-fixtures").resolve()
    if not fixtures_root.is_relative_to(root_resolved):
        raise WaiverPolicyError(
            "audit-fixtures directory must stay inside the repository root"
        )
    approved: list[str] = []
    for waiver in waivers:
        if not isinstance(waiver, dict):
            raise WaiverPolicyError("each waiver must be a TOML table")
        required = {
            "advisory",
            "package",
            "affected-range",
            "waived-lock-range",
            "rationale",
            "owner",
            "expires",
            "evidence-fixture",
        }
        missing = required - waiver.keys()
        if missing:
            raise WaiverPolicyError(f"waiver is missing fields: {sorted(missing)}")

        advisory = waiver["advisory"]
        package = waiver["package"]
        owner = waiver["owner"]
        rationale = waiver["rationale"]
        expires = waiver["expires"]
        evidence_fixture = waiver["evidence-fixture"]
        if not isinstance(advisory, str) or not advisory.strip():
            raise WaiverPolicyError("waiver advisory must be non-empty")
        advisory = advisory.strip()
        if any(character.isspace() for character in advisory):
            raise WaiverPolicyError(
                f"{advisory!r} advisory must not contain whitespace"
            )
        if _ADVISORY_ID_PATTERN.fullmatch(advisory) is None:
            raise WaiverPolicyError(
                f"{advisory!r} advisory must be an uppercase identifier such as "
                "PYSEC-2017-83 or GHSA-xxxx-xxxx-xxxx"
            )
        if advisory in approved:
            raise WaiverPolicyError(f"duplicate waiver for {advisory}")
        if not isinstance(package, str) or not package.strip():
            raise WaiverPolicyError(f"{advisory} package must be a non-empty string")
        package = package.strip().lower()
        if any(character.isspace() for character in package):
            raise WaiverPolicyError(f"{advisory} package must not contain whitespace")
        package = canonicalize_name(package)
        if not isinstance(owner, str) or _OWNER_PATTERN.fullmatch(owner) is None:
            raise WaiverPolicyError(f"{advisory} must have an accountable @owner")
        if not isinstance(rationale, str) or len(rationale.strip()) < 40:
            raise WaiverPolicyError(f"{advisory} rationale is not substantive")
        if type(expires) is not date:
            raise WaiverPolicyError(f"{advisory} expiry must be a TOML date")
        if today >= expires:
            raise WaiverPolicyError(
                f"{advisory} expired on {expires.isoformat()}; remove it or renew "
                "with fresh evidence in a new atomic commit"
            )
        for field in ("affected-range", "waived-lock-range"):
            if not isinstance(waiver[field], str) or not waiver[field].strip():
                raise WaiverPolicyError(
                    f"{advisory} {field} must be a non-empty string"
                )
        if not isinstance(evidence_fixture, str) or not evidence_fixture.strip():
            raise WaiverPolicyError(
                f"{advisory} evidence-fixture must be a non-empty string"
            )

        locked_candidates = locked_versions.get(package)
        if not locked_candidates:
            raise WaiverPolicyError(f"{package} is absent from uv.lock")
        if len(locked_candidates) != 1:
            raise WaiverPolicyError(
                f"{package} has multiple locked versions "
                f"({', '.join(sorted(locked_candidates))})"
            )
        locked = next(iter(locked_candidates))
        try:
            locked_version = Version(locked)
        except ValueError as error:
            raise WaiverPolicyError(
                f"{package} locked version {locked!r} is not a valid PEP 440 version"
            ) from error
        try:
            affected = SpecifierSet(waiver["affected-range"])
        except ValueError as error:
            raise WaiverPolicyError(
                f"{advisory} affected-range is not a valid version specifier"
            ) from error
        if not affected:
            raise WaiverPolicyError(f"{advisory} affected-range must not be empty")
        try:
            waived_lock = SpecifierSet(waiver["waived-lock-range"])
        except ValueError as error:
            raise WaiverPolicyError(
                f"{advisory} waived-lock-range is not a valid version specifier"
            ) from error
        if not waived_lock:
            raise WaiverPolicyError(f"{advisory} waived-lock-range must not be empty")
        if locked_version in affected:
            raise WaiverPolicyError(
                f"locked {package} {locked} is in the documented affected range"
            )
        if locked_version not in waived_lock:
            raise WaiverPolicyError(
                f"locked {package} {locked} left waiver range {waived_lock}"
            )

        fixture_path = (root / evidence_fixture).resolve()
        if not fixture_path.is_relative_to(fixtures_root):
            raise WaiverPolicyError(
                f"{advisory} evidence-fixture must stay inside .github/audit-fixtures"
            )
        try:
            fixture = json.loads(fixture_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, ValueError) as error:
            raise WaiverPolicyError(
                f"{advisory} locked fixture is unreadable or invalid JSON: {error}"
            ) from error
        if not isinstance(fixture, dict):
            raise WaiverPolicyError(f"{advisory} locked fixture must be a JSON object")
        _validate_fixture_evidence(
            advisory,
            fixture,
            affected=affected,
            today=today,
        )
        expected = {
            "advisory": advisory,
            "package": package,
            "reported_version": locked,
            "affected_range": waiver["affected-range"],
            "captured_for_lock": "uv.lock",
        }
        mismatches = {
            key: (fixture.get(key), value)
            for key, value in expected.items()
            if fixture.get(key) != value
        }
        if mismatches:
            raise WaiverPolicyError(
                f"{advisory} locked fixture does not match policy/lock: {mismatches}"
            )
        approved.append(advisory)

    if len(approved) != 1:
        raise WaiverPolicyError("CI supports exactly one waiver")
    return approved


def main() -> int:
    root = Path(__file__).resolve().parents[1]
    try:
        approved = validate_waivers(root, today=datetime.now(UTC).date())
    except (AttributeError, KeyError, OSError, TypeError, ValueError) as error:
        print(f"audit waiver policy failed: {error}", file=sys.stderr)
        return 1

    print(approved[0])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
