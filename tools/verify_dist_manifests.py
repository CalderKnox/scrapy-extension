"""Verify wheel and source-distribution manifests before attestation."""

from __future__ import annotations

import argparse
import re
import sys
import tarfile
import tomllib
import zipfile
from pathlib import Path

FORBIDDEN_PATTERN = r"""(^|/)(\.claude(-flow)?/|\.codegraph/|\.cursor/|\.omc/|\.sisyphus/|\.swarm/|\.coverage($|\.)|\.benchmarks/|\.cache/|\.env[^/]*|\.hypothesis/|\.mypy_cache/|\.nox/|\.packaging-canary|\.pyre/|\.pytest_cache/|\.pytype/|\.ruff_cache/|\.scrapy/|\.secrets/|\.tox/|\.venv[^/]*/|__pycache__/|credentials/|env/|ENV/|generated-canary|htmlcov/|reports/|secrets/|venv/|build/|dist/|wheels/|parts/|sdist/|downloads/|eggs/|\.eggs/|lib64/|var/|__pypackages__/|\.ipynb_checkpoints/|\.pybuilder/|instance/|\.webassets-cache/|cover/|\.history/|\.idea/|\.vscode/|aidlc/|\.aidlc/)|(^|/)[^/]*\.egg-info(/|$)|(^|/)docs/_build/|coverage\.(json|xml)$|\.(db|log|sqlite|sqlite3)(-|$)|\.(pem|key|crt|cer|p12|pfx|jks|keystore)$|\.(mcp\.json|DS_Store|rvf|rvf\.lock)$|(^|/)local[_-]settings\.|(^|/)docs/(08-archive|superpowers)/|\.(pyc|pyo|pyd|so)$|(^|/)MANIFEST(\.in)?$|\.(egg|spec|manifest|mo|pot|cover|stackdump|lnk)$|(^|/)pip-(log|delete-this-directory)\.txt$|(^|/)(\.gstack|ruvector\.db)$|(^|/)([Tt]humbs\.db(:encryptable)?|ehthumbs(_vista)?\.db|[Dd]esktop\.ini)$|(^|/)(\.fuse_hidden|\.Trash-|\.nfs)"""
WHEEL_REJECTION_PATTERN = r"""(^|/)(tests|examples|docs|tools|\.github|src|conftest\.py|uv\.lock|pyproject\.toml)(/|$)"""
_REPO_ROOT = Path(__file__).resolve().parents[1]


def waiver_fixture_entries(repo_root: Path | None = None) -> tuple[str, ...]:
    """Return evidence-fixture paths declared by the checked-in waiver policy."""
    policy_path = (repo_root or _REPO_ROOT) / ".github" / "audit-waivers.toml"
    try:
        with policy_path.open("rb") as stream:
            policy = tomllib.load(stream)
    except (OSError, ValueError):
        return ()
    waivers = policy.get("waivers")
    if not isinstance(waivers, list):
        return ()
    fixtures: list[str] = []
    for waiver in waivers:
        if not isinstance(waiver, dict):
            return ()
        fixture = waiver.get("evidence-fixture")
        if not isinstance(fixture, str) or not fixture.strip():
            return ()
        fixtures.append(fixture)
    return tuple(dict.fromkeys(fixtures))


REQUIRED_SDIST_ENTRIES = (
    "LICENSE",
    "README.md",
    "pyproject.toml",
    "conftest.py",
    "uv.lock",
    ".github/audit-waivers.toml",
    ".github/workflows/ci.yml",
    ".github/workflows/codeql.yml",
    ".github/workflows/release.yml",
    "docs/README.md",
    "examples/README.md",
    "examples/scrapy.cfg",
    "tests/conftest.py",
    "tests/test_packaging_contract.py",
    "tools/check_audit_waiver.py",
    "tools/evaluate_ci_evidence.py",
    "tools/verify_attested_digests.py",
    "tools/verify_dist_manifests.py",
    "src/scrapy_extension/__init__.py",
    "src/scrapy_extension/py.typed",
)
REQUIRED_WHEEL_ENTRIES = ("scrapy_extension/__init__.py", "scrapy_extension/py.typed")


def archive_names(path: Path) -> list[str]:
    """Return archive member names for a wheel or gzipped source archive."""
    if path.suffix == ".whl":
        with zipfile.ZipFile(path) as archive:
            return archive.namelist()
    with tarfile.open(path, "r:gz") as archive:
        return archive.getnames()


def _unsafe_path(name: str) -> bool:
    # A single trailing slash marks a directory; all other components are literal.
    return "\\" in name or any(
        part in {"", ".", ".."} for part in name.removesuffix("/").split("/")
    )


def verify_directory(directory: Path) -> tuple[list[str], list[str]]:
    """Return success messages and failure diagnostics for one artifact dir."""
    messages: list[str] = []
    failures: list[str] = []
    wheels = sorted(directory.glob("*.whl"))
    sdists = sorted(directory.glob("*.tar.gz"))
    if len(wheels) != 1:
        failures.append(f"expected exactly one wheel in {directory}, got {len(wheels)}")
    if len(sdists) != 1:
        failures.append(f"expected exactly one sdist in {directory}, got {len(sdists)}")
    if failures:
        return messages, failures

    wheel, sdist = wheels[0], sdists[0]
    try:
        wheel_names = archive_names(wheel)
    except (OSError, RuntimeError, zipfile.BadZipFile) as error:
        return messages, [f"cannot read wheel {wheel.name}: {error}"]
    try:
        sdist_names = archive_names(sdist)
    except (OSError, tarfile.TarError) as error:
        return messages, [f"cannot read sdist {sdist.name}: {error}"]

    forbidden = re.compile(FORBIDDEN_PATTERN, re.IGNORECASE)
    for label, names in ((wheel.name, wheel_names), (sdist.name, sdist_names)):
        for name in names:
            if forbidden.search(name):
                failures.append(f"Forbidden file in {label}: {name}")
            if _unsafe_path(name):
                failures.append(f"Unsafe archive path in {label}: {name}")

    # Bind both manifests to one distribution before checking individual files.
    root = sdist.name.removesuffix(".tar.gz")
    if not re.fullmatch(r"scrapy_extension-[^-]+", root) or not wheel.name.startswith(
        f"{root}-"
    ):
        failures.append(f"Mismatched distribution names: {wheel.name}, {sdist.name}")
    for name in sdist_names:
        if name != root and not name.startswith(f"{root}/"):
            failures.append(f"Unexpected sdist root: {name}")
    fixtures = waiver_fixture_entries()
    if not fixtures:
        failures.append(
            "Cannot determine evidence fixtures from .github/audit-waivers.toml"
        )
    sdist_set = set(sdist_names)
    for required in (*REQUIRED_SDIST_ENTRIES, *fixtures):
        if f"{root}/{required}" not in sdist_set:
            failures.append(f"Missing required sdist entry: {required}")

    wheel_set = set(wheel_names)
    for required in REQUIRED_WHEEL_ENTRIES:
        if required not in wheel_set:
            failures.append(f"Missing required wheel entry: {required}")
    metadata = f"{root}.dist-info/"
    if f"{metadata}METADATA" not in wheel_set:
        failures.append("Missing wheel METADATA entry")
    if f"{metadata}licenses/LICENSE" not in wheel_set:
        failures.append("Missing wheel license entry")

    wheel_guard = re.compile(WHEEL_REJECTION_PATTERN)
    for name in wheel_names:
        if wheel_guard.search(name):
            failures.append(f"Wheel contains source-only file: {name}")
        elif not name.startswith(("scrapy_extension/", metadata)):
            failures.append(f"Wheel contains unexpected entry: {name}")

    if not failures:
        messages.append(f"Verified manifests for {wheel.name} and {sdist.name}")
    return messages, failures


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "directory",
        type=Path,
        nargs="?",
        default=Path("dist"),
        help="directory containing one wheel and one sdist",
    )
    args = parser.parse_args(argv)
    messages, failures = verify_directory(args.directory)
    for message in messages:
        print(message)
    for failure in failures:
        print(failure, file=sys.stderr)
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
