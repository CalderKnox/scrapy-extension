"""Verify wheel and source-distribution manifests before attestation."""

from __future__ import annotations

import argparse
import re
import sys
import tarfile
import zipfile
from pathlib import Path

FORBIDDEN_PATTERN = r"""(^|/)(\.claude(-flow)?/|\.codegraph/|\.cursor/|\.omc/|\.sisyphus/|\.swarm/|\.coverage($|\.)|\.benchmarks/|\.cache/|\.env[^/]*|\.hypothesis/|\.mypy_cache/|\.nox/|\.packaging-canary|\.pyre/|\.pytest_cache/|\.pytype/|\.ruff_cache/|\.scrapy/|\.secrets/|\.tox/|\.venv[^/]*/|__pycache__/|credentials/|env/|ENV/|generated-canary|htmlcov/|reports/|secrets/|venv/|build/|dist/|wheels/|parts/|sdist/|downloads/|eggs/|\.eggs/|lib64/|var/|__pypackages__/|\.ipynb_checkpoints/|\.pybuilder/|instance/|\.webassets-cache/|cover/|\.history/|\.idea/|\.vscode/|aidlc/|\.aidlc/)|(^|/)[^/]*\.egg-info(/|$)|(^|/)docs/_build/|coverage\.(json|xml)$|\.(db|log|sqlite|sqlite3)(-|$)|\.(pem|key|crt|cer|p12|pfx|jks|keystore)$|\.(mcp\.json|DS_Store|rvf|rvf\.lock)$|(^|/)local[_-]settings\.|(^|/)docs/(08-archive|superpowers)/|\.(pyc|pyo|pyd|so)$|(^|/)MANIFEST(\.in)?$|\.(egg|spec|manifest|mo|pot|cover|stackdump|lnk)$|(^|/)pip-(log|delete-this-directory)\.txt$|(^|/)(\.gstack|ruvector\.db)$|(^|/)([Tt]humbs\.db(:encryptable)?|ehthumbs(_vista)?\.db|[Dd]esktop\.ini)$|(^|/)(\.fuse_hidden|\.Trash-|\.nfs)"""
WHEEL_REJECTION_PATTERN = r"""(^|/)(tests|examples|docs|tools|\.github|src|conftest\.py|uv\.lock|pyproject\.toml)(/|$)"""

REQUIRED_SDIST_ENTRIES = (
    "LICENSE",
    "README.md",
    "pyproject.toml",
    "conftest.py",
    "uv.lock",
    ".github/audit-waivers.toml",
    ".github/audit-fixtures/PYSEC-2017-83.json",
    ".github/workflows/ci.yml",
    ".github/workflows/codeql.yml",
    ".github/workflows/release.yml",
    "examples/README.md",
    "examples/scrapy.cfg",
    "tests/test_packaging_contract.py",
    "tools/check_audit_waiver.py",
    "tools/evaluate_ci_evidence.py",
    "tools/verify_attested_digests.py",
)
REQUIRED_WHEEL_ENTRIES = ("scrapy_extension/py.typed",)
WHEEL_METADATA_PATTERN = re.compile(r"^scrapy_extension-[^/]+\.dist-info/METADATA$")
WHEEL_LICENSE_PATTERN = re.compile(
    r"^scrapy_extension-[^/]+\.dist-info/licenses/LICENSE$"
)


def archive_names(path: Path) -> list[str]:
    """Return archive member names for a wheel or gzipped source archive."""
    if path.suffix == ".whl":
        with zipfile.ZipFile(path) as archive:
            return archive.namelist()
    with tarfile.open(path, "r:gz") as archive:
        return archive.getnames()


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
        bad = [name for name in names if forbidden.search(name)]
        if bad:
            failures.extend(f"Forbidden file in {label}: {name}" for name in bad)

    stripped = [re.sub(r"^[^/]*/", "", name) for name in sdist_names]
    stripped_set = set(stripped)
    for required in REQUIRED_SDIST_ENTRIES:
        if required not in stripped_set:
            failures.append(f"Missing required sdist entry: {required}")

    wheel_set = set(wheel_names)
    for required in REQUIRED_WHEEL_ENTRIES:
        if required not in wheel_set:
            failures.append(f"Missing required wheel entry: {required}")
    if not any(WHEEL_METADATA_PATTERN.fullmatch(name) for name in wheel_names):
        failures.append("Missing wheel METADATA entry")
    if not any(WHEEL_LICENSE_PATTERN.fullmatch(name) for name in wheel_names):
        failures.append("Missing wheel license entry")

    wheel_guard = re.compile(WHEEL_REJECTION_PATTERN)
    bad_wheel = [name for name in wheel_names if wheel_guard.search(name)]
    if bad_wheel:
        failures.extend(
            f"Wheel contains source-only file: {name}" for name in bad_wheel
        )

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
