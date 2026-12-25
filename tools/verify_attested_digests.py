"""Verify provenance attestation digests against a SHA256SUMS file."""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

_SHA256_PATTERN = re.compile(r"^[0-9a-fA-F]{64}$")


def read_checksums(path: Path) -> dict[str, str]:
    """Return ``filename -> lowercase sha256`` from a sha256sum-format file."""
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeError) as error:
        raise ValueError(f"{path}: {error}") from error
    checksums: dict[str, str] = {}
    for number, line in enumerate(lines, 1):
        parts = line.split()
        if len(parts) != 2:
            raise ValueError(f"{path}:{number}: expected '<digest> <filename>'")
        digest, raw_name = parts
        if _SHA256_PATTERN.fullmatch(digest) is None:
            raise ValueError(
                f"{path}:{number}: digest must be exactly 64 hexadecimal characters"
            )
        name = raw_name[1:] if raw_name.startswith("*") else raw_name
        if not name or name in {".", ".."} or "/" in name or "\\" in name:
            raise ValueError(
                f"{path}:{number}: filename must be a single relative basename"
            )
        if name in checksums:
            raise ValueError(f"{path}:{number}: duplicate filename {name!r}")
        checksums[name] = digest.lower()
    if not checksums:
        raise ValueError(f"{path}: no checksum entries")
    return checksums


def attested_digests(payload: object) -> set[str]:
    """Collect every subject sha256 the verified statements carry."""
    found: set[str] = set()
    pending = [payload]
    while pending:
        node = pending.pop()
        if isinstance(node, dict):
            digest = node.get("digest")
            if isinstance(digest, dict):
                sha256 = digest.get("sha256")
                if isinstance(sha256, str):
                    found.add(sha256.lower())
            pending.extend(node.values())
        elif isinstance(node, list):
            pending.extend(node)
    return found


def verify_directory(directory: Path) -> tuple[list[str], list[str]]:
    """Return human-readable match messages and failure diagnostics."""
    messages: list[str] = []
    failures: list[str] = []
    try:
        checksums = read_checksums(directory / "SHA256SUMS")
    except ValueError as error:
        return messages, [str(error)]

    for name, expected in sorted(checksums.items()):
        attestation_path = directory / f"attestation-{name}.json"
        try:
            payload = json.loads(attestation_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, ValueError) as error:
            failures.append(f"{name}: unreadable attestation payload: {error}")
            continue
        attested = attested_digests(payload)
        if expected not in attested:
            failures.append(
                f"{name}: attested digests {sorted(attested)} do not match "
                f"the SHA256SUMS digest {expected}"
            )
            continue
        messages.append(f"{name}: attested digest {expected} matches SHA256SUMS")

    return messages, failures


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "directory",
        type=Path,
        nargs="?",
        default=Path("."),
        help="directory containing SHA256SUMS and attestation-*.json files",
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
