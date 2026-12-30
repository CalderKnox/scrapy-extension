"""Executable contracts for tracked-file and documentation hygiene."""

from __future__ import annotations

import re
import subprocess
from datetime import date
from pathlib import Path
from urllib.parse import unquote, urlsplit

import pytest

_ROOT = Path(__file__).resolve().parents[1]
_MARKDOWN_LINK = re.compile(r"!?\[[^\]]*\]\(([^)]+)\)")


def _require_git_checkout() -> None:
    """Skip source-distribution runs, which intentionally have no Git metadata."""
    if not (_ROOT / ".git").exists():
        pytest.skip("repository hygiene requires a Git checkout")


def _tracked_markdown() -> list[Path]:
    result = subprocess.run(
        ["git", "ls-files", "-z", "--", "*.md"],
        cwd=_ROOT,
        check=True,
        capture_output=True,
    )
    return [
        _ROOT / path.decode()
        for path in result.stdout.rstrip(b"\0").split(b"\0")
        if path
    ]


def test_no_tracked_file_is_ignored() -> None:
    _require_git_checkout()
    result = subprocess.run(
        ["git", "ls-files", "-ci", "--exclude-standard"],
        cwd=_ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    assert result.stdout == ""


def test_tracked_markdown_relative_links_resolve() -> None:
    _require_git_checkout()
    missing: list[str] = []

    for document in _tracked_markdown():
        for match in _MARKDOWN_LINK.finditer(document.read_text(encoding="utf-8")):
            raw_target = match.group(1).strip()
            if raw_target.startswith("<") and ">" in raw_target:
                raw_target = raw_target[1 : raw_target.index(">")]
            else:
                # Markdown permits an optional title after a whitespace separator.
                raw_target = raw_target.split(maxsplit=1)[0]

            target = urlsplit(unquote(raw_target))
            if target.netloc == "github.com" and (
                local := re.fullmatch(
                    r"/azwpayne/scrapy-extension/(?:blob|tree)/main/(.+)", target.path
                )
            ):
                destination = (_ROOT / local[1]).resolve()
            elif target.scheme or target.netloc or not target.path:
                continue
            else:
                destination = (document.parent / target.path).resolve()
            try:
                destination.relative_to(_ROOT)
            except ValueError:
                missing.append(
                    f"{document.relative_to(_ROOT)} -> {raw_target} (outside repo)"
                )
                continue
            if not destination.exists():
                missing.append(f"{document.relative_to(_ROOT)} -> {raw_target}")

    assert not missing, "unresolved tracked relative links:\n" + "\n".join(missing)


def _metadata_fields(document: Path) -> dict[str, str]:
    fields: dict[str, str] = {}
    lines = document.read_text(encoding="utf-8").splitlines()
    assert lines, document
    assert lines[0].startswith("# "), document
    for line in lines[1:]:
        if not line.strip() and not fields:
            continue
        match = re.fullmatch(r"- \*\*([^*]+):\*\* (.+)", line)
        if not match:
            break
        assert match[1] not in fields, (document, match[1])
        fields[match[1]] = match[2].strip()
    return fields


def test_active_docs_follow_their_section_metadata_contract() -> None:
    documents = [
        path
        for path in sorted((_ROOT / "docs").rglob("*.md"))
        if "08-archive" not in path.parts and path.name != "README.md"
    ]
    assert documents, "expected active documentation files"

    problems: list[str] = []
    for document in documents:
        relative = document.relative_to(_ROOT)
        fields = _metadata_fields(document)
        template = document.name == "_template.md"
        if relative.parts[1] == "00-rfcs":
            required = {"Status", "Author", "Created", "Deciders"}
            allowed_statuses = {
                "draft",
                "review",
                "accepted",
                "rejected",
                "implemented",
            }
        elif relative.parts[1] == "01-adrs":
            required = {"Status", "Date", "Deciders"}
            allowed_statuses = {"proposed", "accepted", "rejected"}
        else:
            required = {"Status", "Owner", "Last reviewed"}
            if relative.parts[1] == "03-api":
                required.add("Version")
            allowed_statuses = {"active", "draft", "proposed", "accepted"}
        if relative.parts[1] == "06-guides":
            required.add("Audience")
        missing = sorted(required - fields.keys())
        if missing:
            problems.append(f"{relative}: missing {', '.join(missing)}")
        status = fields.get("Status", "")
        superseded = relative.parts[1] == "01-adrs" and re.fullmatch(
            r"superseded by \[\d{4}\]\([^)]+\)", status
        )
        if status not in allowed_statuses and not superseded:
            problems.append(f"{relative}: invalid status {status!r}")
        if template:
            continue
        for key, value in fields.items():
            if not value or re.search(r"\{[^{}]+\}", value):
                problems.append(f"{relative}: incomplete {key}")
            if key in {"Last reviewed", "Created", "Date"}:
                try:
                    if date.fromisoformat(value).isoformat() != value:
                        raise ValueError
                except ValueError:
                    problems.append(f"{relative}: invalid {key} date")

    assert not problems, "documentation metadata violations:\n" + "\n".join(problems)
