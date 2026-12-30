"""Keep active documents discoverable from their local index."""

import re
from pathlib import Path

import pytest


def test_active_documents_are_indexed():
    root = Path(__file__).resolve().parents[1] / "docs"
    for directory in [root, *sorted(root.rglob("*"))]:
        if not directory.is_dir() or "08-archive" in directory.parts:
            continue
        if any(part.startswith(".") for part in directory.relative_to(root).parts):
            continue
        index = directory / "README.md"
        links = set(re.findall(r"\]\(([^)#]+)", index.read_text(encoding="utf-8")))
        for path in directory.iterdir():
            if path.name.startswith(".") or path.name == "08-archive":
                continue
            if path.is_dir():
                assert links & {f"{path.name}/", f"{path.name}/README.md"}, path
            elif path.suffix == ".md" and path.name not in {
                "README.md",
                "_template.md",
            }:
                assert re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*\.md", path.name), path
                assert path.name in links, path


def test_architecture_decision_records():
    root = Path(__file__).resolve().parents[1] / "docs" / "01-adrs"
    if root.exists():
        _check_adrs(root)


def test_adr_status_drift(tmp_path: Path):
    record = tmp_path / "0001-example.md"
    record.write_text(
        "- **Status:** accepted\n## Context\n## Decision\n## Consequences\n",
        encoding="utf-8",
    )
    index = tmp_path / "README.md"
    row = "| [0001](0001-example.md) | Example | accepted |"
    index.write_text(row, encoding="utf-8")
    _check_adrs(tmp_path)
    index.write_text(row.replace("accepted", "proposed"), encoding="utf-8")
    with pytest.raises(AssertionError):
        _check_adrs(tmp_path)


def _check_adrs(root: Path):
    index = (root / "README.md").read_text(encoding="utf-8")
    sections = ["Context", "Decision", "Consequences"]
    records = {}
    replacements = {}
    for path in root.glob("*.md"):
        if path.name in {"README.md", "_template.md"}:
            continue
        match = re.fullmatch(r"(\d{4})-[a-z0-9]+(?:-[a-z0-9]+)*\.md", path.name)
        assert match, path
        number = match[1]
        assert number not in records, path
        records[number] = path.name
        body = path.read_text(encoding="utf-8")
        assert (
            re.findall(r"^## (Context|Decision|Consequences)$", body, re.M) == sections
        ), path
        statuses = re.findall(r"^- \*\*Status:\*\* (.+)$", body, re.M)
        assert len(statuses) == 1, path
        status = statuses[0].lower()
        if status.startswith("superseded"):
            link = re.fullmatch(r"superseded by \[(\d{4})\]\(([^)]+)\)", status)
            assert link, path
            replacements[number] = (link[1], link[2])
            status = "superseded"
        assert status in {"proposed", "accepted", "rejected", "superseded"}, path
        rows = [
            line for line in index.splitlines() if f"[{number}]({path.name})" in line
        ]
        assert len(rows) == 1, path
        assert rows[0].strip().rstrip("|").split("|")[-1].strip().lower() == status, (
            path
        )
    for source, (target, filename) in replacements.items():
        assert records.get(target) == filename, source
        seen = {source}
        while target in replacements:
            assert target not in seen, source
            seen.add(target)
            target = replacements[target][0]


def test_rfc_numbers_and_index_match_records():
    root = Path(__file__).resolve().parents[1] / "docs" / "00-rfcs"
    _check_rfc_index(root)


def _check_rfc_index(root: Path) -> None:
    index = (root / "README.md").read_text(encoding="utf-8")
    rows = re.findall(
        r"^\|\s*\[(\d{4})\]\(([^)]+)\)\s*\|[^|]+\|\s*([^|]+?)\s*\|$", index, re.M
    )
    records = sorted(
        p for p in root.glob("*.md") if p.name not in {"README.md", "_template.md"}
    )
    expected = []
    for i, path in enumerate(records, 1):
        number = f"{i:04d}"
        assert re.fullmatch(rf"{number}-[a-z0-9]+(?:-[a-z0-9]+)*\.md", path.name), path
        status = re.findall(
            r"^- \*\*Status:\*\* (.+)$", path.read_text(encoding="utf-8"), re.M
        )
        assert len(status) == 1, path
        expected.append((number, path.name, status[0]))
    assert sorted(rows) == expected


@pytest.mark.parametrize("change", ["gap", "duplicate", "stale", "unlisted"])
def test_rfc_index_detects_drift(tmp_path: Path, change: str) -> None:
    index = tmp_path / "README.md"
    record = tmp_path / "0001-admission.md"
    record.write_text("# Admission\n\n- **Status:** draft\n", encoding="utf-8")
    row = "| [0001](0001-admission.md) | Admission | draft |\n"
    index.write_text(row, encoding="utf-8")
    _check_rfc_index(tmp_path)
    if change == "gap":
        record.rename(tmp_path / "0002-admission.md")
        index.write_text(row.replace("0001", "0002"), encoding="utf-8")
    elif change == "duplicate":
        index.write_text(row * 2, encoding="utf-8")
    elif change == "stale":
        index.write_text(row.replace("draft", "accepted"), encoding="utf-8")
    else:
        index.write_text("", encoding="utf-8")
    with pytest.raises(AssertionError):
        _check_rfc_index(tmp_path)
