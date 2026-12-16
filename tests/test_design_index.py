"""Keep design records discoverable from their local index."""

import re
from pathlib import Path


def test_design_records_are_indexed():
    root = Path(__file__).resolve().parents[1] / "docs"
    for section in ("01-adrs", "02-design"):
        for index in (root / section).rglob("README.md"):
            links = set(re.findall(r"\]\(([^)#]+)", index.read_text(encoding="utf-8")))
            for path in index.parent.glob("*.md"):
                if path.name not in {"README.md", "_template.md"}:
                    assert path.name in links, path


def test_architecture_decision_records():
    root = Path(__file__).resolve().parents[1] / "docs" / "01-adrs"
    index = (root / "README.md").read_text(encoding="utf-8")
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
        assert re.findall(r"^## (Context|Decision|Consequences)$", body, re.M) == [
            "Context",
            "Decision",
            "Consequences",
        ], path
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
