"""Export baseline file sizes and preliminary claim triage for manual review."""

import csv
import re
import shutil
import subprocess
from pathlib import Path


def scope(path: str) -> str:
    if path.startswith(("docs/08-archive/insight/", "docs/08-archive/superpowers/")):
        return "planning"
    if "08-archive/" in path or path.startswith("audit/"):
        return "history"
    if path.startswith((".cursor/", ".agents/", ".claude/")) or Path(path).name in {
        "AGENTS.md",
        "SKILL.md",
        ".cursorrules",
        "CLAUDE.md",
    }:
        return "instructions"
    return "public"


def claims(text: str):
    kind = "description"
    start = 1
    for end, line in enumerate([*text.splitlines(), ""], 1):
        if not line.strip() or line.startswith(("#", "- ", "|", "* ")):
            if start < end:
                yield start, end - 1, kind
            start = end if line.strip() else end + 1
            kind = "description"
        if re.search(
            r"\b(must|shall|never|always|assert|tests?|verify|check|rejects?|fails?|pytest|ruff|enforce|raises?|validate|regression|invariant|preserve|do not|run)\b",
            line,
            re.I,
        ):
            kind = "enforceable"
        elif kind == "description" and re.search(
            r"\b(why|risk|prefer|recommend|trade.off|rationale|consider|decision|goal|scope|defer|may|could|choose|alternative|review|priority|intent)\b",
            line,
            re.I,
        ):
            kind = "judgment"


def main() -> None:
    git = shutil.which("git")
    if not git:
        raise SystemExit("git required")
    paths = subprocess.check_output([git, "ls-files", "-z"], text=True).split("\0")  # noqa: S603
    with Path("audit/current.csv").open("w", encoding="utf8") as stream:
        writer = csv.writer(stream, lineterminator="\n")
        writer.writerow(
            ["path", "bytes", "scope", "description", "enforceable", "judgment"]
        )
        for path in paths:
            if (
                not path.endswith((".md", ".mdc", ".rst", ".txt", ".cursorrules"))
                and "/skills/" not in path
            ):
                continue
            data = Path(path).read_bytes()
            ranges: dict[str, list[str]] = {
                "description": [],
                "enforceable": [],
                "judgment": [],
            }
            for first, last, kind in claims(data.decode()):
                ranges[kind].append(str(first) if first == last else f"{first}-{last}")
            writer.writerow(
                [
                    path,
                    len(data),
                    scope(path),
                    *(" ".join(group) for group in ranges.values()),
                ]
            )


if __name__ == "__main__":
    main()
