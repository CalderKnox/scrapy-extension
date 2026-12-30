"""Run from the repository root with the locked test environment."""

import csv
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
git = shutil.which("git")
tar = shutil.which("tar")
if not git or not tar:
    raise SystemExit("git and tar required")
archive = subprocess.check_output([git, "archive", "5b0f251"])  # noqa: S603
with (HERE / "scores.csv").open(encoding="utf8") as stream:
    rows = list(csv.DictReader(stream))
for line in (HERE / "diffs.jsonl").read_text().splitlines():
    candidate = json.loads(line)
    row = rows[candidate["id"]]
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        subprocess.run([tar, "xf", "-"], input=archive, cwd=root, check=True)  # noqa: S603
        for path in root.rglob("*.md"):
            if row["arm"] == "C" or (
                row["arm"] == "B"
                and not path.relative_to(root)
                .as_posix()
                .startswith(("docs/01-", "docs/02-"))
            ):
                path.unlink()
        subprocess.run(  # noqa: S603
            [git, "apply", "--whitespace=nowarn", "-"],
            cwd=root,
            input=candidate["patch"].encode(),
            check=True,
        )
        env = dict(os.environ, PYTHONPATH=str(root / "src"))
        output = subprocess.check_output(  # noqa: S603
            [sys.executable, HERE / "probe.py"], cwd=root, env=env
        )
        results = json.loads(output)
        if any(int(row[k]) != v for k, v in results.items()):
            raise ValueError(row)
        print(row["id"], results, flush=True)
        subprocess.run(  # noqa: S603
            [
                sys.executable,
                "-m",
                "pytest",
                "-q",
                *root.glob("tests/test_composite*.py"),
            ],
            cwd=root,
            env=env,
            check=True,
        )
