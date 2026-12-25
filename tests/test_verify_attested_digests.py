"""Exercise the attested-digest verifier used by both provenance jobs."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from tools.verify_attested_digests import (
    attested_digests,
    main,
    read_checksums,
    verify_directory,
)


def _write_checksums(directory: Path, entries: dict[str, str]) -> None:
    lines = [f"{digest}  {name}" for name, digest in entries.items()]
    (directory / "SHA256SUMS").write_text("\n".join(lines) + "\n", encoding="utf-8")


def _write_attestation(directory: Path, name: str, payload: object) -> None:
    (directory / f"attestation-{name}.json").write_text(
        json.dumps(payload), encoding="utf-8"
    )


def test_matching_nested_attestations_pass(tmp_path: Path, capsys) -> None:
    _write_checksums(
        tmp_path,
        {"artifact.whl": "a" * 64, "artifact.tar.gz": "b" * 64},
    )
    _write_attestation(
        tmp_path,
        "artifact.whl",
        {"statement": [{"subject": {"digest": {"sha256": "A" * 64}}}]},
    )
    _write_attestation(
        tmp_path,
        "artifact.tar.gz",
        {"nested": {"list": [{"digest": {"sha256": "b" * 64}}]}},
    )

    messages, failures = verify_directory(tmp_path)
    assert len(messages) == 2
    assert failures == []
    assert main([str(tmp_path)]) == 0
    captured = capsys.readouterr()
    assert "artifact.whl: attested digest" in captured.out
    assert captured.err == ""


def test_missing_or_mismatched_attestation_fails(tmp_path: Path, capsys) -> None:
    _write_checksums(
        tmp_path,
        {"artifact.whl": "a" * 64, "artifact.tar.gz": "b" * 64},
    )
    _write_attestation(
        tmp_path,
        "artifact.whl",
        {"subject": {"digest": {"sha256": "c" * 64}}},
    )

    messages, failures = verify_directory(tmp_path)
    assert messages == []
    assert len(failures) == 2
    assert any("do not match" in failure for failure in failures)
    assert any("unreadable attestation" in failure for failure in failures)
    assert main([str(tmp_path)]) == 1
    captured = capsys.readouterr()
    assert "do not match" in captured.err
    assert "unreadable attestation" in captured.err


def test_starred_filenames_and_uppercase_digests_normalize(tmp_path: Path) -> None:
    path = tmp_path / "SHA256SUMS"
    path.write_text(f"{'A' * 64}  *artifact.whl\n", encoding="utf-8")
    assert read_checksums(path) == {"artifact.whl": "a" * 64}
    assert attested_digests({"digest": {"sha256": "A" * 64}}) == {"a" * 64}


@pytest.mark.parametrize(
    "line",
    [
        "not-a-digest  artifact.whl",
        f"{'a' * 63}  artifact.whl",
        f"{'a' * 64}  ../artifact.whl",
        f"{'a' * 64}  artifact/other.whl",
        f"{'a' * 64}  artifact\\other.whl",
        f"{'a' * 64}  artifact.whl\n{'b' * 64}  artifact.whl",
    ],
)
def test_checksums_reject_malformed_digest_names_and_duplicates(
    tmp_path: Path, line: str
) -> None:
    path = tmp_path / "SHA256SUMS"
    path.write_text(line + "\n", encoding="utf-8")

    with pytest.raises(ValueError):
        read_checksums(path)


def test_malformed_checksums_and_payload_are_reported_without_traceback(
    tmp_path: Path, capsys
) -> None:
    (tmp_path / "SHA256SUMS").write_text("not-a-checksum-line\n", encoding="utf-8")
    messages, failures = verify_directory(tmp_path)
    assert messages == []
    assert len(failures) == 1
    assert "expected '<digest> <filename>'" in failures[0]

    (tmp_path / "SHA256SUMS").write_text(
        f"{'a' * 64}  artifact.whl\n", encoding="utf-8"
    )
    (tmp_path / "attestation-artifact.whl.json").write_text("{", encoding="utf-8")
    messages, failures = verify_directory(tmp_path)
    assert messages == []
    assert len(failures) == 1
    assert "unreadable attestation" in failures[0]
    assert "Traceback" not in capsys.readouterr().err


def test_cli_defaults_to_current_directory(tmp_path: Path, monkeypatch) -> None:
    _write_checksums(tmp_path, {"artifact.whl": "a" * 64})
    _write_attestation(
        tmp_path,
        "artifact.whl",
        {"digest": {"sha256": "a" * 64}},
    )
    monkeypatch.chdir(tmp_path)
    assert main([]) == 0
