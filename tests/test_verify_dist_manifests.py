"""Exercise the shared wheel/sdist manifest verifier."""

from __future__ import annotations

import io
import tarfile
import zipfile
from pathlib import Path

from tools.verify_dist_manifests import (
    REQUIRED_SDIST_ENTRIES,
    main,
    verify_directory,
    waiver_fixture_entries,
)

_WHEEL_BASE = (
    "scrapy_extension/__init__.py",
    "scrapy_extension/py.typed",
    "scrapy_extension-0.1.0.dist-info/METADATA",
    "scrapy_extension-0.1.0.dist-info/licenses/LICENSE",
)


def _write_wheel(path: Path, names: tuple[str, ...] = _WHEEL_BASE) -> None:
    with zipfile.ZipFile(path, "w") as archive:
        for name in names:
            archive.writestr(name, b"data")


def _write_sdist(
    path: Path,
    extra: tuple[str, ...] = (),
    omit: tuple[str, ...] = (),
) -> None:
    names = tuple(
        f"scrapy_extension-0.1.0/{name}"
        for name in (*REQUIRED_SDIST_ENTRIES, *waiver_fixture_entries())
        if name not in omit
    )
    with tarfile.open(path, "w:gz") as archive:
        for name in names + extra:
            data = b"data"
            info = tarfile.TarInfo(name)
            info.size = len(data)
            archive.addfile(info, io.BytesIO(data))


def _artifacts(tmp_path: Path) -> tuple[Path, Path]:
    wheel = tmp_path / "scrapy_extension-0.1.0-py3-none-any.whl"
    sdist = tmp_path / "scrapy_extension-0.1.0.tar.gz"
    _write_wheel(wheel)
    _write_sdist(sdist)
    return wheel, sdist


def test_valid_wheel_and_sdist_pass(tmp_path: Path, capsys) -> None:
    _artifacts(tmp_path)
    messages, failures = verify_directory(tmp_path)
    assert failures == []
    assert len(messages) == 1
    assert main([str(tmp_path)]) == 0
    assert "Verified manifests" in capsys.readouterr().out


def test_wheel_rejects_source_only_and_missing_entries(tmp_path: Path) -> None:
    wheel = tmp_path / "scrapy_extension-0.1.0-py3-none-any.whl"
    sdist = tmp_path / "scrapy_extension-0.1.0.tar.gz"
    _write_sdist(sdist)
    _write_wheel(
        wheel,
        (
            "scrapy_extension/__init__.py",
            "tests/test_leak.py",
            "tools/verify_dist_manifests.py",
        ),
    )
    messages, failures = verify_directory(tmp_path)
    assert messages == []
    assert any("source-only" in failure for failure in failures)
    assert any("py.typed" in failure for failure in failures)
    assert any("METADATA" in failure for failure in failures)
    assert main([str(tmp_path)]) == 1


def test_sdist_rejects_forbidden_and_missing_entries(tmp_path: Path) -> None:
    wheel = tmp_path / "scrapy_extension-0.1.0-py3-none-any.whl"
    sdist = tmp_path / "scrapy_extension-0.1.0.tar.gz"
    _write_wheel(wheel)
    with tarfile.open(sdist, "w:gz") as archive:
        data = b"x"
        info = tarfile.TarInfo("scrapy_extension-0.1.0/README.md")
        info.size = len(data)
        archive.addfile(info, io.BytesIO(data))
        bad_info = tarfile.TarInfo("scrapy_extension-0.1.0/.env.local")
        bad_info.size = len(data)
        archive.addfile(bad_info, io.BytesIO(data))

    messages, failures = verify_directory(tmp_path)
    assert messages == []
    assert any("Forbidden file" in failure for failure in failures)
    assert any("Missing required sdist entry" in failure for failure in failures)


def test_wrong_artifact_counts_and_unreadable_archives_fail(tmp_path: Path) -> None:
    messages, failures = verify_directory(tmp_path)
    assert messages == []
    assert len(failures) == 2

    (tmp_path / "scrapy_extension-0.1.0-py3-none-any.whl").write_bytes(b"not-a-zip")
    _write_sdist(tmp_path / "scrapy_extension-0.1.0.tar.gz")
    messages, failures = verify_directory(tmp_path)
    assert messages == []
    assert len(failures) == 1
    assert "cannot read wheel" in failures[0]


def test_wheel_rejects_unexpected_root_files_and_allowlist_escape(
    tmp_path: Path,
) -> None:
    wheel = tmp_path / "scrapy_extension-0.1.0-py3-none-any.whl"
    sdist = tmp_path / "scrapy_extension-0.1.0.tar.gz"
    _write_sdist(sdist)
    _write_wheel(
        wheel,
        (
            *_WHEEL_BASE,
            "README.md",
            "LICENSE",
            "sitecustomize.py",
            "evil.pth",
            "scrapy_extension/../escape.py",
        ),
    )

    messages, failures = verify_directory(tmp_path)
    assert messages == []
    assert any("README.md" in failure for failure in failures)
    assert any("sitecustomize.py" in failure for failure in failures)
    assert any("evil.pth" in failure for failure in failures)
    assert any("escape.py" in failure for failure in failures)


def test_archive_paths_must_be_canonical_and_match_the_build(tmp_path: Path) -> None:
    wheel, sdist = _artifacts(tmp_path)
    bad_paths = (
        "scrapy_extension/..",
        "scrapy_extension//lib",
        "scrapy_extension/a\\b",
    )
    other_metadata = "scrapy_extension-0.2.0.dist-info/METADATA"
    _write_wheel(wheel, (*_WHEEL_BASE, "scrapy_extension/", *bad_paths, other_metadata))
    _write_sdist(
        sdist,
        extra=("other/README.md", "scrapy_extension-0.1.0/./file"),
        omit=("README.md",),
    )

    messages, failures = verify_directory(tmp_path)
    assert messages == []
    for name in bad_paths:
        assert f"Unsafe archive path in {wheel.name}: {name}" in failures
    assert (
        f"Unsafe archive path in {sdist.name}: scrapy_extension-0.1.0/./file"
        in failures
    )
    assert f"Wheel contains unexpected entry: {other_metadata}" in failures
    assert "Unexpected sdist root: other/README.md" in failures
    assert "Missing required sdist entry: README.md" in failures
    assert len(failures) == 7


def test_wheel_and_sdist_must_be_the_same_version(tmp_path: Path) -> None:
    wheel, _ = _artifacts(tmp_path)
    wheel.rename(tmp_path / wheel.name.replace("0.1.0", "0.2.0"))
    messages, failures = verify_directory(tmp_path)
    assert not messages
    assert any("Mismatched distribution names" in error for error in failures)


def test_sdist_requires_shared_manifest_verifier(tmp_path: Path) -> None:
    wheel = tmp_path / "scrapy_extension-0.1.0-py3-none-any.whl"
    sdist = tmp_path / "scrapy_extension-0.1.0.tar.gz"
    _write_wheel(wheel)
    _write_sdist(sdist, omit=("tools/verify_dist_manifests.py",))

    messages, failures = verify_directory(tmp_path)
    assert messages == []
    assert any("tools/verify_dist_manifests.py" in failure for failure in failures)


def test_waiver_fixture_requirements_follow_the_policy(
    tmp_path: Path, monkeypatch
) -> None:
    _artifacts(tmp_path)
    monkeypatch.setattr("tools.verify_dist_manifests._REPO_ROOT", tmp_path)
    policy = tmp_path / ".github" / "audit-waivers.toml"
    policy.parent.mkdir()
    policy.write_text(
        "version = 1\n"
        "[[waivers]]\n"
        'advisory = "TEST-1"\n'
        'evidence-fixture = ".github/audit-fixtures/TEST.json"\n',
        encoding="utf-8",
    )
    assert waiver_fixture_entries(tmp_path) == (".github/audit-fixtures/TEST.json",)
    assert verify_directory(tmp_path) == (
        [],
        ["Missing required sdist entry: .github/audit-fixtures/TEST.json"],
    )

    policy.write_text("[[invalid", encoding="utf-8")
    assert "audit-waivers.toml" in verify_directory(tmp_path)[1][0]
    policy.unlink()
    assert waiver_fixture_entries(tmp_path) == ()
    assert "audit-waivers.toml" in verify_directory(tmp_path)[1][0]
