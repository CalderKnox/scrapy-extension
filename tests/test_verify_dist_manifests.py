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


def _write_sdist(path: Path, extra: tuple[str, ...] = ()) -> None:
    names = tuple(f"scrapy_extension-0.1.0/{name}" for name in REQUIRED_SDIST_ENTRIES)
    with tarfile.open(path, "w:gz") as archive:
        for name in names + tuple(f"scrapy_extension-0.1.0/{item}" for item in extra):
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
