"""Contracts for package-owned traceback frame detection."""

from __future__ import annotations

from pathlib import Path

from tests._package_frames import PACKAGE_ROOT, is_package_frame


def test_package_root_frames_are_detected() -> None:
    assert is_package_frame(str(PACKAGE_ROOT / "queue" / "queue.py"))
    assert is_package_frame(str(PACKAGE_ROOT / "__init__.py"))


def test_non_package_and_unresolvable_paths_are_rejected(tmp_path: Path) -> None:
    assert not is_package_frame(__file__)
    sibling = tmp_path / f"{PACKAGE_ROOT.name}_copy" / "queue.py"
    assert not is_package_frame(str(sibling))
    assert not is_package_frame("<string>")
    assert not is_package_frame("\x00")
