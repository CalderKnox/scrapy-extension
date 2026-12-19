"""Identify traceback frames owned by the installed ``scrapy_extension`` package."""

from __future__ import annotations

import importlib
from pathlib import Path

PACKAGE_ROOT = (
    Path(importlib.import_module("scrapy_extension").__file__).resolve().parent
)


def is_package_frame(filename: str) -> bool:
    """Return whether ``filename`` resolves inside the package tree."""
    try:
        candidate = Path(filename).resolve()
    except (OSError, RuntimeError, ValueError):
        return False
    try:
        candidate.relative_to(PACKAGE_ROOT)
    except ValueError:
        return False
    return True
