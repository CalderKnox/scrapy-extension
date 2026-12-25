"""Helpers for classifying optional-dependency import failures."""

from __future__ import annotations


def _optional_dependency_install_hint(extra: str) -> str:
    """Return an actionable install hint for the project's distribution policy.

    The project is not published to PyPI, so a bare ``pip install
    scrapy-extension[extra]`` command would direct users to the wrong package
    index. Keep both supported installation paths in one helper so lazy imports
    and eager backend guards cannot drift.
    """
    return (
        f"Install with: pip install -e '.[{extra}]' from a source checkout, or "
        f"pip install './scrapy_extension-<version>-py3-none-any.whl[{extra}]' "
        "from a downloaded GitHub Release wheel. This project is not published "
        "to PyPI."
    )


def _is_missing_optional_dependency(exc: ImportError, dependency: str) -> bool:
    """Return whether ``exc`` says that ``dependency`` itself is missing.

    Exact built-in types are required so hostile exception subclasses, instance
    attribute overrides, or ``__class__`` spoofing cannot dispatch into user
    code while an import failure is being classified. Anything unusual fails
    closed (``False``), preserving the original ``ImportError``.
    """
    if (
        type(exc) is not ModuleNotFoundError
        or type(dependency) is not str
        or not dependency
    ):
        return False
    missing_name = exc.name
    if type(missing_name) is not str or not missing_name:
        return False
    return missing_name == dependency or missing_name.startswith(f"{dependency}.")
