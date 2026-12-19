"""Stable project/spider identities used by durable component keys."""

from __future__ import annotations

import re
from typing import Any

from scrapy_extension.utils._config import _clean_error_boundary

DEFAULT_PROJECT_NAME = "default"
DEFAULT_QUEUE_KEY_TEMPLATE = "scheduler-queue:{project}:{spider}"
DEFAULT_DUPEFILTER_KEY_TEMPLATE = "dupefilter:{project}:{spider}"
_IDENTITY_PLACEHOLDER = re.compile(r"\{(project|spider)\}")


def project_name_from_settings(settings: Any) -> str:
    """Return the configured Scrapy project identity.

    ``BOT_NAME`` is Scrapy's canonical project identifier.  A small stable
    fallback keeps programmatic component construction deterministic when no
    crawler settings are attached.
    """
    try:
        value = settings.get("BOT_NAME")
    except Exception:  # noqa: BLE001 - caller-supplied settings are untrusted
        value = None
    # Only exact built-in strings may reach ``strip``: a str subclass can
    # override protocol methods and is treated like any other invalid input.
    if type(value) is str:
        stripped = value.strip()
        if stripped:
            return stripped
    return DEFAULT_PROJECT_NAME


def project_name_from_spider(spider: Any) -> str:
    """Resolve a spider's project identity without requiring a crawler."""
    try:
        crawler = getattr(spider, "crawler", None)
        settings = getattr(crawler, "settings", None) if crawler is not None else None
    except Exception:  # noqa: BLE001 - spider/crawler metadata is untrusted
        return DEFAULT_PROJECT_NAME
    return project_name_from_settings(settings)


@_clean_error_boundary
def resolve_identity_template(
    template: str,
    *,
    spider_name: str | None = None,
    project_name: str | None = None,
) -> str:
    """Substitute known identity placeholders in a backend key template.

    Identity templates delimit fields with ``:`` (``scheduler-queue:{project}:
    {spider}``), so a substituted field value that itself contains ``:``
    composes the same physical key as a different (project, spider) pair —
    silently sharing one queue or dupefilter across spiders. A value carrying
    ``:`` is therefore rejected with ``ValueError`` when its placeholder is
    substituted; a literal key without placeholders never embeds the values
    and remains the explicit escape hatch for names that must carry colons.
    """
    if type(template) is not str:
        raise ValueError("Identity template must be a string.")
    for field, value, placeholder in (
        ("project", project_name, "{project}"),
        ("spider", spider_name, "{spider}"),
    ):
        if value is None:
            continue
        if type(value) is not str:
            raise ValueError(f"Identity field {field!r} must be a string.")
        if placeholder in template and ":" in value:
            raise ValueError(
                f"Identity field {field!r} must not contain ':' — ':' is the "
                "delimiter of identity key templates, and a value carrying it "
                "would make distinct (project, spider) pairs collide on one "
                "backend key."
            )
    resolved = _IDENTITY_PLACEHOLDER.sub(
        lambda match: _identity_placeholder_value(
            match.group(1),
            project_name=project_name,
            spider_name=spider_name,
            original=match.group(0),
        ),
        template,
    )
    return resolved


def _identity_placeholder_value(
    field: str,
    *,
    project_name: str | None,
    spider_name: str | None,
    original: str,
) -> str:
    """Return one substitution without rescanning inserted field values."""
    value = project_name if field == "project" else spider_name
    return original if value is None else value


__all__ = [
    "DEFAULT_DUPEFILTER_KEY_TEMPLATE",
    "DEFAULT_PROJECT_NAME",
    "DEFAULT_QUEUE_KEY_TEMPLATE",
    "project_name_from_settings",
    "project_name_from_spider",
    "resolve_identity_template",
]
