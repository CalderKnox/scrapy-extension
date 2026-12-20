"""Version-compatible reads of Scrapy ``Crawler`` late attributes.

scrapy >= 2.18 turned ``Crawler.stats`` / ``Crawler.request_fingerprinter`` /
``Crawler.engine`` / ``Crawler.extensions`` / ``Crawler.logformatter`` into
late attributes that raise :exc:`RuntimeError` when read before the crawl
starts; <= 2.17 returned ``None`` until then. Components that are legitimately
constructed before ``crawl()`` (e2e fixtures, ``from_crawler`` factory paths)
need the <= 2.17 semantics on every supported scrapy version.
"""

from __future__ import annotations

from inspect import getattr_static
from typing import Any

_LATE_ATTR_SENTINEL = "is not set yet"


def _attribute_is_declared(crawler: Any, name: str) -> bool:
    """Return whether ``name`` exists statically on ``crawler`` or its type.

    ``getattr`` raising ``AttributeError`` is only the historical "absent on
    an old/test-double crawler" signal when the attribute is not declared at
    all. A declared descriptor that raises ``AttributeError`` internally is a
    genuine failure and must propagate.
    """
    try:
        getattr_static(crawler, name)
    except AttributeError:
        return False
    except Exception:  # noqa: BLE001 - hostile introspection fails closed
        return True
    return True


def crawler_late_attr(crawler: Any, name: str) -> Any:
    """Read a Crawler late attribute, returning ``None`` when it is unset.

    A genuine failure inside the attribute itself (e.g. a configured
    ``REQUEST_FINGERPRINTER_CLASS`` whose property raises) still propagates:
    only scrapy's own attribute-specific "Crawler.<name> is not set yet"
    sentinel is normalized to ``None``. A plain ``AttributeError`` also
    normalizes to ``None`` only when the attribute is absent (test doubles
    without the attribute), matching the historical ``getattr(crawler, name,
    None)`` behavior on scrapy <= 2.17.
    """
    if crawler is None:
        return None
    try:
        return getattr(crawler, name)
    except AttributeError:
        if _attribute_is_declared(crawler, name):
            raise
        return None
    except RuntimeError as exc:
        try:
            message = str(exc)
        except Exception:  # noqa: BLE001 - preserve the original failure
            raise exc from None
        expected = (
            f"Crawler.{name} is not set yet"
            if type(name) is str
            else _LATE_ATTR_SENTINEL
        )
        if message != expected and not message.startswith(f"{expected}. "):
            raise
        return None
