"""Factory selecting a storage strategy from a name (subsystem ③ Tier-2).

Mirrors :mod:`scrapy_extension.queue.strategies.factory`: maps a
:class:`StorageStrategyType` to a concrete :class:`StorageStrategy`. Used by
``BackendPipeline.from_settings`` so item-persistence semantics are chosen via
``SCRAPY_STORAGE_STRATEGY`` with no code change.
"""

from __future__ import annotations

__all__ = ["StorageStrategyType", "create_storage_strategy"]

from enum import Enum
from typing import Any, cast

from scrapy_extension.exceptions import ConfigurationError
from scrapy_extension.exceptions.base import _looks_sensitive_text
from scrapy_extension.storage.strategies.base import StorageStrategy
from scrapy_extension.storage.strategies.batched import (
    DEFAULT_BATCH_THRESHOLD,
    BatchedStorageStrategy,
)
from scrapy_extension.storage.strategies.passthrough import (
    PassthroughStorageStrategy,
)
from scrapy_extension.utils._config import (
    _clean_error_boundary,
    parse_float_setting,
    parse_int_setting,
)


def _safe_storage_strategy_value_repr(value: object) -> str:
    """Render a rejected lookup value without invoking hostile methods."""
    if type(value) is str:
        if len(value) > 128 or _looks_sensitive_text(value):
            return "<redacted>"
        return repr(value)
    if type(value) is int:
        try:
            rendered = str(value)
        except ValueError:
            return "<large integer>"
        return rendered if len(rendered) <= 128 else "<large integer>"
    if type(value) in (bool, float, type(None)):
        return repr(value)
    return "<redacted>"


def _invalid_storage_strategy_message(cls: Any, value: object) -> str:
    valid = ", ".join(repr(member.value) for member in cls)
    return (
        f"{_safe_storage_strategy_value_repr(value)} is not a valid {cls.__name__}. "
        f"Valid: {valid}."
    )


class StorageStrategyType(str, Enum):
    """Selectable storage strategies.

    Attributes:
        PASSTHROUGH: Default — delegates to StorageBackend unchanged (byte-identical
            to the pre-strategy BackendPipeline behavior).
        BATCHED: Buffers items and flushes in bulk at a threshold / on close.
    """

    PASSTHROUGH = "passthrough"
    BATCHED = "batched"

    @classmethod
    def _missing_(cls, value: object) -> StorageStrategyType:
        raise ValueError(_invalid_storage_strategy_message(cls, value))


def _safe_storage_strategy_type_new(cls: Any, value: object) -> StorageStrategyType:
    """Resolve exact value lookups without CPython Enum's ``value!r`` path."""
    if type(value) is cls:
        return cast(StorageStrategyType, value)
    if type(value) is str:
        member = cls._value2member_map_.get(value)
        if member is not None:
            return cast(StorageStrategyType, member)
    raise ValueError(_invalid_storage_strategy_message(cls, value))


StorageStrategyType.__new__ = _safe_storage_strategy_type_new  # type: ignore[method-assign]


@_clean_error_boundary
def create_storage_strategy(name: str, **opts: Any) -> StorageStrategy:
    """Build the storage strategy for ``name``.

    Args:
        name: Case-sensitive strategy name (``"passthrough"`` or ``"batched"``).
        **opts: Strategy-specific options. ``BatchedStorageStrategy`` accepts
            ``threshold`` (int, default 100), ``max_pending`` (int default 200),
            ``max_buffer_age_s`` (positive float or ``None``, default ``None``),
            and ``monitor`` (``Monitor`` or ``None``); passthrough accepts none.

    Returns:
        A concrete StorageStrategy instance.

    Raises:
        ConfigurationError: If ``name`` is not a known storage strategy or a
            supplied option has an invalid type or bound.
    """
    if type(name) is not str:
        raise ConfigurationError(
            f"Unknown storage strategy: {_safe_storage_strategy_value_repr(name)}. "
            f"Valid: {', '.join(repr(m.value) for m in StorageStrategyType)}.",
            setting_name="storage_strategy",
            setting_value=None,
        )
    try:
        strategy_type = StorageStrategyType(name)
    except ValueError:
        msg = (
            f"Unknown storage strategy: {_safe_storage_strategy_value_repr(name)}. "
            f"Valid: {', '.join(repr(m.value) for m in StorageStrategyType)}."
        )
        raise ConfigurationError(
            msg, setting_name="storage_strategy", setting_value=name
        ) from None

    if strategy_type is StorageStrategyType.PASSTHROUGH:
        return PassthroughStorageStrategy()
    if strategy_type is StorageStrategyType.BATCHED:
        # R25-C: validate via parse_int_setting so a float threshold (e.g. 50.9) is
        # rejected with ConfigurationError instead of silently truncating to 50
        # (which subverted BatchedStorageStrategy.__init__'s R21-D strict-int guard)
        # and bad types raise the codebase-standard ConfigurationError instead of a
        # bare TypeError/ValueError.
        threshold = parse_int_setting(
            opts.get("threshold", DEFAULT_BATCH_THRESHOLD), "threshold", minimum=1
        )
        # Risk 2: thread max_buffer_age_s + monitor through to the strategy so
        # the crash-before-flush loss window can be bounded from settings.
        kwargs: dict[str, Any] = {"threshold": threshold}
        max_pending = opts.get("max_pending")
        if max_pending is not None:
            kwargs["max_pending"] = parse_int_setting(
                max_pending,
                "max_pending",
                minimum=threshold,
            )
        max_buffer_age_s = opts.get("max_buffer_age_s")
        if max_buffer_age_s is not None:
            kwargs["max_buffer_age_s"] = parse_float_setting(
                max_buffer_age_s,
                "max_buffer_age_s",
                minimum=0.0,
                minimum_exclusive=True,
            )
        monitor = opts.get("monitor")
        if monitor is not None:
            kwargs["monitor"] = monitor
        return BatchedStorageStrategy(**kwargs)
    raise ConfigurationError(  # pragma: no cover
        "Unknown storage strategy."
    )
