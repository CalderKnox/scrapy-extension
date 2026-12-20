"""Factory selecting a membership-filter strategy from settings (subsystem ①).

Maps a :class:`DedupeStrategy` (plus strategy-specific options) to a concrete
:class:`MembershipFilter`. Used by ``BackendDupeFilter.from_settings`` so the
dedup backend is chosen via ``SCRAPY_DEDUP_STRATEGY`` with no code change.
"""

from __future__ import annotations

__all__ = ["DedupeStrategy", "build_membership_filter"]

import logging
from enum import Enum
from threading import Lock
from typing import TYPE_CHECKING, Any, cast

from scrapy_extension.dupefilter.filters.base import (
    MembershipFilter,
    _format_int_value,
    _safe_class_name,
    _safe_type_name,
)
from scrapy_extension.dupefilter.filters.bloom_filter import (
    DEFAULT_BLOOM_CAPACITY,
    DEFAULT_BLOOM_ERROR_RATE,
    BloomMembershipFilter,
)
from scrapy_extension.dupefilter.filters.cuckoo_filter import (
    DEFAULT_CUCKOO_CAPACITY,
    DEFAULT_CUCKOO_ERROR_RATE,
    CuckooMembershipFilter,
)
from scrapy_extension.dupefilter.filters.memory_filter import (
    DEFAULT_MEMORY_MAXSIZE,
    MemoryMembershipFilter,
)
from scrapy_extension.dupefilter.filters.set_filter import SetMembershipFilter
from scrapy_extension.exceptions import ConfigurationError
from scrapy_extension.exceptions.base import _looks_sensitive_text

if TYPE_CHECKING:
    from scrapy_extension.backends.connectors import ConnectionManager

logger = logging.getLogger(__name__)

# Module-level cache so the warning fires once per process per strategy even
# when many dupefilters are constructed (multi-spider process). Tests reset
# this to verify the warn-once contract from a clean slate.
_warned: set[DedupeStrategy] = set()
# Serialize the warn-once test-and-set; never hold this lock while logging.
_warned_lock = Lock()


def _safe_strategy_value_repr(value: object) -> str:
    """Render a rejected lookup value without invoking hostile methods."""
    value_type = type(value)
    if value_type is str:
        text = cast(str, value)
        if len(text) > 128 or _looks_sensitive_text(text):
            return "<redacted>"
        return repr(text)
    if value_type is int:
        return _format_int_value(cast(int, value))
    if value_type is bool or value_type is float or value_type is type(None):
        return repr(value)
    return "<redacted>"


def _invalid_dedupe_strategy_message(cls: Any, value: object) -> str:
    """Build the stable invalid-value diagnostic for DedupeStrategy lookups."""
    valid = ", ".join(repr(member.value) for member in cls)
    return (
        f"{_safe_strategy_value_repr(value)} is not a valid "
        f"{_safe_class_name(cls)}. Valid: {valid}."
    )


class DedupeStrategy(str, Enum):
    """Selectable dedup strategies.

    Attributes:
        SET: Exact, cross-worker, backend-backed (default).
        MEMORY: Exact, in-process, optional LRU cap.
        BLOOM: Probabilistic, in-process, no item removal.
        CUCKOO: Probabilistic, in-process, no item removal; clear only.
    """

    SET = "set"
    MEMORY = "memory"
    BLOOM = "bloom"
    CUCKOO = "cuckoo"

    @classmethod
    def _missing_(cls, value: object) -> DedupeStrategy:
        message = _invalid_dedupe_strategy_message(cls, value)
        value = None
        raise ValueError(message)


def _safe_dedupe_strategy_new(cls: Any, value: object) -> DedupeStrategy:
    """Resolve exact value lookups without CPython Enum's ``value!r`` path.

    ``Enum.__new__`` formats the rejected value with ``repr`` even after
    ``_missing_`` raises, so a caller-defined object could execute code or
    raise an unrelated exception through ``__repr__`` before the redacted
    ``ValueError`` is published.
    """
    if type(value) is cls:
        return cast(DedupeStrategy, value)
    if type(value) is str:
        member = cls._value2member_map_.get(value)
        if member is not None:
            return cast(DedupeStrategy, member)
    message = _invalid_dedupe_strategy_message(cls, value)
    value = None
    raise ValueError(message)


DedupeStrategy.__new__ = _safe_dedupe_strategy_new  # type: ignore[method-assign]


# Per-process strategies whose state is invisible to other workers. The library
# markets itself as distributed, so selecting one of these silently degrades the
# cross-worker dedup contract. The factory warns once per process per strategy
# (idempotent) to surface the limitation at selection time — class docstrings
# alone were not enough (INSIGHTS-2026-06-25 Theme C).
_PER_PROCESS_STRATEGIES: frozenset[DedupeStrategy] = frozenset(
    {DedupeStrategy.MEMORY, DedupeStrategy.BLOOM, DedupeStrategy.CUCKOO}
)


def _warn_per_process_scope(strategy: DedupeStrategy) -> None:
    """Emit a one-time per-process warning when ``strategy`` is per-process.

    Bloom / cuckoo / memory filters live in-process: cross-worker duplicates
    pass silently. Operators assuming distributed dedup need a loud signal at
    selection time. Idempotent via the module-level ``_warned`` set so a
    multi-spider process does not spam the log.

    Args:
        strategy: The selected dedup strategy.
    """
    if strategy not in _PER_PROCESS_STRATEGIES:
        return
    with _warned_lock:
        if strategy in _warned:
            return
        _warned.add(strategy)
    # This is an advisory after the warn-once state transition. A broken log
    # handler must not prevent a valid filter from being constructed.
    try:
        logger.warning(
            "Dedup strategy %r is per-process — its state is not shared across "
            "workers, so cross-worker duplicate requests will pass undetected. "
            "For cross-worker dedup, use the default 'set' strategy (or a "
            "MemoryMembershipFilter backed by a shared backend).",
            strategy.value,
        )
    except BaseException:
        pass


def build_membership_filter(
    strategy: DedupeStrategy,
    connection_manager: ConnectionManager | None,
    *,
    key: str = "dupefilter",
    memory_maxsize: int | None = DEFAULT_MEMORY_MAXSIZE,
    bloom_capacity: int = DEFAULT_BLOOM_CAPACITY,
    bloom_error_rate: float = DEFAULT_BLOOM_ERROR_RATE,
    cuckoo_capacity: int = DEFAULT_CUCKOO_CAPACITY,
    cuckoo_error_rate: float = DEFAULT_CUCKOO_ERROR_RATE,
    strict: bool = False,
) -> MembershipFilter:
    """Build the membership filter for ``strategy``.

    Args:
        strategy: Which dedup strategy to instantiate.
        connection_manager: Connection manager used by the ``set`` strategy.
            May be ``None`` for in-process strategies.
        key: Backend set name for the ``set`` strategy.
        memory_maxsize: LRU cap for the ``memory`` strategy. Defaults to
            :data:`DEFAULT_MEMORY_MAXSIZE`; explicit ``None`` opts out.
        bloom_capacity: Expected item count for the ``bloom`` strategy.
        bloom_error_rate: Target false-positive rate for ``bloom``.
        cuckoo_capacity: Expected item count for the ``cuckoo`` strategy.
        cuckoo_error_rate: Target false-positive rate for ``cuckoo``.
        strict: Risk 3 — fail-loud at factory time when a per-process strategy
            (``memory``/``bloom``/``cuckoo``) is selected. Per-process filters
            lose ALL state on crash and cannot prevent cross-worker duplicates
            in a distributed fleet. The default (``False``) preserves the
            warn-once behavior; ``True`` (set via ``SCRAPY_DEDUP_STRICT=1``)
            upgrades the warning to a :class:`ConfigurationError` so a
            multi-worker misconfig is caught at startup. No effect on the
            ``set`` strategy (distributed-exact).

    Returns:
        A concrete MembershipFilter instance.

    Raises:
        ConfigurationError: If ``strategy`` is not a known DedupeStrategy, if
            ``strict`` is True and ``strategy`` is per-process, or if the
            ``set`` strategy is selected without a connection manager.
        TypeError: If ``strict`` is not a bool.
    """
    if type(strategy) is not DedupeStrategy:
        strategy_message = _safe_strategy_value_repr(strategy)
        strategy = None  # type: ignore[assignment]
        raise ConfigurationError(f"Unknown dedup strategy: {strategy_message}")
    if type(strict) is not bool:
        type_name = _safe_type_name(strict)
        del strict
        raise TypeError(f"strict must be a bool, got {type_name}")
    if strict and strategy in _PER_PROCESS_STRATEGIES:
        raise ConfigurationError(
            f"Dedup strategy {strategy.value!r} is per-process — its state is not "
            f"shared across workers, so cross-worker duplicate requests will pass "
            f"undetected in a distributed fleet. SCRAPY_DEDUP_STRICT=1 rejects "
            f"this at config time. For cross-worker dedup use "
            f"SCRAPY_DEDUP_STRATEGY=set (distributed-exact).",
            setting_name="SCRAPY_DEDUP_STRATEGY",
            setting_value=strategy.value,
        )
    if strategy is DedupeStrategy.SET:
        if connection_manager is None:
            raise ConfigurationError(
                "Dedup strategy 'set' requires a ConnectionManager for backend access.",
                setting_name="SCRAPY_DEDUP_STRATEGY",
                setting_value=strategy.value,
            )
        result: MembershipFilter = SetMembershipFilter(connection_manager, key)
    elif strategy is DedupeStrategy.MEMORY:
        result = MemoryMembershipFilter(maxsize=memory_maxsize)
    elif strategy is DedupeStrategy.BLOOM:
        result = BloomMembershipFilter(
            capacity=bloom_capacity, error_rate=bloom_error_rate
        )
    elif strategy is DedupeStrategy.CUCKOO:
        result = CuckooMembershipFilter(
            capacity=cuckoo_capacity, error_rate=cuckoo_error_rate
        )
    else:  # pragma: no cover - exact DedupeStrategy validation above
        raise ConfigurationError(
            f"Unknown dedup strategy: {_safe_strategy_value_repr(strategy)}"
        )
    _warn_per_process_scope(strategy)
    return result
