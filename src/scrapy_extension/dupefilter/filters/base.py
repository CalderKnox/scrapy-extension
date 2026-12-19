"""Abstract membership-filter interface for pluggable dedup (subsystem ①).

Defines :class:`MembershipFilter` — the strategy interface that
:class:`~scrapy_extension.dupefilter.dupefilter.BackendDupeFilter` delegates
duplicate detection to. Concrete strategies live alongside this module
(``set_filter``, ``memory_filter``, ``bloom_filter``, ``cuckoo_filter``).
"""

from __future__ import annotations

__all__ = ["FilterFull", "MembershipFilter"]

from abc import ABC, abstractmethod

_TYPE_NAME_DESCRIPTOR = type.__dict__["__name__"]


def _safe_class_name(cls: object) -> str:
    """Return a class name without dispatching hostile metaclass hooks."""
    try:
        name = _TYPE_NAME_DESCRIPTOR.__get__(cls, type(cls))
    except BaseException:
        return "object"
    return name if type(name) is str else "object"


def _safe_type_name(value: object) -> str:
    """Return the type name of ``value`` without hostile metaclass dispatch."""
    try:
        value_type = type(value)
    except BaseException:
        return "object"
    return _safe_class_name(value_type)


class FilterFull(RuntimeError):
    """The membership filter is at capacity and cannot accept more items.

    Raised by bounded-capacity probabilistic filters (currently the cuckoo
    filter, when insertion exhausts its ``_MAX_KICKS`` budget). Callers that
    can degrade — e.g. :class:`~scrapy_extension.dupefilter.dupefilter.BackendDupeFilter`,
    which treats an overflow request as not-seen rather than crashing the
    crawl — catch this; others let it propagate.

    Lives on the abstract interface (not on a concrete filter) so the
    dupefilter layer catches ``FilterFull`` by type without importing concrete
    strategy classes — preserving layering and decoupling the catch from any
    particular filter's error-message wording.
    """


class MembershipFilter(ABC):
    """Strategy interface for duplicate detection.

    A membership filter answers "has this item been seen before?". The
    dupefilter calls :meth:`add` with a request fingerprint and treats a
    ``False`` return as "duplicate". Implementations are either exact
    (``set``, ``memory``) or probabilistic (``bloom``, ``cuckoo``).

    Probabilistic filters never produce false negatives but may produce
    false positives (an unseen item reported as already seen). Exactness
    and cross-worker sharing vary by implementation — see each strategy's
    docstring for its guarantees.

    The bundled in-process strategies serialize their state mutations, so a
    filter instance may be shared across threads. ``BackendDupeFilter`` also
    serializes calls to preserve this contract for custom filters.
    """

    @abstractmethod
    def add(self, item: bytes) -> bool:
        """Record an item, returning whether it was newly added.

        Args:
            item: The item to record (a request fingerprint as bytes).

        Returns:
            True if the item was not present before this call (newly added),
            False if it was already present (a duplicate). Probabilistic
            filters return False when their bits/fingerprint already match,
            which may be a false positive.
        """

    @abstractmethod
    def __contains__(self, item: bytes) -> bool:
        """Check membership without adding.

        Args:
            item: The item to check.

        Returns:
            True if the item is (probably) present.
        """

    @abstractmethod
    def __len__(self) -> int:
        """Return the (approximate) number of tracked items.

        Returns:
            Item count. Probabilistic filters return an estimate.
        """

    @abstractmethod
    def clear(self) -> None:
        """Remove all tracked items."""

    def open(self) -> None:  # noqa: B027
        """Lifecycle hook — prepare the filter for use. Default no-op.

        Concrete strategies override this when they need setup (e.g. a
        backend-backed probabilistic filter loading prior state). The default
        is intentionally an empty implementation, not abstract — silence
        B027 explicitly.
        """

    def close(self) -> None:  # noqa: B027
        """Lifecycle hook — release resources. Default no-op."""

    def remove(self, item: bytes) -> bool:
        """Remove an item when the strategy supports exact item identity.

        Removal is an optional capability, not a guarantee of the membership
        filter interface. Probabilistic strategies may reject it when a stored
        marker cannot distinguish the requested item from a false positive.

        Args:
            item: The item to remove.

        Returns:
            True if the item was present and removed, False if it was absent.

        Raises:
            NotImplementedError: If this strategy does not support safe removal.
        """
        del item
        raise NotImplementedError(
            f"{_safe_type_name(self)} does not support item removal"
        )
