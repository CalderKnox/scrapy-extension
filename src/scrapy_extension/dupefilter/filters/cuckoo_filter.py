"""Stdlib Cuckoo-filter membership strategy (subsystem ①).

Probabilistic, in-process, and space-efficient. Successful inserts never
produce false negatives: fingerprints are only ever moved between their two
valid buckets during eviction, never dropped. Item-level deletion is
intentionally unsupported because distinct items can have indistinguishable
fingerprints. State is per-process, not shared across workers.
"""

from __future__ import annotations

__all__ = [
    "DEFAULT_CUCKOO_CAPACITY",
    "DEFAULT_CUCKOO_ERROR_RATE",
    "CuckooMembershipFilter",
]

import hashlib
import math
import random
from threading import RLock
from typing import NoReturn

from scrapy_extension.dupefilter.filters.base import (
    FilterFull,
    MembershipFilter,
    _format_int_value,
    _safe_type_name,
)

_SHA256_DIGEST_BYTES = hashlib.sha256().digest_size
_INDEX_DOMAIN = b"scrapy-extension:cuckoo-index:v1\x00"
# A process can host multiple spiders/filters. Bound the estimated bucket table
# plus configured-capacity fingerprint payload at 128 MiB so configuration
# mistakes fail before the bucket list can exhaust the process.
_MAX_FILTER_BYTES = 128 * 1024 * 1024
# Approximate CPython storage per bucket: outer-list pointer (8) plus a
# four-item list object (88). Each stored fingerprint adds a bytes header (33)
# plus its payload. These estimates are deliberately conservative.
_BUCKET_OVERHEAD_BYTES = 8 + 88
_FINGERPRINT_OVERHEAD_BYTES = 33
_TARGET_LOAD_NUMERATOR = 17
_TARGET_LOAD_DENOMINATOR = 20


#: Default expected item capacity used by the dedup factory/settings paths.
DEFAULT_CUCKOO_CAPACITY: int = 1_000_000
#: Default target false-positive rate used by the dedup factory/settings paths.
DEFAULT_CUCKOO_ERROR_RATE: float = 0.001


class _CuckooFingerprintSizeError(ValueError):
    """The requested false-positive rate exceeds the SHA-256 digest budget."""


class _CuckooAllocationError(ValueError):
    """The requested Cuckoo sizing exceeds the process-safe allocation budget."""


class CuckooMembershipFilter(MembershipFilter):
    """Pure-stdlib Cuckoo filter (Fan et al. 2014).

    Bucket array of ``m`` buckets (power of two), each holding up to
    ``b = 4`` fingerprints. An item maps to a fingerprint ``fp`` and a
    primary index ``i1``; its alternate index is ``i2 = i1 ^ hash(fp)``,
    so either bucket can be found from the other given ``fp``.

    Insertion places ``fp`` in a free slot of ``i1`` or ``i2``; if both are
    full it evicts a random occupant (a "kick") and re-inserts that
    occupant into its alternate bucket, bounded by ``_MAX_KICKS``. Because
    every placement lives in one of the fingerprint's two valid buckets,
    ``contains`` always finds a successfully inserted item. ``remove`` is
    fail-safe unsupported: an arbitrary item can false-positive against a
    resident fingerprint, so deleting that slot could create a false negative.

    Attributes:
        _num_buckets: Bucket count ``m`` (power of two).
        _fp_len: Fingerprint length in bytes.
        _buckets: ``list[list[bytes]]`` of length ``m``.
        _count: Number of distinct items recorded.
        _rng: Source of randomness for eviction slot selection.
    """

    _BUCKET_SIZE = 4
    _MAX_KICKS = 500
    _TARGET_LOAD = 0.85

    def __init__(self, *, capacity: int, error_rate: float) -> None:
        """Size the filter for a target capacity and false-positive rate.

        Args:
            capacity: Expected number of items (n).
            error_rate: Target false-positive probability at ``capacity`` items.

        Raises:
            TypeError: If capacity is not an integer or error_rate is not a float.
            ValueError: If capacity is not positive, error_rate is not finite and
                inside (0, 1), its fingerprint would exceed SHA-256's 32 bytes, or
                the estimated table exceeds the 128 MiB memory budget.
        """
        if type(capacity) is not int:
            type_name = _safe_type_name(capacity)
            del capacity
            raise TypeError(f"capacity must be a positive integer, got {type_name}")
        if capacity <= 0:
            rendered = _format_int_value(capacity)
            del capacity
            raise ValueError(f"capacity must be a positive integer, got {rendered}")
        if type(error_rate) is not float:
            type_name = _safe_type_name(error_rate)
            del error_rate
            raise TypeError(f"error_rate must be a float, got {type_name}")
        if not math.isfinite(error_rate) or not 0.0 < error_rate < 1.0:
            raise ValueError(
                "error_rate must be finite and in the open interval (0, 1), "
                f"got {error_rate}"
            )
        b = self._BUCKET_SIZE
        # Allocate whole bytes directly from the Cuckoo false-positive bound
        # ``error_rate >= 2 * b / 2**(8 * fingerprint_bytes)``. For b=4 each
        # boundary is the exactly representable power of two ``2**(3 - 8L)``;
        # avoiding logarithms prevents rounding across those byte boundaries.
        for fp_len in range(1, _SHA256_DIGEST_BYTES + 1):
            byte_threshold = math.ldexp(2.0 * b, -(8 * fp_len))
            if error_rate >= byte_threshold:
                self._fp_len = fp_len
                break
        else:
            raise _CuckooFingerprintSizeError(
                "error_rate is too small: the required fingerprint exceeds the "
                f"{_SHA256_DIGEST_BYTES}-byte SHA-256 digest"
            )
        self._configured_capacity = capacity
        # Size buckets for ~85% load, rounded up to a power of two so the
        # two-index xor scheme can mask with (m - 1). Integer arithmetic avoids
        # converting a hostile-size capacity to float and preserves exact
        # boundary behavior above 2**53.
        denominator = b * _TARGET_LOAD_NUMERATOR
        ideal = (capacity * _TARGET_LOAD_DENOMINATOR + denominator - 1) // denominator
        max_buckets = _MAX_FILTER_BYTES // _BUCKET_OVERHEAD_BYTES
        if ideal > max_buckets:
            self._raise_allocation_error(_MAX_FILTER_BYTES + 1)
        m = 2
        while m < ideal:
            m <<= 1
        estimated_bytes = m * _BUCKET_OVERHEAD_BYTES + capacity * (
            _FINGERPRINT_OVERHEAD_BYTES + self._fp_len
        )
        if estimated_bytes > _MAX_FILTER_BYTES:
            self._raise_allocation_error(estimated_bytes)
        self._num_buckets = m
        self._buckets: list[list[bytes]] = [[] for _ in range(m)]
        self._count = 0
        self._lock = RLock()
        # random.Random drives only the cuckoo-kick eviction slot
        # selection, a non-cryptographic choice. Switching to ``secrets`` would
        # change the distribution and subtly alter the filter's false-positive
        # behavior without any security benefit — fingerprints are keyed by
        # SHA-256, not by this RNG.
        self._rng = random.Random()  # noqa: S311  # nosec B311

    @staticmethod
    def _raise_allocation_error(required_bytes: int) -> NoReturn:
        """Raise a bounded-allocation error without allocating buckets."""
        raise _CuckooAllocationError(
            f"capacity/error_rate pair requires at least {required_bytes} bytes, "
            f"exceeding the {_MAX_FILTER_BYTES}-byte memory budget"
        )

    @property
    def num_buckets(self) -> int:
        """Number of buckets (m)."""
        return self._num_buckets

    @property
    def fp_len(self) -> int:
        """Fingerprint length in bytes."""
        return self._fp_len

    @property
    def capacity(self) -> int:
        """Physical slot capacity, retained for backward compatibility.

        This public property historically exposed ``m * _BUCKET_SIZE``. It
        remains a physical diagnostic rather than changing meaning on upgrade.
        Prefer :attr:`configured_capacity` for the operator sizing target.
        """
        return self.slot_capacity

    @property
    def configured_capacity(self) -> int:
        """Configured item target used for sizing and saturation monitoring."""
        return self._configured_capacity

    @property
    def slot_capacity(self) -> int:
        """Physical bucket-slot count (``m * _BUCKET_SIZE``)."""
        return self._num_buckets * self._BUCKET_SIZE

    @property
    def saturation(self) -> float:
        """Current target saturation (``used / configured_capacity``).

        The physical table is deliberately oversized and power-of-two rounded,
        so dividing by :attr:`slot_capacity` can materially under-report progress
        toward the configured target. Values may exceed 1.0 before ``FilterFull``;
        the stats monitor clamps its public gauge while physical diagnostics stay
        available through :attr:`capacity` and :attr:`slot_capacity`.
        """
        return len(self) / self.configured_capacity

    def _fingerprint(self, item: bytes) -> tuple[bytes, int]:
        """Derive the fingerprint and primary index for ``item``.

        Args:
            item: Fingerprint bytes.

        Returns:
            ``(fp, i1)`` — the nonzero fingerprint and its primary bucket index.
        """
        digest = hashlib.sha256(item).digest()
        fp = digest[: self._fp_len]
        if fp == b"\x00" * self._fp_len:
            # Zero is the empty-slot sentinel; nudge to a nonzero value.
            fp = b"\x01" + fp[1:]
        if self._fp_len <= 8:
            # The fingerprint uses bytes [0, 8), disjoint from this slice.
            i1 = int.from_bytes(digest[8:16], "big") & (self._num_buckets - 1)
        else:
            # Longer fingerprints consume the rest of the digest. A separate
            # domain-separated hash keeps the bucket index independent of the
            # fingerprint so the false-positive bound still holds.
            index_hasher = hashlib.sha256()
            index_hasher.update(_INDEX_DOMAIN)
            index_hasher.update(item)
            i1 = int.from_bytes(index_hasher.digest()[:8], "big") & (
                self._num_buckets - 1
            )
        return fp, i1

    def _hash_fp(self, fp: bytes) -> int:
        """Masked hash of a fingerprint, used to compute alternate indices.

        Args:
            fp: A fingerprint.

        Returns:
            A bucket-offset in [0, m) suitable for xor with an index.
        """
        digest = hashlib.sha256(fp).digest()
        return int.from_bytes(digest[:8], "big") & (self._num_buckets - 1)

    def _alt_index(self, index: int, fp: bytes) -> int:
        """Return the alternate bucket index for ``fp`` given one of its indices.

        Args:
            index: One of fp's two bucket indices.
            fp: The fingerprint.

        Returns:
            The other valid bucket index for ``fp``.
        """
        return index ^ self._hash_fp(fp)

    def add(self, item: bytes) -> bool:
        """Record item; True if newly added, False if (probably) already present.

        Args:
            item: Fingerprint bytes.

        Returns:
            True if the fingerprint was newly inserted, False if already present.

        Raises:
            FilterFull: If the filter is full (exceeded ``_MAX_KICKS`` on
                insertion). Increase ``capacity`` or switch strategy.
        """
        fp, i1 = self._fingerprint(item)
        i2 = self._alt_index(i1, fp)
        with self._lock:
            buckets = self._buckets
            if fp in buckets[i1] or fp in buckets[i2]:
                return False
            if self._insert(fp, i1, i2):
                self._count += 1
                return True
        raise FilterFull(
            f"Cuckoo filter is full (capacity reached, {self._num_buckets} buckets); "
            f"increase capacity or use a different dedup strategy"
        )

    def _insert(self, fp: bytes, i1: int, i2: int) -> bool:
        """Place ``fp`` in a free slot of i1/i2, kicking if both full.

        Every placement lands in one of fp's two valid buckets. The displacement
        path is journaled so exhaustion or an interruption restores the exact
        pre-insertion table.

        Args:
            fp: Fingerprint to insert.
            i1: Primary bucket index.
            i2: Alternate bucket index.

        Returns:
            True if inserted, False if the table is full.
        """
        b = self._BUCKET_SIZE
        buckets = self._buckets
        if len(buckets[i1]) < b:
            buckets[i1].append(fp)
            return True
        if len(buckets[i2]) < b:
            buckets[i2].append(fp)
            return True
        index = i1
        kick_path: list[tuple[int, int, bytes]] = []
        appended_bucket: list[bytes] | None = None
        appended_size = 0
        try:
            for _ in range(self._MAX_KICKS):
                slot = self._rng.randrange(b)
                evicted = buckets[index][slot]
                # Journal the original slot before committing its replacement.
                kick_path.append((index, slot, evicted))
                buckets[index][slot] = fp
                fp = evicted
                index = self._alt_index(index, fp)
                if len(buckets[index]) < b:
                    destination_bucket = buckets[index]
                    appended_size = len(destination_bucket)
                    appended_bucket = destination_bucket
                    appended_bucket.append(fp)
                    return True
        except BaseException:
            # A final append may commit immediately before an asynchronous
            # interruption. Remove it before restoring the displaced slots.
            if appended_bucket is not None and len(appended_bucket) > appended_size:
                appended_bucket.pop()
            # Replay only recorded swaps. ``list.pop`` and direct slot assignment
            # keep emergency cleanup free of hashing, RNG calls, and new journals.
            while kick_path:
                index, slot, evicted = kick_path.pop()
                buckets[index][slot] = evicted
            raise
        # Restore the exact pre-insertion slots before add() raises FilterFull.
        while kick_path:
            index, slot, evicted = kick_path.pop()
            buckets[index][slot] = evicted
        return False

    def __contains__(self, item: bytes) -> bool:
        """Check (probabilistic) membership.

        Args:
            item: Fingerprint bytes.

        Returns:
            True if the fingerprint is found in either of its two buckets.
        """
        fp, i1 = self._fingerprint(item)
        i2 = self._alt_index(i1, fp)
        with self._lock:
            buckets = self._buckets
            return fp in buckets[i1] or fp in buckets[i2]

    def __len__(self) -> int:
        """Return the number of distinct items recorded.

        Returns:
            Count of successfully inserted fingerprints still present.
        """
        with self._lock:
            return self._count

    def clear(self) -> None:
        """Reset the filter to empty."""
        with self._lock:
            self._buckets = [[] for _ in range(self._num_buckets)]
            self._count = 0

    def remove(self, item: bytes) -> NoReturn:
        """Reject item-level deletion without mutating the filter.

        Cuckoo fingerprints are not item identities. A never-inserted item can
        match the same fingerprint and bucket pair as a resident item, making
        arbitrary deletion unsafe. Use :meth:`clear` for a wholesale reset.

        Args:
            item: Fingerprint bytes. The value is never retained or disclosed.

        Raises:
            NotImplementedError: Always; item-level removal is unsupported.
        """
        del item
        raise NotImplementedError(
            "CuckooMembershipFilter does not support item removal"
        )
