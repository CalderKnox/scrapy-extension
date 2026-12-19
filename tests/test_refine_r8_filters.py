"""Round-8 regressions for membership-filter hardening.

Covers exact-type validation, hostile numeric inputs, the Cuckoo allocation
budget and fingerprint/index separation, thread-safety of in-process filters,
warn-once serialization, and factory configuration validation.
"""

from __future__ import annotations

import hashlib
from threading import Barrier, Lock, Thread
from typing import Any

import pytest

from scrapy_extension.dupefilter.filters import cuckoo_filter as cuckoo_filter_module
from scrapy_extension.dupefilter.filters import factory as factory_module
from scrapy_extension.dupefilter.filters import memory_filter as memory_filter_module
from scrapy_extension.dupefilter.filters.bloom_filter import BloomMembershipFilter
from scrapy_extension.dupefilter.filters.cuckoo_filter import CuckooMembershipFilter
from scrapy_extension.dupefilter.filters.factory import (
    DedupeStrategy,
    build_membership_filter,
)
from scrapy_extension.dupefilter.filters.memory_filter import MemoryMembershipFilter
from scrapy_extension.dupefilter.filters.set_filter import SetMembershipFilter
from scrapy_extension.exceptions import ConfigurationError
from scrapy_extension.monitor import Monitor


class _HostileInt(int):
    """Int subclass that fails loudly if arithmetic/comparison is attempted."""

    def __le__(self, _other: object) -> bool:
        raise AssertionError("hostile int comparison invoked")

    __lt__ = __le__
    __ge__ = __le__
    __gt__ = __le__

    def __str__(self) -> str:
        raise AssertionError("hostile int str invoked")

    def __repr__(self) -> str:
        raise AssertionError("hostile int repr invoked")


class _HostileFloat(float):
    """Float subclass that fails loudly if conversion/repr is attempted."""

    def __float__(self) -> float:
        raise AssertionError("hostile float conversion invoked")

    def __str__(self) -> str:
        raise AssertionError("hostile float str invoked")

    def __repr__(self) -> str:
        raise AssertionError("hostile float repr invoked")


class _HostileRepr:
    """Object whose repr must never be invoked by validation diagnostics."""

    def __repr__(self) -> str:
        raise AssertionError("hostile repr invoked")


def _run_threads(worker: Any, count: int) -> list[BaseException]:
    barrier = Barrier(count)
    errors: list[BaseException] = []
    errors_lock = Lock()

    def run(index: int) -> None:
        barrier.wait()
        try:
            worker(index)
        except BaseException as exc:  # noqa: BLE001 - test observes outcomes
            with errors_lock:
                errors.append(exc)

    threads = [Thread(target=run, args=(index,), daemon=True) for index in range(count)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=5.0)
        assert not thread.is_alive()
    return errors


@pytest.mark.parametrize(
    "constructor",
    [
        pytest.param(
            lambda: BloomMembershipFilter(capacity=_HostileInt(100), error_rate=0.01),
            id="bloom-capacity",
        ),
        pytest.param(
            lambda: BloomMembershipFilter(capacity=100, error_rate=_HostileFloat(0.01)),
            id="bloom-error-rate",
        ),
        pytest.param(
            lambda: CuckooMembershipFilter(capacity=_HostileInt(100), error_rate=0.01),
            id="cuckoo-capacity",
        ),
        pytest.param(
            lambda: CuckooMembershipFilter(
                capacity=100, error_rate=_HostileFloat(0.01)
            ),
            id="cuckoo-error-rate",
        ),
        pytest.param(
            lambda: MemoryMembershipFilter(maxsize=_HostileInt(100)),
            id="memory-maxsize",
        ),
    ],
)
def test_exact_type_validation_rejects_subclasses(constructor: Any) -> None:
    with pytest.raises(TypeError):
        constructor()


@pytest.mark.parametrize(
    ("constructor", "field"),
    [
        pytest.param(
            lambda: BloomMembershipFilter(capacity=-(10**100_000), error_rate=0.01),
            "capacity",
            id="bloom",
        ),
        pytest.param(
            lambda: CuckooMembershipFilter(capacity=-(10**100_000), error_rate=0.01),
            "capacity",
            id="cuckoo",
        ),
        pytest.param(
            lambda: MemoryMembershipFilter(maxsize=-(10**100_000)),
            "maxsize",
            id="memory",
        ),
    ],
)
def test_huge_negative_sizes_raise_bounded_validation_error(
    constructor: Any, field: str
) -> None:
    with pytest.raises(ValueError) as exc_info:
        constructor()
    message = str(exc_info.value)
    assert field in message
    assert "<large integer>" in message
    assert "Exceeds the limit" not in message


def test_cuckoo_huge_capacity_is_rejected_without_allocation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(cuckoo_filter_module, "_MAX_FILTER_BYTES", 227)
    with pytest.raises(ValueError, match="memory budget"):
        CuckooMembershipFilter(capacity=10**9, error_rate=0.01)
    monkeypatch.undo()

    with pytest.raises(ValueError, match="memory budget"):
        CuckooMembershipFilter(capacity=10**9, error_rate=0.01)
    with pytest.raises(ValueError, match="memory budget"):
        CuckooMembershipFilter(capacity=10**100_000, error_rate=0.01)


def test_cuckoo_allocation_budget_boundary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # capacity=1, error_rate=0.01 -> fp_len=2, m=2:
    # 2 buckets * 96 bytes + 1 item * (33 + 2) bytes = 227 bytes.
    monkeypatch.setattr(cuckoo_filter_module, "_MAX_FILTER_BYTES", 227)
    flt = CuckooMembershipFilter(capacity=1, error_rate=0.01)
    assert flt.num_buckets == 2

    monkeypatch.setattr(cuckoo_filter_module, "_MAX_FILTER_BYTES", 226)
    with pytest.raises(ValueError, match=r"227 bytes.*226-byte memory budget"):
        CuckooMembershipFilter(capacity=1, error_rate=0.01)


def test_cuckoo_long_fingerprint_uses_independent_index_hash() -> None:
    flt = CuckooMembershipFilter(capacity=10, error_rate=1e-40)
    assert flt.fp_len > 8
    item = b"long-fingerprint-item"

    fp, index = flt._fingerprint(item)  # noqa: SLF001 - verify derivation

    digest = hashlib.sha256(item).digest()
    expected_index = (
        int.from_bytes(
            hashlib.sha256(
                cuckoo_filter_module._INDEX_DOMAIN + item  # noqa: SLF001
            ).digest()[:8],
            "big",
        )
        & (flt.num_buckets - 1)
    )
    assert fp == digest[: flt.fp_len]
    assert index == expected_index


def test_cuckoo_short_fingerprint_keeps_disjoint_index_slice() -> None:
    flt = CuckooMembershipFilter(capacity=100, error_rate=0.01)
    assert flt.fp_len <= 8
    item = b"short-fingerprint-item"

    fp, index = flt._fingerprint(item)  # noqa: SLF001 - verify derivation

    digest = hashlib.sha256(item).digest()
    expected_index = int.from_bytes(digest[8:16], "big") & (flt.num_buckets - 1)
    assert fp == digest[: flt.fp_len]
    assert index == expected_index


def test_bloom_concurrent_adds_preserve_all_members() -> None:
    flt = BloomMembershipFilter(capacity=100_000, error_rate=0.001)
    thread_count = 8
    per_thread = 50
    results: list[tuple[bytes, bool]] = []
    results_lock = Lock()

    def worker(index: int) -> None:
        for offset in range(per_thread):
            item = f"bloom-{index}-{offset}".encode()
            added = flt.add(item)
            with results_lock:
                results.append((item, added))

    errors = _run_threads(worker, thread_count)

    assert errors == []
    assert all(added for _, added in results)
    assert all(item in flt for item, _ in results)
    assert len(flt) == thread_count * per_thread


def test_cuckoo_concurrent_adds_preserve_all_members() -> None:
    flt = CuckooMembershipFilter(capacity=4_000, error_rate=1e-9)
    thread_count = 8
    per_thread = 50
    results: list[tuple[bytes, bool]] = []
    results_lock = Lock()

    def worker(index: int) -> None:
        for offset in range(per_thread):
            item = f"cuckoo-{index}-{offset}".encode()
            added = flt.add(item)
            with results_lock:
                results.append((item, added))

    errors = _run_threads(worker, thread_count)

    assert errors == []
    assert all(added for _, added in results)
    assert all(item in flt for item, _ in results)
    assert len(flt) == thread_count * per_thread


def test_memory_concurrent_eviction_stays_bounded() -> None:
    flt = MemoryMembershipFilter(maxsize=1)
    assert flt.add(b"seed") is True
    thread_count = 8
    results: list[bool] = []
    results_lock = Lock()

    def worker(index: int) -> None:
        added = flt.add(f"memory-{index}".encode())
        with results_lock:
            results.append(added)

    errors = _run_threads(worker, thread_count)

    assert errors == []
    assert len(results) == thread_count
    assert all(results)
    assert len(flt) == 1


def test_memory_monitor_callback_runs_outside_filter_lock() -> None:
    membership = MemoryMembershipFilter(maxsize=1)
    reentrant_result: list[bool] = []
    entered = False

    class _CrossThreadMonitor(Monitor):
        def on_filter_saturation(self, used: int, capacity: int | None) -> None:
            del used, capacity
            nonlocal entered
            if entered:
                return
            entered = True

            def add_from_other_thread() -> None:
                reentrant_result.append(membership.add(b"from-monitor"))

            thread = Thread(target=add_from_other_thread, daemon=True)
            thread.start()
            thread.join(timeout=2.0)
            assert not thread.is_alive()

    membership.set_monitor(_CrossThreadMonitor())

    assert membership.add(b"first") is True
    assert reentrant_result == [True]
    assert b"first" not in membership
    assert b"from-monitor" in membership


def test_memory_eviction_warning_fires_once_under_concurrency(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    warnings: list[object] = []
    warnings_lock = Lock()

    def record_warning(*args: object, **kwargs: object) -> None:
        del args, kwargs
        with warnings_lock:
            warnings.append(object())

    monkeypatch.setattr(memory_filter_module, "_evicted_warned", False)
    monkeypatch.setattr(memory_filter_module.logger, "warning", record_warning)
    flt = MemoryMembershipFilter(maxsize=1)
    assert flt.add(b"seed") is True

    def worker(index: int) -> None:
        assert flt.add(f"evict-{index}".encode()) is True

    errors = _run_threads(worker, 8)

    assert errors == []
    assert len(warnings) == 1


def test_factory_warns_once_under_concurrent_construction(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    warnings: list[object] = []
    warnings_lock = Lock()

    def record_warning(*args: object, **kwargs: object) -> None:
        del args, kwargs
        with warnings_lock:
            warnings.append(object())

    factory_module._warned.clear()
    monkeypatch.setattr(factory_module.logger, "warning", record_warning)

    def worker(_index: int) -> None:
        flt = build_membership_filter(
            DedupeStrategy.BLOOM,
            None,
            bloom_capacity=100,
            bloom_error_rate=0.01,
        )
        assert isinstance(flt, BloomMembershipFilter)

    try:
        errors = _run_threads(worker, 8)
        assert errors == []
        assert len(warnings) == 1
    finally:
        factory_module._warned.clear()


def test_failed_filter_construction_does_not_consume_warn_once(
    caplog: pytest.LogCaptureFixture,
) -> None:
    factory_module._warned.clear()
    try:
        with pytest.raises(ValueError, match="capacity"):
            build_membership_filter(
                DedupeStrategy.BLOOM,
                None,
                bloom_capacity=0,
                bloom_error_rate=0.01,
            )
        assert DedupeStrategy.BLOOM not in factory_module._warned

        with caplog.at_level(
            "WARNING", logger="scrapy_extension.dupefilter.filters.factory"
        ):
            build_membership_filter(
                DedupeStrategy.BLOOM,
                None,
                bloom_capacity=100,
                bloom_error_rate=0.01,
            )
        warnings = [
            record
            for record in caplog.records
            if record.name == "scrapy_extension.dupefilter.filters.factory"
        ]
        assert len(warnings) == 1
    finally:
        factory_module._warned.clear()


def test_factory_rejects_invalid_strategy_types_safely() -> None:
    with pytest.raises(ConfigurationError, match="Unknown dedup strategy"):
        build_membership_filter(_HostileRepr(), None)  # type: ignore[arg-type]
    with pytest.raises(ConfigurationError, match="<redacted>"):
        build_membership_filter(_HostileRepr(), None)  # type: ignore[arg-type]
    with pytest.raises(ConfigurationError, match="Unknown dedup strategy"):
        build_membership_filter(["bloom"], None)  # type: ignore[arg-type]
    with pytest.raises(ConfigurationError, match="Unknown dedup strategy"):
        build_membership_filter("bloom", None)  # type: ignore[arg-type]
    with pytest.raises(ConfigurationError, match="Unknown dedup strategy"):
        build_membership_filter("bloom", None, strict=True)  # type: ignore[arg-type]


def test_dedupe_strategy_lookup_never_calls_hostile_repr() -> None:
    with pytest.raises(ValueError, match="not a valid DedupeStrategy"):
        DedupeStrategy(_HostileRepr())
    with pytest.raises(ValueError, match="<redacted>"):
        DedupeStrategy("password=secret-value")


@pytest.mark.parametrize("strict", [0, 1, "false", None])
def test_factory_rejects_non_bool_strict(strict: object) -> None:
    with pytest.raises(TypeError, match="strict"):
        build_membership_filter(
            DedupeStrategy.MEMORY,
            None,
            memory_maxsize=10,
            strict=strict,  # type: ignore[arg-type]
        )


def test_set_membership_filter_validates_constructor_arguments() -> None:
    with pytest.raises(TypeError, match="connection_manager"):
        SetMembershipFilter(None)  # type: ignore[arg-type]

    manager = object()
    with pytest.raises(TypeError, match="key"):
        SetMembershipFilter(manager, key=123)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="key"):
        SetMembershipFilter(manager, key="")
