"""Round-9 security-audit regression tests for pipeline/queue/strategy/filter fixes.

Covers static validation diagnostics, bounded huge-integer diagnostics, safe
metaclass-name rendering, and traceback-frame payload release.
"""

from __future__ import annotations

import traceback
from collections.abc import Callable
from typing import Any

import pytest
from pydantic import SecretStr
from scrapy.http import Request
from scrapy.settings import Settings as ScrapySettings

from scrapy_extension.dupefilter.filters.bloom_filter import BloomMembershipFilter
from scrapy_extension.dupefilter.filters.cuckoo_filter import CuckooMembershipFilter
from scrapy_extension.dupefilter.filters.factory import (
    DedupeStrategy,
    build_membership_filter,
)
from scrapy_extension.dupefilter.filters.memory_filter import MemoryMembershipFilter
from scrapy_extension.dupefilter.filters.set_filter import SetMembershipFilter
from scrapy_extension.exceptions import ConfigurationError, QueueError
from scrapy_extension.monitor import NullMonitor
from scrapy_extension.pipeline.pipeline import BackendPipeline
from scrapy_extension.queue.queue import BackendQueue
from scrapy_extension.queue.strategies._names import (
    physical_strategy_queue_name,
    strategy_queue_name,
)
from scrapy_extension.queue.strategies.base import (
    QueueStrategy,
    _BoundQueueAckToken,
)
from scrapy_extension.queue.strategies.delay import DelayQueueStrategy
from scrapy_extension.queue.strategies.factory import (
    QueueStrategyType,
    build_queue_strategy,
)
from scrapy_extension.queue.strategies.priority import PriorityQueueStrategy
from scrapy_extension.queue.strategies.ring_buffer import RingBufferQueueStrategy
from scrapy_extension.queue.strategies.round_robin import RoundRobinQueueStrategy
from scrapy_extension.queue.strategies.throttle import ThrottleQueueStrategy
from scrapy_extension.queue.strategies.time_wheel import TimeWheelQueueStrategy
from scrapy_extension.queue.strategies.work_stealing import WorkStealingQueueStrategy
from scrapy_extension.storage.strategies.batched import BatchedStorageStrategy

pytestmark = pytest.mark.unit

_MARKER = "AKIAABCDEFGHIJKLMNOP"
_PACKAGE_SOURCE_MARKER = "/src/scrapy_extension/"
_MANAGER = type("Manager", (), {"backend_type": "redis"})()


class _HostileMeta(type):
    """Metaclass whose class-name hooks record and explode with the marker."""

    calls: list[str] = []

    @property
    def __name__(cls) -> str:
        _HostileMeta.calls.append("__name__")
        raise RuntimeError(f"metaclass-name:{_MARKER}")

    def __eq__(cls, other: object) -> bool:
        del other
        _HostileMeta.calls.append("__eq__")
        raise RuntimeError(f"metaclass-eq:{_MARKER}")

    def __hash__(cls) -> int:
        _HostileMeta.calls.append("__hash__")
        raise RuntimeError(f"metaclass-hash:{_MARKER}")


class _HostileNamed(metaclass=_HostileMeta):
    pass


class _HostileRepr:
    """Object whose repr and str echo the marker."""

    def __repr__(self) -> str:
        return _MARKER

    def __str__(self) -> str:
        return _MARKER


class _NameHostileMeta(type):
    """Metaclass whose only hostile hook is ``__name__``."""

    calls: list[str] = []

    @property
    def __name__(cls) -> str:
        _NameHostileMeta.calls.append("__name__")
        raise RuntimeError(f"metaclass-name:{_MARKER}")


class _NameHostile(metaclass=_NameHostileMeta):
    pass


def _base_attr(error: BaseException, name: str) -> Any:
    try:
        descriptor = BaseException.__dict__[name]
        return descriptor.__get__(error, BaseException)
    except BaseException:
        return None


def _graph_contains(root: object, marker: str, seen: set[int] | None = None) -> bool:
    if seen is None:
        seen = set()
    value_id = id(root)
    if value_id in seen:
        return False
    seen.add(value_id)
    value_type = type(root)
    if value_type is str:
        return marker in root
    if value_type is bytes or value_type is bytearray:
        return marker.encode("utf-8") in bytes(root)
    if value_type is dict:
        return any(
            _graph_contains(key, marker, seen) or _graph_contains(value, marker, seen)
            for key, value in root.items()
        )
    if value_type in (list, tuple, set, frozenset):
        return any(_graph_contains(item, marker, seen) for item in root)
    if value_type is SecretStr:
        return marker in root.get_secret_value()
    if issubclass(value_type, BaseException):
        for name in ("args", "__dict__", "__cause__", "__context__"):
            candidate = _base_attr(root, name)  # type: ignore[arg-type]
            if candidate is not None and _graph_contains(candidate, marker, seen):
                return True
    return False


def _package_frame_leaks(error: BaseException, marker: str) -> list[str]:
    leaks: list[str] = []
    pending: list[BaseException] = [error]
    seen: set[int] = set()
    while pending:
        current = pending.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        for name in ("__cause__", "__context__"):
            related = _base_attr(current, name)
            if isinstance(related, BaseException):
                pending.append(related)
        trace = _base_attr(current, "__traceback__")
        while trace is not None:
            frame = trace.tb_frame
            if _PACKAGE_SOURCE_MARKER in frame.f_code.co_filename:
                try:
                    rendered = repr(frame.f_locals)
                except BaseException:
                    rendered = ""
                if marker in rendered or any(
                    _graph_contains(value, marker) for value in frame.f_locals.values()
                ):
                    leaks.append(frame.f_code.co_name)
            trace = trace.tb_next
    return leaks


def _assert_public_error_clean(error: BaseException, marker: str = _MARKER) -> None:
    current: BaseException | None = error
    while current is not None:
        assert marker not in str(current)
        assert marker not in repr(current)
        assert marker not in repr(_base_attr(current, "args"))
        assert marker not in repr(_base_attr(current, "__dict__"))
        assert not _graph_contains(current, marker)
        current = _base_attr(current, "__cause__") or _base_attr(current, "__context__")
    assert marker not in "".join(traceback.format_exception(error))
    assert error.__cause__ is None
    assert error.__context__ is None
    assert _package_frame_leaks(error, marker) == []


def _settings(**values: object) -> ScrapySettings:
    settings = ScrapySettings()
    for key, value in values.items():
        settings.set(key, value)
    return settings


def _rebind_strategy() -> None:
    strategy = DelayQueueStrategy(object())  # type: ignore[arg-type]
    strategy.bind("q1")
    strategy.bind(_MARKER)


def _throttle_pop_with_marker_clock() -> object:
    strategy = ThrottleQueueStrategy(
        object(),  # type: ignore[arg-type]
        min_interval=1.0,
        clock=lambda: _MARKER,
    )
    return strategy.pop("q")


def _round_robin_push_marker_source() -> object:
    strategy = RoundRobinQueueStrategy(object())
    return strategy.push("q", b"item", source=_HostileRepr())  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("factory", "match"),
    [
        pytest.param(
            lambda: DelayQueueStrategy(object(), max_held=_MARKER),  # type: ignore[arg-type]
            "max_held",
            id="delay-max-held",
        ),
        pytest.param(
            lambda: DelayQueueStrategy(object(), default_delay=_MARKER),  # type: ignore[arg-type]
            "default_delay",
            id="delay-default-delay",
        ),
        pytest.param(
            lambda: TimeWheelQueueStrategy(object(), wheel_size=_MARKER),  # type: ignore[arg-type]
            "wheel_size",
            id="time-wheel-size",
        ),
        pytest.param(
            lambda: TimeWheelQueueStrategy(
                object(),  # type: ignore[arg-type]
                clock=lambda: _MARKER,
                wall_clock=lambda: 0.0,
            ),
            "clock must return a finite value",
            id="time-wheel-clock",
        ),
        pytest.param(
            lambda: BatchedStorageStrategy(threshold=_MARKER),  # type: ignore[arg-type]
            "threshold",
            id="batched-threshold",
        ),
        pytest.param(
            lambda: BatchedStorageStrategy(max_pending=_MARKER),  # type: ignore[arg-type]
            "max_pending",
            id="batched-max-pending",
        ),
        pytest.param(
            lambda: BatchedStorageStrategy(max_buffer_age_s=_MARKER),  # type: ignore[arg-type]
            "max_buffer_age_s",
            id="batched-max-age",
        ),
        pytest.param(_rebind_strategy, "already bound to logical queue", id="rebind"),
        pytest.param(
            lambda: PriorityQueueStrategy(_MANAGER, levels=_MARKER),  # type: ignore[arg-type]
            "levels must be an integer",
            id="priority-levels",
        ),
        pytest.param(
            lambda: RingBufferQueueStrategy(object(), capacity=_MARKER),  # type: ignore[arg-type]
            "capacity",
            id="ring-capacity",
        ),
        pytest.param(
            lambda: RingBufferQueueStrategy(object(), full_policy=_MARKER),  # type: ignore[arg-type]
            "full_policy",
            id="ring-policy",
        ),
        pytest.param(
            _round_robin_push_marker_source,
            "source must be a string",
            id="round-robin-source",
        ),
        pytest.param(
            lambda: ThrottleQueueStrategy(object(), min_interval=_MARKER),  # type: ignore[arg-type]
            "min_interval",
            id="throttle-min-interval",
        ),
        pytest.param(
            _throttle_pop_with_marker_clock,
            "clock must return a finite number",
            id="throttle-clock",
        ),
        pytest.param(
            lambda: WorkStealingQueueStrategy(_MANAGER, steal_timeout=_MARKER),  # type: ignore[arg-type]
            "steal_timeout",
            id="work-stealing-timeout",
        ),
        pytest.param(
            lambda: WorkStealingQueueStrategy(
                _MANAGER,
                worker_id=f"{_MARKER}!",
            ),
            "Invalid worker_id",
            id="work-stealing-worker-id",
        ),
        pytest.param(
            lambda: WorkStealingQueueStrategy(
                _MANAGER,
                worker_id="w1",
                peer_ids=(f"{_MARKER}!",),
            ),
            "Invalid peer_id",
            id="work-stealing-peer-id",
        ),
        pytest.param(
            lambda: physical_strategy_queue_name(
                _MANAGER,
                queue_name=_HostileRepr(),  # type: ignore[arg-type]
                namespace="worker",
                discriminator="w1",
                legacy_name="jobs:w1",
            ),
            "queue_name must be a string",
            id="physical-name",
        ),
        pytest.param(
            lambda: strategy_queue_name(
                "jobs",
                namespace="worker",
                discriminator=_HostileRepr(),  # type: ignore[arg-type]
            ),
            "discriminator must be a string",
            id="strategy-name",
        ),
    ],
)
def test_strategy_validation_errors_are_static_and_release_frames(
    factory: Callable[[], object],
    match: str,
) -> None:
    with pytest.raises(ValueError, match=match) as exc_info:
        factory()

    _assert_public_error_clean(exc_info.value)


@pytest.mark.parametrize(
    ("factory", "match"),
    [
        pytest.param(
            lambda: TimeWheelQueueStrategy(object(), wheel_size=10**5000),  # type: ignore[arg-type]
            "wheel_size",
            id="time-wheel-size",
        ),
        pytest.param(
            lambda: TimeWheelQueueStrategy(
                object(),  # type: ignore[arg-type]
                ticks_per_second=10**5000,
            ),
            "ticks_per_second",
            id="time-wheel-ticks",
        ),
        pytest.param(
            lambda: DelayQueueStrategy(object(), default_delay=10**5000),  # type: ignore[arg-type]
            "default_delay",
            id="delay-default",
        ),
        pytest.param(
            lambda: BatchedStorageStrategy(threshold=-(10**5000)),
            "threshold",
            id="batched-threshold",
        ),
        pytest.param(
            lambda: BatchedStorageStrategy(max_pending=-(10**5000)),
            "max_pending",
            id="batched-max-pending",
        ),
        pytest.param(
            lambda: BatchedStorageStrategy(max_buffer_age_s=10**5000),
            "max_buffer_age_s",
            id="batched-max-age",
        ),
        pytest.param(
            lambda: RingBufferQueueStrategy(object(), capacity=10**10000),  # type: ignore[arg-type]
            "capacity",
            id="ring-capacity",
        ),
        pytest.param(
            lambda: PriorityQueueStrategy(_MANAGER, levels=10**10000),
            "levels",
            id="priority-levels",
        ),
    ],
)
def test_huge_integer_validation_diagnostics_are_bounded(
    factory: Callable[[], object],
    match: str,
) -> None:
    with pytest.raises(ValueError, match=match) as exc_info:
        factory()

    assert "Exceeds the limit" not in str(exc_info.value)
    _assert_public_error_clean(exc_info.value)


def _priority_push_hostile() -> object:
    strategy = PriorityQueueStrategy(_MANAGER)
    return strategy.push("jobs", b"item", priority=_HostileNamed())  # type: ignore[arg-type]


def _priority_queue_len_hostile() -> object:
    strategy = PriorityQueueStrategy(_MANAGER)
    return strategy.queue_len(_HostileNamed())  # type: ignore[arg-type]


def _throttle_clock_hostile() -> object:
    strategy = ThrottleQueueStrategy(
        object(),  # type: ignore[arg-type]
        min_interval=1.0,
        clock=lambda: _HostileNamed(),
    )
    return strategy.pop("q")


def _round_robin_bind_hostile() -> object:
    strategy = RoundRobinQueueStrategy(object())
    return strategy.bind(_HostileNamed())  # type: ignore[arg-type]


def _work_stealing_peer_hostile() -> object:
    return WorkStealingQueueStrategy(
        _MANAGER, worker_id="w1", peer_ids=(_HostileNamed(),)
    )  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "factory",
    [
        pytest.param(
            lambda: MemoryMembershipFilter(maxsize=_HostileNamed()),  # type: ignore[arg-type]
            id="memory-filter",
        ),
        pytest.param(
            lambda: BloomMembershipFilter(capacity=_HostileNamed(), error_rate=0.01),  # type: ignore[arg-type]
            id="bloom-capacity",
        ),
        pytest.param(
            lambda: BloomMembershipFilter(capacity=100, error_rate=_HostileNamed()),  # type: ignore[arg-type]
            id="bloom-error-rate",
        ),
        pytest.param(
            lambda: CuckooMembershipFilter(capacity=_HostileNamed(), error_rate=0.01),  # type: ignore[arg-type]
            id="cuckoo-capacity",
        ),
        pytest.param(
            lambda: CuckooMembershipFilter(capacity=100, error_rate=_HostileNamed()),  # type: ignore[arg-type]
            id="cuckoo-error-rate",
        ),
        pytest.param(
            lambda: SetMembershipFilter(object(), key=_HostileNamed()),  # type: ignore[arg-type]
            id="set-key",
        ),
        pytest.param(
            lambda: build_membership_filter(_HostileNamed(), None),  # type: ignore[arg-type]
            id="filter-factory",
        ),
        pytest.param(
            lambda: DedupeStrategy(_HostileNamed()),  # type: ignore[arg-type]
            id="dedupe-enum",
        ),
        pytest.param(
            lambda: DelayQueueStrategy(object(), default_delay=_HostileNamed()),  # type: ignore[arg-type]
            id="delay-default",
        ),
        pytest.param(
            lambda: DelayQueueStrategy(object(), max_held=_HostileNamed()),  # type: ignore[arg-type]
            id="delay-max-held",
        ),
        pytest.param(
            lambda: TimeWheelQueueStrategy(object(), wheel_size=_HostileNamed()),  # type: ignore[arg-type]
            id="time-wheel-size",
        ),
        pytest.param(
            lambda: TimeWheelQueueStrategy(object(), ticks_per_second=_HostileNamed()),  # type: ignore[arg-type]
            id="time-wheel-ticks",
        ),
        pytest.param(
            lambda: RingBufferQueueStrategy(object(), capacity=_HostileNamed()),  # type: ignore[arg-type]
            id="ring-capacity",
        ),
        pytest.param(
            lambda: RingBufferQueueStrategy(object(), full_policy=_HostileNamed()),  # type: ignore[arg-type]
            id="ring-policy",
        ),
        pytest.param(
            lambda: ThrottleQueueStrategy(object(), min_interval=_HostileNamed()),  # type: ignore[arg-type]
            id="throttle-min-interval",
        ),
        pytest.param(_throttle_clock_hostile, id="throttle-clock"),
        pytest.param(
            lambda: PriorityQueueStrategy(_MANAGER, levels=_HostileNamed()),  # type: ignore[arg-type]
            id="priority-levels",
        ),
        pytest.param(_priority_push_hostile, id="priority-push"),
        pytest.param(_priority_queue_len_hostile, id="priority-queue-name"),
        pytest.param(_round_robin_bind_hostile, id="round-robin-bind"),
        pytest.param(
            lambda: RoundRobinQueueStrategy(object()).push(
                "q",
                b"item",
                source=_HostileNamed(),  # type: ignore[arg-type]
            ),
            id="round-robin-source",
        ),
        pytest.param(
            lambda: WorkStealingQueueStrategy(_MANAGER, worker_id=_HostileNamed()),  # type: ignore[arg-type]
            id="work-stealing-worker-id",
        ),
        pytest.param(_work_stealing_peer_hostile, id="work-stealing-peer"),
        pytest.param(
            lambda: WorkStealingQueueStrategy(_MANAGER, steal_timeout=_HostileNamed()),  # type: ignore[arg-type]
            id="work-stealing-timeout",
        ),
        pytest.param(
            lambda: build_queue_strategy(_HostileNamed(), _MANAGER),  # type: ignore[arg-type]
            id="queue-factory",
        ),
        pytest.param(
            lambda: QueueStrategyType(_HostileNamed()),  # type: ignore[arg-type]
            id="queue-enum",
        ),
        pytest.param(
            lambda: strategy_queue_name(
                "jobs",
                namespace="worker",
                discriminator=_HostileNamed(),  # type: ignore[arg-type]
            ),
            id="strategy-queue-name",
        ),
        pytest.param(
            lambda: physical_strategy_queue_name(
                _MANAGER,
                queue_name=_HostileNamed(),  # type: ignore[arg-type]
                namespace="worker",
                discriminator="w1",
                legacy_name="jobs:w1",
            ),
            id="physical-queue-name",
        ),
    ],
)
def test_hostile_metaclass_name_not_dispatched_by_validators(
    factory: Callable[[], object],
) -> None:
    _HostileMeta.calls.clear()
    _NameHostileMeta.calls.clear()
    with pytest.raises((TypeError, ValueError, ConfigurationError)) as exc_info:
        factory()

    assert _MARKER not in str(exc_info.value)
    assert _HostileMeta.calls == []
    assert _NameHostileMeta.calls == []


def test_pipeline_serialize_does_not_dispatch_hostile_metaclass_name() -> None:
    pipeline = BackendPipeline(object())  # type: ignore[arg-type]
    _NameHostileMeta.calls.clear()

    with pytest.raises(TypeError, match="Unsupported pipeline item type") as exc_info:
        pipeline._serialize_item(_NameHostile())  # noqa: SLF001

    assert _MARKER not in str(exc_info.value)
    assert _NameHostileMeta.calls == []
    assert _package_frame_leaks(exc_info.value, _MARKER) == []


def test_ack_token_repr_uses_safe_type_names() -> None:
    token = _BoundQueueAckToken(
        _HostileNamed(),  # type: ignore[arg-type]
        _HostileNamed(),  # type: ignore[arg-type]
        _HostileNamed(),
    )
    _HostileMeta.calls.clear()

    rendered = repr(token)

    assert _MARKER not in rendered
    assert "token_type=_HostileNamed" in rendered
    assert _HostileMeta.calls == []


def test_pipeline_ctor_and_factory_invalid_prefix_release_frames() -> None:
    factories: list[Callable[[], object]] = [
        lambda: BackendPipeline(object(), key_prefix=f"{_MARKER}!"),  # type: ignore[arg-type]
        lambda: BackendPipeline.from_settings(
            _settings(SCRAPY_PIPELINE_KEY_PREFIX=f"{_MARKER}!")
        ),
    ]
    for factory in factories:
        with pytest.raises((ConfigurationError, ValueError)) as exc_info:
            factory()
        _assert_public_error_clean(exc_info.value)


def test_queue_pop_timeout_error_releases_raw_timeout_and_cause() -> None:
    queue = BackendQueue(
        connection_manager=object(),  # type: ignore[arg-type]
        queue_name="q",
        queue_strategy=object(),  # type: ignore[arg-type]
        monitor=NullMonitor(),
    )

    with pytest.raises(
        QueueError, match="timeout must be a finite non-negative"
    ) as exc_info:
        queue.pop(timeout=_MARKER)  # type: ignore[arg-type]
    _assert_public_error_clean(exc_info.value)

    with pytest.raises(
        QueueError, match="timeout must be a finite non-negative"
    ) as exc_info:
        queue.pop(timeout=10**5000)  # type: ignore[arg-type]
    _assert_public_error_clean(exc_info.value)


class _InterruptingQueueStrategy(QueueStrategy):
    def push(
        self,
        queue_name: str,
        item: bytes,
        *,
        priority: float = 0.0,
        delay: float = 0.0,
        source: str = "default",
    ) -> None:
        del queue_name, item, priority, delay, source
        raise KeyboardInterrupt("interrupt")

    def pop(self, queue_name: str, timeout: float = 0.0) -> bytes | None:
        del queue_name, timeout
        return None

    def queue_len(self, queue_name: str) -> int:
        del queue_name
        return 0

    def clear(self, queue_name: str) -> None:
        del queue_name

    def close(self) -> None:
        return None


def test_direct_queue_push_control_exception_releases_package_frames() -> None:
    manager = type("Manager", (), {"backend_type": "redis"})()
    queue = BackendQueue(
        connection_manager=manager,  # type: ignore[arg-type]
        queue_name="q",
        queue_strategy=_InterruptingQueueStrategy(manager),  # type: ignore[arg-type]
        monitor=NullMonitor(),
    )
    request = Request(f"https://user:{_MARKER}@example.test/path")

    with pytest.raises(KeyboardInterrupt) as exc_info:
        queue._push(request, 0)  # noqa: SLF001

    assert exc_info.value.args == ("interrupt",)
    assert _package_frame_leaks(exc_info.value, _MARKER) == []


class _InterruptingStorageStrategy:
    emits_store_events = False

    def open(self) -> None:
        return None

    def store(
        self,
        backend: object,
        key: str,
        data: bytes,
        ttl: int | None = None,
    ) -> None:
        del backend, key, data, ttl
        raise KeyboardInterrupt("interrupt")

    def close(self) -> None:
        return None


def test_pipeline_store_control_exception_releases_package_frames() -> None:
    pipeline = BackendPipeline(
        type(
            "Manager",
            (),
            {
                "get_storage_backend": lambda self: object(),
                "close": lambda self: None,
            },
        )(),
        storage_strategy=_InterruptingStorageStrategy(),  # type: ignore[arg-type]
    )
    pipeline._storage_supported = True  # noqa: SLF001
    spider = type("Spider", (), {"name": "r9-spider", "crawler": None})()

    with pytest.raises(KeyboardInterrupt) as exc_info:
        pipeline._process_item_unlocked({"password": _MARKER}, spider)  # type: ignore[arg-type]  # noqa: SLF001

    assert exc_info.value.args == ("interrupt",)
    assert _package_frame_leaks(exc_info.value, _MARKER) == []
