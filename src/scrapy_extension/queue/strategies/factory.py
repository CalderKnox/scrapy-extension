"""Factory selecting a queue strategy from settings (subsystem ②).

Maps a :class:`QueueStrategyType` to a concrete :class:`QueueStrategy`. Used
by ``BackendScheduler.from_settings`` so the queueing semantics are chosen
via ``SCRAPY_QUEUE_STRATEGY`` with no code change.
"""

from __future__ import annotations

__all__ = ["QueueStrategyType", "build_queue_strategy"]

from enum import Enum
from typing import TYPE_CHECKING, Any, cast

from scrapy_extension.exceptions import ConfigurationError
from scrapy_extension.queue.strategies._names import (
    CURRENT_FANOUT_NAME_GENERATION,
)
from scrapy_extension.queue.strategies.base import (
    QueueStrategy,
    _safe_class_name,
    _safe_type_name,
)
from scrapy_extension.queue.strategies.composite import (
    CompositePolicy,
    CompositeQueueStrategy,
)
from scrapy_extension.queue.strategies.delay import DelayQueueStrategy
from scrapy_extension.queue.strategies.passthrough import PassthroughQueueStrategy
from scrapy_extension.queue.strategies.priority import (
    DEFAULT_PRIORITY_LEVELS,
    PriorityQueueStrategy,
)
from scrapy_extension.queue.strategies.ring_buffer import (
    DEFAULT_RING_BUFFER_CAPACITY,
    DEFAULT_RING_BUFFER_FULL_POLICY,
    RingBufferQueueStrategy,
)
from scrapy_extension.queue.strategies.round_robin import RoundRobinQueueStrategy
from scrapy_extension.queue.strategies.throttle import ThrottleQueueStrategy
from scrapy_extension.queue.strategies.time_wheel import (
    DEFAULT_TICKS_PER_SECOND,
    DEFAULT_WHEEL_SIZE,
    TimeWheelQueueStrategy,
)
from scrapy_extension.queue.strategies.work_stealing import (
    DEFAULT_STEAL_TIMEOUT,
    WorkStealingQueueStrategy,
)

if TYPE_CHECKING:
    from scrapy_extension.backends.connectors import ConnectionManager


class QueueStrategyType(str, Enum):
    """Selectable queue strategies.

    Attributes:
        PASSTHROUGH: Default — delegates to QueueBackend unchanged.
        DELAY: Holds items until ready, then moves to the live queue.
        ROUND_ROBIN: Fairness across ``source`` tags.
        THROTTLE: Rate-limited pop (min seconds between pops).
        PRIORITY: N-level physical bucket priority — strategy-layer priority
            for backends that can isolate multiple physical queues. Kafka and
            RocketMQ are rejected because their consumers cannot isolate a scan
            to the requested physical topic.
        TIME_WHEEL: O(1) hashed timing wheel for many short delays; overflow
            heap for long delays. Faster than DELAY's heap on big short-delay
            workloads.
        WORK_STEALING: Pop-side load balancing — own queue first, steal from
            peer queues when idle.
        RING_BUFFER: Bounded in-process circular buffer with explicit overflow
            policy (reject / drop_oldest / block).
    """

    PASSTHROUGH = "passthrough"
    COMPOSITE = "composite"
    DELAY = "delay"
    ROUND_ROBIN = "round_robin"
    THROTTLE = "throttle"
    PRIORITY = "priority"
    TIME_WHEEL = "time_wheel"
    WORK_STEALING = "work_stealing"
    RING_BUFFER = "ring_buffer"

    @classmethod
    def _missing_(cls, value: object) -> QueueStrategyType:
        valid = ", ".join(repr(m.value) for m in cls)
        del value
        raise ValueError(
            f"value is not a valid {_safe_class_name(cls)}. Valid: {valid}."
        )


def _safe_queue_strategy_type_new(cls: Any, value: object) -> QueueStrategyType:
    """Resolve exact value lookups without CPython Enum's ``value!r`` path."""
    if type(value) is cls:
        return cast(QueueStrategyType, value)
    if type(value) is str:
        member = cls._value2member_map_.get(value)
        if member is not None:
            return cast(QueueStrategyType, member)
    value = None
    raise ValueError(_invalid_queue_strategy_message(cls))


def _invalid_queue_strategy_message(cls: Any) -> str:
    valid = ", ".join(repr(m.value) for m in cls)
    return f"value is not a valid {_safe_class_name(cls)}. Valid: {valid}."


QueueStrategyType.__new__ = _safe_queue_strategy_type_new  # type: ignore[method-assign]


def build_queue_strategy(
    strategy_type: QueueStrategyType,
    connection_manager: ConnectionManager,
    *,
    composite_policy: CompositePolicy | None = None,
    default_delay: float = 0.0,
    min_interval: float = 0.0,
    max_held: int | None = None,
    priority_levels: int = DEFAULT_PRIORITY_LEVELS,
    wheel_size: int = DEFAULT_WHEEL_SIZE,
    ticks_per_second: float = DEFAULT_TICKS_PER_SECOND,
    worker_id: str | None = None,
    peer_ids: tuple[str, ...] = (),
    steal_timeout: float = DEFAULT_STEAL_TIMEOUT,
    capacity: int = DEFAULT_RING_BUFFER_CAPACITY,
    full_policy: str = DEFAULT_RING_BUFFER_FULL_POLICY,
    name_generation: str = CURRENT_FANOUT_NAME_GENERATION,
) -> QueueStrategy:
    """Build the queue strategy for ``strategy_type``.

    Args:
        strategy_type: Which queue strategy to instantiate.
        connection_manager: Connection manager for backend access.
        composite_policy: Local grouping and ordering policies.
        default_delay: Default delay seconds for the ``delay`` and ``time_wheel``
            strategies.
        min_interval: Min seconds between pops for the ``throttle`` strategy.
        max_held: Soft cap on the ``delay`` strategy's holding heap. ``None`` →
            constructor default (``100_000``); non-positive disables the warning.
        priority_levels: Discrete priority-bucket count for the ``priority``
            strategy (default 3).
        wheel_size: Slot count for the ``time_wheel`` strategy (default 60).
        ticks_per_second: Slot granularity for ``time_wheel`` (default 1.0).
        worker_id: Own worker ID for ``work_stealing`` (``None`` → auto UUID).
        peer_ids: Peer worker IDs to steal from for ``work_stealing``.
        steal_timeout: Per-peer pop timeout for ``work_stealing`` (default 0.05s).
        capacity: Slot count for ``ring_buffer`` (default 1024).
        full_policy: Overflow policy for ``ring_buffer`` — ``reject`` (default),
            ``drop_oldest``, or ``block``.
        name_generation: Physical-name generation for fan-out strategies. ``v2``
            is the injective default; ``legacy_v1`` is an explicit quiescent
            backlog-drain mode for old colon-delimited names.

    Returns:
        A concrete QueueStrategy instance.

    Raises:
        ConfigurationError: If ``strategy_type`` is not a known QueueStrategyType.
    """
    if strategy_type is QueueStrategyType.PASSTHROUGH:
        return PassthroughQueueStrategy(connection_manager)
    if strategy_type is QueueStrategyType.COMPOSITE:
        return CompositeQueueStrategy(
            connection_manager,
            policy=composite_policy,
            default_delay=default_delay,
            min_interval=min_interval,
            max_held=max_held,
        )
    if strategy_type is QueueStrategyType.DELAY:
        if max_held is None:
            return DelayQueueStrategy(connection_manager, default_delay=default_delay)
        return DelayQueueStrategy(
            connection_manager,
            default_delay=default_delay,
            max_held=max_held,
        )
    if strategy_type is QueueStrategyType.ROUND_ROBIN:
        return RoundRobinQueueStrategy(connection_manager)
    if strategy_type is QueueStrategyType.THROTTLE:
        return ThrottleQueueStrategy(connection_manager, min_interval=min_interval)
    if strategy_type is QueueStrategyType.PRIORITY:
        return PriorityQueueStrategy(
            connection_manager,
            levels=priority_levels,
            name_generation=name_generation,
        )
    if strategy_type is QueueStrategyType.TIME_WHEEL:
        return TimeWheelQueueStrategy(
            connection_manager,
            wheel_size=wheel_size,
            ticks_per_second=ticks_per_second,
            default_delay=default_delay,
        )
    if strategy_type is QueueStrategyType.WORK_STEALING:
        return WorkStealingQueueStrategy(
            connection_manager,
            worker_id=worker_id,
            peer_ids=peer_ids,
            steal_timeout=steal_timeout,
            name_generation=name_generation,
        )
    if strategy_type is QueueStrategyType.RING_BUFFER:
        return RingBufferQueueStrategy(
            connection_manager,
            capacity=capacity,
            full_policy=full_policy,  # type: ignore[arg-type]
        )
    strategy_type_name = _safe_type_name(strategy_type)
    strategy_type = None  # type: ignore[assignment]
    raise ConfigurationError(
        f"Unknown queue strategy: <{strategy_type_name}>"
    )  # pragma: no cover
