"""Process-local dispatch: eligibility, source arbitration, then request order."""

from __future__ import annotations

import base64
import heapq
import json
import logging
import threading
from collections import deque
from collections.abc import Mapping
from dataclasses import dataclass, field
from fractions import Fraction
from time import monotonic_ns
from types import MappingProxyType
from typing import TYPE_CHECKING, Any

from scrapy_extension.queue.strategies.base import (
    QueueStrategy,
    QueueStrategyRestoreError,
    normalize_finite_number,
    normalize_queue_timeout,
)
from scrapy_extension.queue.strategies.delay import DEFAULT_DELAY_MAX_HELD
from scrapy_extension.queue.strategies.throttle import THROTTLE_MAX_MIN_INTERVAL_S

if TYPE_CHECKING:
    from scrapy_extension.backends.connectors import ConnectionManager

_NS = 1_000_000_000
logger = logging.getLogger(__name__)


class CompositePolicyError(ValueError):
    """Identify the incompatible option without echoing the supplied value."""

    def __init__(self, option: str, requirement: str) -> None:
        self.setting = "SCRAPY_QUEUE_COMPOSITE_" + option
        super().__init__(f"{self.setting} {requirement}")


@dataclass(frozen=True)
class CompositePolicy:
    """Select one source discipline and one within-source discipline."""

    group: str = "global"
    order: str = "fifo"
    weights: Mapping[str, int] = field(default_factory=dict)
    aging_seconds: float | None = None

    def __post_init__(self) -> None:
        if type(self.group) is not str or self.group not in (
            "global",
            "round_robin",
            "weighted_fair",
        ):
            raise CompositePolicyError(
                "GROUP", "must be global, round_robin or weighted_fair"
            )
        if type(self.order) is not str or self.order not in (
            "fifo",
            "lifo",
            "priority",
            "aging_priority",
        ):
            raise CompositePolicyError(
                "ORDER", "must be fifo, lifo, priority or aging_priority"
            )
        if (
            type(self.weights) is not dict
            or (self.weights and self.group != "weighted_fair")
            or any(
                type(k) is not str or type(v) is not int or v <= 0
                for k, v in self.weights.items()
            )
        ):
            raise CompositePolicyError(
                "WEIGHTS",
                "requires weighted_fair and positive integer weights keyed by source",
            )
        object.__setattr__(self, "weights", MappingProxyType(dict(self.weights)))
        if self.aging_seconds is not None:
            try:
                seconds = normalize_finite_number(self.aging_seconds, "aging_seconds")
            except ValueError:
                raise CompositePolicyError(
                    "AGING_SECONDS", "must be finite and positive"
                ) from None
            if self.order != "aging_priority" or seconds <= 0:
                raise CompositePolicyError(
                    "AGING_SECONDS", "requires aging_priority and a positive interval"
                )
            object.__setattr__(self, "aging_seconds", seconds)


# Deadlines and sequence numbers precede payloads so bytes never decide ties.
_Delayed = tuple[int, int, str, float, bytes]
_Ready = tuple[Fraction, int, int, float, bytes]
_Turn = tuple[Fraction, int, str]


@dataclass
class _State:
    delayed: list[_Delayed] = field(default_factory=list)
    groups: dict[str, deque[_Ready] | list[_Ready]] = field(default_factory=dict)
    rotation: deque[str] = field(default_factory=deque)
    turns: list[_Turn] = field(default_factory=list)
    serial: int = 0
    depth: int = 0
    gate: int = 0
    warned: bool = False

    def next_serial(self) -> int:
        self.serial += 1
        return self.serial


def _duration(seconds: float) -> int:
    return max(1, round(Fraction(seconds) * _NS)) if seconds else 0


class CompositeQueueStrategy(QueueStrategy):
    """A volatile single-queue scheduler with one lock and one snapshot boundary."""

    def __init__(
        self,
        connection_manager: ConnectionManager,
        *,
        policy: CompositePolicy | None = None,
        default_delay: float = 0,
        min_interval: float = 0,
        max_held: int | None = None,
    ) -> None:
        super().__init__(connection_manager)
        if policy is None:
            policy = CompositePolicy()
        elif type(policy) is not CompositePolicy:
            raise ValueError("policy must be a CompositePolicy")
        self._policy = policy
        self._default = normalize_finite_number(default_delay, "default_delay")
        interval = normalize_finite_number(min_interval, "min_interval")
        if self._default < 0 or not 0 <= interval <= THROTTLE_MAX_MIN_INTERVAL_S:
            raise ValueError("invalid delay or interval")
        self._interval = _duration(interval)
        self._limit = DEFAULT_DELAY_MAX_HELD if max_held is None else max_held
        if type(self._limit) is not int:
            raise ValueError("max_held must be an integer")
        self._aging = _duration(self.policy.aging_seconds or 1)
        self._state = _State()
        self._changed = threading.Condition()
        self._closing = False

    @property
    def policy(self) -> CompositePolicy:
        return self._policy

    def bind(self, queue_name: str) -> None:
        if type(queue_name) is not str:
            raise ValueError("queue_name must be a string")
        self._bind_single_queue(queue_name)

    def _ready(
        self, state: _State, source: str, when: int, priority: float, item: bytes
    ) -> None:
        bucket = state.groups.get(source)
        if bucket is None:
            bucket = (
                [] if self.policy.order in ("priority", "aging_priority") else deque()
            )
            state.groups[source] = bucket
            if self.policy.group == "weighted_fair":
                virtual = state.turns[0][0] if state.turns else Fraction(0)
                heapq.heappush(state.turns, (virtual, state.next_serial(), source))
            else:
                state.rotation.append(source)
        # Subtract the common current-time term from every aging score.
        rank = -Fraction(priority)
        if self.policy.order == "aging_priority":
            rank += Fraction(when, self._aging)
        entry = (rank, state.next_serial(), when, priority, item)
        if isinstance(bucket, list):
            heapq.heappush(bucket, entry)
        else:
            bucket.append(entry)

    def _release(self, state: _State, now: int) -> None:
        while state.delayed and state.delayed[0][0] <= now:
            due, _, source, priority, item = heapq.heappop(state.delayed)
            self._ready(state, source, due, priority, item)

    def push(
        self,
        queue_name: str,
        item: bytes,
        *,
        priority: float = 0.0,
        delay: float = 0.0,
        source: str = "default",
    ) -> None:
        priority = normalize_finite_number(priority, "priority")
        delay = normalize_finite_number(delay, "delay")
        if delay < 0 or type(source) is not str:
            raise ValueError("delay must be non-negative and source must be a string")
        if self.policy.group == "global":
            source = "default"
        self.bind(queue_name)
        with self._changed:
            if self._closing:
                raise RuntimeError("composite queue is closing")
            state = self._state
            now = monotonic_ns()
            self._release(state, now)
            wait = delay or self._default
            if wait:
                heapq.heappush(
                    state.delayed,
                    (
                        now + _duration(wait),
                        state.next_serial(),
                        source,
                        priority,
                        item,
                    ),
                )
            else:
                self._ready(state, source, now, priority, item)
            state.depth += 1
            warn = not state.warned and 0 < self._limit < len(state.delayed)
            state.warned |= warn
            self._changed.notify_all()
        if warn:
            try:
                logger.warning("Composite delay heap exceeded max_held=%d", self._limit)
            except Exception:
                # The item is already queued. Reporting failure could trigger a retry.
                return

    def _dispatch(self, state: _State, now: int) -> bytes:
        service = Fraction(0)
        if state.turns:
            service, _, source = heapq.heappop(state.turns)
        else:
            source = state.rotation.popleft()
        bucket = state.groups[source]
        if isinstance(bucket, list):
            entry = heapq.heappop(bucket)
        elif self.policy.order == "lifo":
            entry = bucket.pop()
        else:
            entry = bucket.popleft()
        if not bucket:
            del state.groups[source]
        elif self.policy.group == "weighted_fair":
            service += Fraction(1, self.policy.weights.get(source, 1))
            heapq.heappush(state.turns, (service, state.next_serial(), source))
        else:
            state.rotation.append(source)
        state.depth -= 1
        state.gate = now + self._interval
        return entry[-1]

    def pop(self, queue_name: str, timeout: float = 0.0) -> bytes | None:
        timeout = normalize_queue_timeout(timeout)
        self.bind(queue_name)
        deadline = monotonic_ns() + _duration(timeout)
        with self._changed:
            while not self._closing:
                state = self._state
                now = monotonic_ns()
                self._release(state, now)
                if state.groups and now >= state.gate:
                    return self._dispatch(state, now)
                if now >= deadline:
                    break
                wake = deadline
                if state.groups:
                    wake = min(wake, state.gate)
                elif state.delayed:
                    wake = min(wake, max(state.gate, state.delayed[0][0]))
                self._changed.wait(min((wake - now) / _NS, threading.TIMEOUT_MAX))
        return None

    def queue_len(self, queue_name: str) -> int:
        self.bind(queue_name)
        with self._changed:
            return self._state.depth

    def clear(self, queue_name: str) -> None:
        self.bind(queue_name)
        with self._changed:
            self._state = _State()
            self._changed.notify_all()

    def open(self) -> None:
        with self._changed:
            self._closing = False

    def _recover_atomic_pop(
        self, queue_name: str, item: bytes, priority: float
    ) -> None:
        """An admitted delivery may return until the queue finishes draining."""
        self.bind(queue_name)
        priority = normalize_finite_number(priority, "priority")
        with self._changed:
            self._ready(self._state, "default", monotonic_ns(), priority, item)
            self._state.depth += 1
            self._changed.notify_all()

    def begin_close(self) -> None:
        with self._changed:
            self._closing = True
            self._changed.notify_all()

    def close(self) -> None:
        with self._changed:
            self.begin_close()
            self._state = _State()

    def _signature(self) -> list[Any]:
        return [
            self.policy.group,
            self.policy.order,
            dict(self.policy.weights),
            self.policy.aging_seconds,
            self._default,
            self._interval,
        ]

    def snapshot(self) -> bytes | None:
        with self._changed:
            state = self._state
            now = monotonic_ns()
            self._release(state, now)
            gate = max(0, state.gate - now)
            if not state.depth and not gate:
                return None
            ready = [
                (seq, source, when, priority, item)
                for source, bucket in state.groups.items()
                for _, seq, when, priority, item in bucket
            ]
            held = state.delayed.copy()
            turns = state.turns.copy()
            rotation = list(state.rotation)
        return json.dumps(
            {
                "version": 1,
                "strategy": "composite",
                "policy": self._signature(),
                "gate": gate,
                "ready": [
                    [
                        source,
                        now - when,
                        priority,
                        base64.b64encode(item).decode("ascii"),
                    ]
                    for _, source, when, priority, item in sorted(ready)
                ],
                "held": [
                    [
                        source,
                        due - now,
                        priority,
                        base64.b64encode(item).decode("ascii"),
                    ]
                    for due, _, source, priority, item in sorted(held)
                ],
                "rotation": rotation,
                "turns": [
                    [source, service.numerator, service.denominator]
                    for service, _, source in sorted(turns)
                ],
            },
            separators=(",", ":"),
        ).encode()

    def _recover(self, data: dict[str, Any], now: int) -> _State:
        if (
            data["strategy"] != "composite"
            or type(data["version"]) is not int
            or data["version"] != 1
            or json.dumps(data["policy"], sort_keys=True)
            != json.dumps(self._signature(), sort_keys=True)
            or type(data["gate"]) is not int
            or not 0 <= data["gate"] <= self._interval
            or any(
                type(data[key]) is not list
                for key in ("ready", "held", "rotation", "turns")
            )
        ):
            raise ValueError
        state = _State(gate=now + data["gate"])
        for key in ("ready", "held"):
            for row in data[key]:
                if type(row) is not list:
                    raise ValueError
                source, offset, priority, raw = row
                if (
                    type(source) is not str
                    or (self.policy.group == "global" and source != "default")
                    or type(offset) is not int
                    or offset < 0
                    or type(raw) is not str
                ):
                    raise ValueError
                priority = normalize_finite_number(priority, "priority")
                item = base64.b64decode(raw, validate=True)
                if key == "ready":
                    self._ready(state, source, now - offset, priority, item)
                else:
                    heapq.heappush(
                        state.delayed,
                        (now + offset, state.next_serial(), source, priority, item),
                    )
                state.depth += 1
        if self.policy.group == "weighted_fair":
            if data["rotation"]:
                raise ValueError
            state.turns.clear()
            for source, num, den in data["turns"]:
                if (
                    type(source) is not str
                    or type(num) is not int
                    or type(den) is not int
                    or num < 0
                    or den <= 0
                ):
                    raise ValueError
                heapq.heappush(
                    state.turns, (Fraction(num, den), state.next_serial(), source)
                )
            sources = [turn[-1] for turn in state.turns]
        else:
            if data["turns"]:
                raise ValueError
            sources = data["rotation"]
            state.rotation = deque(sources)
        if len(sources) != len(state.groups) or set(sources) != set(state.groups):
            raise ValueError
        return state

    def restore(self, state: bytes | None) -> None:
        if state is None:
            return
        try:
            recovered = self._recover(json.loads(state.decode()), monotonic_ns())
        except Exception:
            raise QueueStrategyRestoreError() from None
        with self._changed:
            self._state = recovered
            self._changed.notify_all()
