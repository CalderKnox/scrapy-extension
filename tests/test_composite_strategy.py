"""Reference-model and lifecycle checks for local composite scheduling."""

from __future__ import annotations

import json
import random
from fractions import Fraction
from unittest.mock import MagicMock

import pytest
from scrapy.settings import Settings

from scrapy_extension.exceptions import ConfigurationError, QueueError
from scrapy_extension.queue.strategies import (
    CompositePolicy,
    CompositeQueueStrategy,
    QueueStrategyRestoreError,
    composite,
)
from scrapy_extension.schedule._queue_config import _QueueComponentConfig


@pytest.mark.parametrize("group", ["global", "round_robin", "weighted_fair"])
@pytest.mark.parametrize("order", ["fifo", "lifo", "priority", "aging_priority"])
def test_reference_trace(monkeypatch, group, order):
    now = 0
    monkeypatch.setattr(composite, "monotonic_ns", lambda: now * 10**9)
    weights = {"a": 3, "b": 2} if group == "weighted_fair" else {}
    policy = CompositePolicy(group, order, weights)
    queue = CompositeQueueStrategy(MagicMock(), policy=policy, min_interval=2)
    rng = random.Random(184)
    waiting = []
    ready = {}
    service = {}
    gate = 0
    for step in range(550):
        now += rng.randrange(3) if step < 300 else 3
        pushing = step < 300 and rng.random() < 0.53
        if pushing:
            source = rng.choice("abc")
            delay = rng.randrange(5)
            priority = rng.randrange(-4, 5)
            item = str(step).encode()
            queue.push("q", item, source=source, delay=delay, priority=priority)
            waiting.append(
                (
                    now + delay,
                    step,
                    "default" if group == "global" else source,
                    priority,
                    item,
                )
            )
        for row in sorted(waiting):
            if row[0] > now:
                break
            waiting.remove(row)
            name = row[2]
            if name not in ready:
                service[name] = min(service.values(), default=Fraction(0))
                ready[name] = []
            ready[name].append(row)
        if not pushing:
            expected = None
            if now >= gate and ready:
                name = min(service, key=service.get) if weights else next(iter(service))
                bucket = ready[name]
                if order in ("priority", "aging_priority"):
                    chosen = max(
                        bucket,
                        key=lambda r: (
                            r[3] + (now - r[0] if order == "aging_priority" else 0)
                        ),
                    )
                else:
                    chosen = bucket[0 if order == "fifo" else -1]
                bucket.remove(chosen)
                expected = chosen[-1]
                previous = service.pop(name)
                if bucket:
                    service[name] = previous + Fraction(1, weights.get(name, 1))
                else:
                    del ready[name]
                gate = now + 2
            assert queue.pop("q") == expected
        if step % 23 == 0:
            snapshot = queue.snapshot()
            queue = CompositeQueueStrategy(MagicMock(), policy=policy, min_interval=2)
            queue.restore(snapshot)
        assert queue.queue_len("q") == len(waiting) + sum(map(len, ready.values()))
    assert not queue.queue_len("q")


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("GROUP", "wrong"),
        ("ORDER", "random"),
        ("WEIGHTS", {"a": 1}),
        ("AGING_SECONDS", 2),
        ("AGING_SECONDS", 0),
    ],
)
def test_invalid_settings(key, value):
    name = "SCRAPY_QUEUE_COMPOSITE_" + key
    settings = Settings({"SCRAPY_QUEUE_STRATEGY": "composite", name: value})
    with pytest.raises(ConfigurationError, match=name):
        _QueueComponentConfig.from_early_settings(settings).with_strategy_settings(
            settings
        )


@pytest.mark.parametrize("weight", [0, -1, True, 1.5, "1"])
def test_invalid_weight(weight):
    with pytest.raises(ValueError, match="WEIGHTS"):
        CompositePolicy("weighted_fair", weights={"a": weight})


def test_weighted_share_and_atomic_restore():
    queue = CompositeQueueStrategy(
        MagicMock(), policy=CompositePolicy("weighted_fair", weights={"a": 3})
    )
    for _ in range(50):
        for name in "ab":
            queue.push("q", name.encode(), source=name)
    assert [queue.pop("q") for _ in range(40)].count(b"a") == 30
    original = queue.snapshot()
    for key, value in [
        ("version", 2),
        ("policy", []),
        ("turns", []),
        ("ready", [["a", 0, 0, "???"]]),
    ]:
        with pytest.raises(QueueStrategyRestoreError):
            queue.restore(json.dumps({**json.loads(original), key: value}).encode())
        assert queue.queue_len("q") == 60
    queue.clear("q")
    assert queue.snapshot() is None
    with pytest.raises(QueueError, match="durable"):
        queue._prepare_push("q").commit(b"x", require_durable=True)
    assert queue.queue_len("q") == 0


def test_relative_time_and_close(monkeypatch, caplog):
    now = 0
    monkeypatch.setattr(composite, "monotonic_ns", lambda: now * 10**9)
    queue = CompositeQueueStrategy(
        MagicMock(), default_delay=2, min_interval=3, max_held=1
    )
    for name in (b"a", b"b", b"c"):
        queue.push("q", name)
    assert caplog.text.count("max_held") == 1
    assert queue.pop("q") is None
    now = 2
    assert queue.pop("q") == b"a"
    queue.push("q", b"d", delay=10)
    queue.begin_close()
    saved = queue.snapshot()
    queue.close()
    assert queue.queue_len("q") == 0
    now = 100
    queue.open()
    queue.restore(saved)
    assert queue.pop("q") is None
    now = 103
    assert queue.pop("q") == b"b"
    now = 106
    assert queue.pop("q") == b"c"
    now = 109
    assert queue.pop("q") is None
    now = 110
    assert queue.pop("q") == b"d"


def test_timeout_and_delayed_wake():
    queue = CompositeQueueStrategy(MagicMock())
    assert queue.pop("q", timeout=0.001) is None
    queue.push("q", b"a", delay=0.001)
    assert queue.pop("q", timeout=1) == b"a"


def test_fractional_boundaries_and_stable_aging(monkeypatch):
    now = 0
    monkeypatch.setattr(composite, "monotonic_ns", lambda: now)
    queue = CompositeQueueStrategy(
        MagicMock(),
        policy=CompositePolicy(order="aging_priority", aging_seconds=0.1),
        min_interval=0.1,
    )
    queue.push("q", b"old")
    queue.push("q", b"delayed", delay=0.1, priority=1)
    now = 100_000_000
    queue.push("q", b"new", priority=1)
    assert queue.pop("q") == b"old"
    now += 99_999_999
    assert queue.pop("q") is None
    now += 1
    assert queue.pop("q") == b"delayed"
    now += 100_000_000
    assert queue.pop("q") == b"new"


def test_warning_failure_preserves_accepted_items(monkeypatch):
    monkeypatch.setattr(composite, "monotonic_ns", lambda: 0)
    warning = MagicMock(side_effect=RuntimeError("logging failed"))
    monkeypatch.setattr(composite.logger, "warning", warning)
    queue = CompositeQueueStrategy(MagicMock(), max_held=1)
    for item in (b"a", b"b", b"c"):
        queue.push("q", item, delay=1)
    warning.assert_called_once()
    monkeypatch.setattr(composite, "monotonic_ns", lambda: 10**9)
    assert [queue.pop("q") for _ in range(4)] == [b"a", b"b", b"c", None]


def test_policy_validation_does_not_call_input_protocols():
    class Hostile:
        def __bool__(self):
            raise AssertionError

        def __getattribute__(self, name):
            raise AssertionError

        def __repr__(self):
            raise AssertionError

    class Derived(CompositePolicy):
        pass

    for invalid in (False, 0, {}, "SECRET", Hostile(), Derived()):
        with pytest.raises(ValueError, match="^policy must be a CompositePolicy$"):
            CompositeQueueStrategy(MagicMock(), policy=invalid)

    policy = CompositePolicy("round_robin")
    assert CompositeQueueStrategy(MagicMock(), policy=policy).policy is policy
    assert CompositeQueueStrategy(MagicMock(), policy=None).policy == CompositePolicy()
