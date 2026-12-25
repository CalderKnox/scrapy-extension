"""Tests for PriorityQueueStrategy — strategy-layer priority via N physical buckets.

Covers:
- Arbitrary signed Scrapy priority → level mapping
- Saturation at the configured high/low buckets
- Pop scans p0..p(N-1), returns first non-empty
- Only the unspent timeout can be used to wait on level 0 after an empty scan
- queue_len sums all levels
- clear clears all levels
- snapshot/restore ABC defaults (None / no-op — state is backend-side)
- Config validation: levels >= 1
"""

from __future__ import annotations

import math
from unittest.mock import MagicMock

import pytest

import scrapy_extension.queue.strategies.priority as priority_module
from scrapy_extension.exceptions import ConfigurationError
from scrapy_extension.queue.strategies.priority import PriorityQueueStrategy


def _strategy(levels: int = 3) -> tuple[PriorityQueueStrategy, MagicMock]:
    """Build a strategy with a mocked ConnectionManager + QueueBackend."""
    cm = MagicMock(name="ConnectionManager")
    qb = MagicMock(name="QueueBackend")
    qb.pop.return_value = None
    cm.get_queue_backend.return_value = qb
    return PriorityQueueStrategy(cm, levels=levels), qb


@pytest.mark.parametrize("backend_type", ["kafka", "rocketmq"])
def test_multi_topic_backends_are_rejected_before_bucket_scanning(backend_type):
    """A single consumer cannot preserve bucket isolation across topic switches."""
    cm = MagicMock(name="ConnectionManager")
    cm.backend_type = backend_type

    with pytest.raises(ConfigurationError, match="passthrough"):
        PriorityQueueStrategy(cm)

    cm.get_queue_backend.assert_not_called()


def test_pop_with_ack_threads_backend_token_from_first_non_empty_bucket():
    """#28: pop_with_ack scans buckets via backend.pop_with_ack and returns
    (data, token) so MQ backends paired with the priority strategy keep
    per-message ack correlation (previously pop() returned data only → the
    scheduler saw token=None → silent at-least-once hazard under MQ)."""
    s, qb = _strategy(levels=3)
    qb.pop_with_ack.return_value = (b"item", "TOKEN-P0")
    data, token = s.pop_with_ack("q", 0.0)
    assert data == b"item"
    assert token == "TOKEN-P0"
    # First non-empty bucket (p0, highest priority) — does not scan further.
    qb.pop_with_ack.assert_called_once_with(s._bucket_queue("q", 0), 0.0)


def test_pop_with_ack_binds_token_to_physical_bucket_and_issuer():
    """Terminal handling must preserve both backend incarnation and bucket."""
    from scrapy_extension.backends.base import QueueBackend
    from scrapy_extension.queue.strategies.base import _BoundQueueAckToken

    class _TokenBackend(QueueBackend):
        def __init__(self) -> None:
            self.ack_calls: list[tuple[str, object]] = []

        def push(self, queue_name: str, item: bytes, priority: float = 0.0) -> None:
            del queue_name, item, priority

        def pop(self, queue_name: str, timeout: float = 0.0) -> bytes | None:
            del queue_name, timeout
            return None

        def pop_with_ack(
            self, queue_name: str, timeout: float = 0.0
        ) -> tuple[bytes | None, object | None]:
            del timeout
            return b"item", f"token:{queue_name}"

        def ack(self, queue_name: str, *, token: object | None = None) -> None:
            self.ack_calls.append((queue_name, token))

        def queue_len(self, queue_name: str) -> int:
            del queue_name
            return 0

        def clear_queue(self, queue_name: str) -> None:
            del queue_name

    backend = _TokenBackend()
    manager = MagicMock(name="ConnectionManager")
    manager.backend_type = "rabbitmq"
    manager.get_queue_backend.return_value = backend
    strategy = PriorityQueueStrategy(manager, levels=3, name_generation="legacy_v1")

    data, token = strategy.pop_with_ack("q")

    assert data == b"item"
    assert isinstance(token, _BoundQueueAckToken)
    assert token.backend is backend
    assert token.queue_name == "q:p0"
    token.ack()
    assert backend.ack_calls == [("q:p0", "token:q:p0")]


@pytest.fixture
def clock(monkeypatch):
    now = [100.0]
    monkeypatch.setattr(priority_module, "monotonic", lambda: now[0])
    return now


@pytest.mark.parametrize("method", ["pop", "pop_with_ack"])
def test_backend_acquisition_uses_the_same_budget_as_the_scan(clock, method):
    manager = MagicMock()
    backend = MagicMock()

    def acquire():
        clock[0] += 0.75
        return backend

    manager.get_queue_backend.side_effect = acquire
    strategy = PriorityQueueStrategy(manager, levels=1)
    empty = None if method == "pop" else (None, None)
    delivery = b"" if method == "pop" else (b"", None)
    poll = getattr(backend, method)
    poll.side_effect = [empty, delivery]

    assert getattr(strategy, method)("q", timeout=1.0) == delivery
    manager.get_queue_backend.assert_called_once_with()
    assert [call.args[1] for call in poll.call_args_list] == [0.0, 0.25]


@pytest.mark.parametrize("method", ["pop", "pop_with_ack"])
@pytest.mark.parametrize(
    ("probe_cost", "remaining"),
    [(0.0, 2.5), (0.75, 1.0), (1.25, 0.0), (1.5, 0.0)],
    ids=["instant", "partial", "at-deadline", "over-budget"],
)
def test_priority_scan_spends_the_blocking_budget(clock, method, probe_cost, remaining):
    s, qb = _strategy(levels=2)
    empty = None if method == "pop" else (None, None)
    delivery = b"arrived" if method == "pop" else (b"arrived", "token")
    calls = []

    def poll(name, wait):
        calls.append((name, wait))
        if wait > 0.0:
            return delivery
        clock[0] += probe_cost
        return empty

    getattr(qb, method).side_effect = poll
    result = getattr(s, method)("q", timeout=2.5)
    first = s._bucket_queue("q", 0)
    expected = [(first, 0.0), (s._bucket_queue("q", 1), 0.0)]
    if remaining > 0.0:
        expected.append((first, remaining))
    assert calls == expected
    assert result == (delivery if remaining > 0.0 else empty)


@pytest.mark.parametrize("method", ["pop", "pop_with_ack"])
@pytest.mark.parametrize(
    ("scan_end", "can_wait"),
    [
        (math.nextafter(100.1, -math.inf), True),
        (100.1, False),
        (math.nextafter(100.1, math.inf), False),
    ],
    ids=["just-before", "at-deadline", "just-after"],
)
def test_decimal_deadline_controls_the_priority_fallback(
    clock, method, scan_end, can_wait
):
    strategy, backend = _strategy(levels=2)
    empty = None if method == "pop" else (None, None)
    delivery = b"ready" if method == "pop" else (b"ready", "token")
    waits = []

    def poll(name, wait):
        waits.append(wait)
        clock[0] = scan_end
        return delivery if wait > 0.0 else empty

    getattr(backend, method).side_effect = poll
    result = getattr(strategy, method)("q", timeout=0.1)
    assert result == (delivery if can_wait else empty)
    assert waits[:2] == [0.0, 0.0]
    assert len(waits) == (3 if can_wait else 2)


@pytest.mark.parametrize("method", ["pop", "pop_with_ack"])
def test_expired_budget_still_checks_the_last_bucket(clock, method):
    s, qb = _strategy(levels=2)
    empty = None if method == "pop" else (None, None)
    delivery = b"ready" if method == "pop" else (b"ready", "token")

    def poll(name, wait):
        assert wait == 0.0
        if name == s._bucket_queue("q", 0):
            clock[0] += 2.0
            return empty
        return delivery

    getattr(qb, method).side_effect = poll
    assert getattr(s, method)("q", timeout=1.0) == delivery


@pytest.mark.parametrize(
    ("branch", "responses", "expected_level", "expected_timeout"),
    [
        (
            "bucket-scan",
            [(None, None), (None, "token-only")],
            1,
            0.0,
        ),
        (
            "blocking-fallback",
            [(None, None), (None, None), (None, "token-only")],
            0,
            2.5,
        ),
        (
            "post-block-rescan",
            [
                (None, None),
                (None, None),
                (None, None),
                (None, None),
                (None, "token-only"),
            ],
            1,
            0.0,
        ),
    ],
)
@pytest.mark.usefixtures("clock")
def test_pop_with_ack_preserves_token_only_delivery_from_every_branch(
    branch, responses, expected_level, expected_timeout
):
    """An empty broker payload is still a delivery when it carries a token."""
    del branch
    s, qb = _strategy(levels=2)
    qb.pop_with_ack.side_effect = responses

    assert s.pop_with_ack("q", timeout=2.5) == (None, "token-only")
    assert qb.pop_with_ack.call_count == len(responses)
    assert qb.pop_with_ack.call_args_list[-1].args == (
        s._bucket_queue("q", expected_level),
        expected_timeout,
    )


def test_pop_rechecks_lower_buckets_after_blocking_p0_timeout():
    """R75: after the blocking pop on p0 times out empty, pop must re-scan
    p0..p(N-1) non-blocking before returning None -- otherwise an item that
    arrived in a lower-priority bucket during the wait is missed until the next
    pop (violates QueueStrategy.pop's 'next ready item or None if empty')."""
    s, qb = _strategy(levels=3)
    # scan p0,p1,p2 (None,None,None) -> block p0 (None) -> re-scan p0 (None), p1 (b"X")
    qb.pop.side_effect = [None, None, None, None, None, b"X"]

    result = s.pop("q", timeout=2.5)

    assert result == b"X"
    assert qb.pop.call_count == 6
    assert qb.pop.call_args_list[5].args == (s._bucket_queue("q", 1), 0.0)


def test_pop_with_ack_rechecks_lower_buckets_after_blocking_p0_timeout():
    """R75 mirror: pop_with_ack re-scans p0..p(N-1) after the blocking p0 wait
    times out, so a lower-bucket arrival during the wait is returned with its
    ack token on the same call."""
    s, qb = _strategy(levels=3)
    qb.pop_with_ack.side_effect = [
        (None, None),  # scan p0
        (None, None),  # scan p1
        (None, None),  # scan p2
        (None, None),  # blocking p0 timeout
        (None, None),  # re-scan p0
        (b"X", "TOK"),  # re-scan p1 -> found
    ]

    data, token = s.pop_with_ack("q", timeout=2.5)

    assert (data, token) == (b"X", "TOK")
    assert qb.pop_with_ack.call_count == 6


def test_pop_with_ack_returns_tombstone_token_from_bucket_scan():
    """R133: a (None, token) delivery from the non-blocking bucket scan is a
    broker tombstone whose token BackendQueue._pop must settle -- the strategy
    returns it instead of swallowing it (a swallowed token pins the Kafka
    commit watermark at the tombstone offset forever)."""
    s, qb = _strategy(levels=3)
    qb.pop_with_ack.side_effect = [(None, "TOMB"), (b"X", "TOK"), (b"X", "TOK")]

    assert s.pop_with_ack("q", timeout=0.0) == (None, "TOMB")
    assert qb.pop_with_ack.call_count == 1


def test_pop_with_ack_returns_tombstone_token_from_blocking_p0_wait():
    """R133: the blocking p0 arm must propagate a (None, token) tombstone
    delivery for settlement instead of gating on data-only and re-scanning."""
    s, qb = _strategy(levels=3)
    qb.pop_with_ack.side_effect = [
        (None, None),  # scan p0
        (None, None),  # scan p1
        (None, None),  # scan p2
        (None, "TOMB"),  # blocking p0 -> tombstone delivery
        (None, None),  # (re-scan arms only run if the tombstone were swallowed)
        (None, None),
        (None, None),
    ]

    data, token = s.pop_with_ack("q", timeout=2.5)

    assert (data, token) == (None, "TOMB")
    assert qb.pop_with_ack.call_count == 4


# ---------------------------------------------------------------------------
# push — priority → level mapping
# ---------------------------------------------------------------------------


def test_push_highest_priority_goes_to_level_zero():
    """priority=1.0 → level 0 (popped first)."""
    s, qb = _strategy(levels=3)
    s.push("q", b"urgent", priority=1.0)
    qb.push.assert_called_once_with(s._bucket_queue("q", 0), b"urgent")


def test_push_default_priority_goes_to_middle_level():
    """Scrapy's default priority 0 maps to the neutral middle bucket."""
    s, qb = _strategy(levels=3)
    s.push("q", b"bulk", priority=0.0)
    qb.push.assert_called_once_with(s._bucket_queue("q", 1), b"bulk")


def test_push_mid_priority_goes_to_middle_level():
    """priority=0.5 → level 1 (middle of 3)."""
    s, qb = _strategy(levels=3)
    s.push("q", b"normal", priority=0.5)
    qb.push.assert_called_once_with(s._bucket_queue("q", 1), b"normal")


@pytest.mark.parametrize("levels", [2, 3, 4, 8, 256])
def test_fractional_priorities_cross_each_bucket_boundary_only_above_the_tie(levels):
    strategy, _ = _strategy(levels=levels)
    for level in range(1, levels):
        boundary = levels // 2 - level + 0.5
        assert strategy._level_for(math.nextafter(boundary, -math.inf)) == level
        assert strategy._level_for(boundary) == level
        assert strategy._level_for(math.nextafter(boundary, math.inf)) == level - 1


def test_direct_and_prepared_push_agree_just_above_negative_half_step():
    manager = MagicMock()
    strategy = PriorityQueueStrategy(manager, levels=3)
    priority = math.nextafter(-0.5, math.inf)
    middle = strategy._bucket_queue("q", 1)

    strategy.push("q", b"direct", priority=priority)
    strategy._prepare_push("q", priority=priority).commit(b"prepared")

    manager.get_queue_backend.return_value.push.assert_called_once_with(
        middle, b"direct"
    )
    manager._push_queue_with_durability.assert_called_once_with(
        middle, b"prepared", 0.0, require_durable=False
    )


def test_push_priority_above_one_clamps_to_level_zero():
    """Priorities above the three-bucket range saturate at the first bucket."""
    s, qb = _strategy(levels=3)
    s.push("q", b"x", priority=99.0)
    qb.push.assert_called_once_with(s._bucket_queue("q", 0), b"x")


def test_push_negative_priority_clamps_to_last_level():
    """Priorities below the three-bucket range saturate at the last bucket."""
    s, qb = _strategy(levels=3)
    s.push("q", b"x", priority=-5.0)
    qb.push.assert_called_once_with(s._bucket_queue("q", 2), b"x")


def test_omitted_priority_goes_to_middle_level():
    """Caller omitting priority uses Scrapy's neutral default 0."""
    s, qb = _strategy(levels=3)
    s.push("q", b"x")
    qb.push.assert_called_once_with(s._bucket_queue("q", 1), b"x")


def test_push_two_levels():
    """levels=2 splits at priority=0.5."""
    s, qb = _strategy(levels=2)
    s.push("q", b"high", priority=0.9)  # → level 0
    s.push("q", b"low", priority=0.1)  # → level 1
    assert qb.push.call_args_list[0].args == (s._bucket_queue("q", 0), b"high")
    assert qb.push.call_args_list[1].args == (s._bucket_queue("q", 1), b"low")


def test_scrapy_integer_priorities_are_centered_and_monotonic():
    """Scrapy priorities are arbitrary signed integers, with zero as default."""
    s, _ = _strategy(levels=3)

    assert s._level_for(10) == 0
    assert s._level_for(0) == 1
    assert s._level_for(-10) == 2
    assert [s._level_for(value) for value in (100, 1, 0, -1, -100)] == [
        0,
        0,
        1,
        2,
        2,
    ]


@pytest.mark.parametrize(
    "priority", [True, False, "5", float("nan"), float("inf"), float("-inf")]
)
def test_invalid_priority_is_rejected_before_bucket_selection(priority):
    """Direct strategy callers must not map invalid values to a priority bucket."""
    s, qb = _strategy(levels=3)

    with pytest.raises(ValueError, match="priority"):
        s.push("q", b"item", priority=priority)

    qb.push.assert_not_called()


@pytest.mark.parametrize("name_generation", [None, "v1", 7])
def test_name_generation_must_be_explicitly_supported(name_generation):
    cm = MagicMock(name="ConnectionManager")
    cm.backend_type = "redis"

    with pytest.raises(ValueError, match="name_generation"):
        PriorityQueueStrategy(cm, name_generation=name_generation)


def test_physical_name_helper_rejects_unknown_generation_before_backend_lookup():
    from scrapy_extension.queue.strategies._names import physical_strategy_queue_name

    cm = MagicMock(name="ConnectionManager")

    with pytest.raises(ValueError, match="name_generation"):
        physical_strategy_queue_name(
            cm,
            queue_name="jobs",
            namespace="priority",
            discriminator="0",
            legacy_name="jobs:p0",
            name_generation="v1",
        )

    cm.backend_type = "redis"
    cm.get_queue_backend.assert_not_called()


def test_v2_fanout_name_is_distinct_from_literal_passthrough_queue():
    cm = MagicMock(name="ConnectionManager")
    cm.backend_type = "redis"
    cm.get_queue_backend.return_value = MagicMock()
    strategy = PriorityQueueStrategy(cm, levels=3)

    generated = strategy._bucket_queue("jobs", 0)

    assert generated.startswith("scrapyext-v2-priority-")
    assert generated != "jobs:p0"


def test_legacy_fanout_name_requires_explicit_generation():
    cm = MagicMock(name="ConnectionManager")
    cm.backend_type = "redis"
    cm.get_queue_backend.return_value = MagicMock()

    current = PriorityQueueStrategy(cm, levels=1)
    legacy = PriorityQueueStrategy(cm, levels=1, name_generation="legacy_v1")

    assert current._bucket_queue("jobs", 0) != legacy._bucket_queue("jobs", 0)
    assert legacy._bucket_queue("jobs", 0) == "jobs:p0"


def test_v2_namespaces_cannot_cross_collide_between_fanout_strategies():
    from scrapy_extension.queue.strategies.work_stealing import (
        WorkStealingQueueStrategy,
    )

    cm = MagicMock(name="ConnectionManager")
    cm.backend_type = "redis"
    cm.get_queue_backend.return_value = MagicMock()
    priority = PriorityQueueStrategy(cm, levels=1)
    worker = WorkStealingQueueStrategy(cm, worker_id="0")

    assert priority._bucket_queue("jobs", 0) != worker._own_queue("jobs")


def test_derived_bucket_names_are_backend_portable_and_collision_resistant():
    """Strategy-created names must not introduce Kafka-invalid ``:`` separators."""
    from scrapy_extension.backends.kafka import _validate_topic_name
    from scrapy_extension.core.types import validate_key_name as _validate_key_name

    s, _ = _strategy(levels=3)
    names = {s._bucket_queue("jobs:tenant-a", level) for level in range(3)}

    assert len(names) == 3
    for name in names:
        _validate_key_name(name, "queue_name")
        _validate_topic_name(name)


# ---------------------------------------------------------------------------
# pop — scan high → low, blocking fallback
# ---------------------------------------------------------------------------


def test_pop_returns_from_highest_non_empty_level():
    """p0 empty, p1 has item → returns p1's item after scanning p0."""
    s, qb = _strategy(levels=3)
    qb.pop.side_effect = [None, b"from-p1", None]
    item = s.pop("q")
    assert item == b"from-p1"
    # Scanned p0 (None), then p1 (hit) — stopped, didn't check p2.
    assert qb.pop.call_count == 2
    assert qb.pop.call_args_list[0].args == (s._bucket_queue("q", 0), 0.0)
    assert qb.pop.call_args_list[1].args == (s._bucket_queue("q", 1), 0.0)


def test_compatible_backend_keeps_published_bucket_name():
    """A rolling upgrade reads and writes the existing ``q:pN`` queue in place."""
    cm = MagicMock(name="ConnectionManager")
    cm.backend_type = "redis"
    qb = MagicMock(name="QueueBackend")
    cm.get_queue_backend.return_value = qb
    qb.pop.return_value = b"legacy"
    s = PriorityQueueStrategy(cm, levels=3, name_generation="legacy_v1")

    assert s._bucket_queue("q", 0) == "q:p0"
    assert s.pop("q") == b"legacy"
    qb.pop.assert_called_once_with("q:p0", 0.0)


def test_pop_with_ack_from_published_bucket_preserves_token():
    cm = MagicMock(name="ConnectionManager")
    cm.backend_type = "redis"
    qb = MagicMock(name="QueueBackend")
    qb.pop_with_ack.return_value = (b"legacy", "legacy-token")
    cm.get_queue_backend.return_value = qb
    s = PriorityQueueStrategy(cm, levels=1, name_generation="legacy_v1")

    assert s.pop_with_ack("q") == (b"legacy", "legacy-token")
    qb.pop_with_ack.assert_called_once_with("q:p0", 0.0)


def test_pop_never_probes_legacy_bucket_name_on_sqs():
    """Colon-based legacy names were invalid on SQS and must not be resolved."""
    cm = MagicMock(name="ConnectionManager")
    cm.backend_type = "sqs"
    qb = MagicMock(name="QueueBackend")
    qb.pop.return_value = None
    cm.get_queue_backend.return_value = qb
    s = PriorityQueueStrategy(cm, levels=2)

    assert s.pop("q") is None
    assert [call.args[0] for call in qb.pop.call_args_list] == [
        s._bucket_queue("q", 0),
        s._bucket_queue("q", 1),
    ]


def test_rabbitmq_uses_portable_name_only_when_legacy_name_cannot_exist():
    cm = MagicMock(name="ConnectionManager")
    cm.backend_type = "rabbitmq"
    cm.get_queue_backend.return_value = MagicMock()
    s = PriorityQueueStrategy(cm, levels=1)
    overlong_queue = "q" * 253

    physical = s._bucket_queue(overlong_queue, 0)

    assert physical != f"{overlong_queue}:p0"
    assert len(physical.encode()) <= 255


def test_colon_bearing_queue_name_keeps_published_bucket_name():
    """R138: priority discriminators are digits, so a colon-bearing queue name
    keeps the legacy ``{queue}:p{level}`` bucket name (backlog compat)."""
    cm = MagicMock(name="ConnectionManager")
    cm.backend_type = "redis"
    cm.get_queue_backend.return_value = MagicMock()
    s = PriorityQueueStrategy(cm, levels=3, name_generation="legacy_v1")

    assert s._bucket_queue("jobs:a", 1) == "jobs:a:p1"


@pytest.mark.parametrize("method", ["pop", "pop_with_ack"])
def test_zero_timeout_scans_once_without_reading_the_clock(monkeypatch, method):
    s, qb = _strategy(levels=3)
    clock = MagicMock()
    monkeypatch.setattr(priority_module, "monotonic", clock)
    empty = None if method == "pop" else (None, None)
    poll = getattr(qb, method)
    poll.return_value = empty

    assert getattr(s, method)("q", timeout=0.0) == empty
    assert [call.args for call in poll.call_args_list] == [
        (s._bucket_queue("q", level), 0.0) for level in range(3)
    ]
    clock.assert_not_called()


@pytest.mark.parametrize("method", ["pop", "pop_with_ack"])
def test_empty_blocking_wait_gets_one_zero_wait_rescan(clock, method):
    s, qb = _strategy(levels=2)
    empty = None if method == "pop" else (None, None)
    calls = []

    def poll(name, wait):
        calls.append((name, wait))
        clock[0] += wait or 0.25
        return empty

    getattr(qb, method).side_effect = poll
    assert getattr(s, method)("q", timeout=2.5) == empty
    first, second = (s._bucket_queue("q", level) for level in range(2))
    assert calls == [
        (first, 0.0),
        (second, 0.0),
        (first, 2.0),
        (first, 0.0),
        (second, 0.0),
    ]


def test_pop_skip_blocking_when_scan_finds_item():
    """If the non-blocking scan finds an item, NO blocking pop follows."""
    s, qb = _strategy(levels=2)
    qb.pop.side_effect = [b"fast"]
    s.pop("q", timeout=10.0)
    assert qb.pop.call_count == 1  # found in p0, no blocking fallback


# ---------------------------------------------------------------------------
# queue_len, clear
# ---------------------------------------------------------------------------


def test_queue_len_sums_all_levels():
    s, qb = _strategy(levels=3)
    qb.queue_len.side_effect = [10, 20, 30]
    assert s.queue_len("q") == 60
    assert qb.queue_len.call_args_list[0].args == (s._bucket_queue("q", 0),)
    assert qb.queue_len.call_args_list[2].args == (s._bucket_queue("q", 2),)


def test_queue_len_and_clear_use_one_published_bucket_on_compatible_backend():
    cm = MagicMock(name="ConnectionManager")
    cm.backend_type = "redis"
    qb = MagicMock(name="QueueBackend")
    qb.queue_len.return_value = 5
    cm.get_queue_backend.return_value = qb
    s = PriorityQueueStrategy(cm, levels=1, name_generation="legacy_v1")

    assert s.queue_len("q") == 5
    s.clear("q")
    expected = ["q:p0"]
    assert [call.args[0] for call in qb.queue_len.call_args_list] == expected
    assert [call.args[0] for call in qb.clear_queue.call_args_list] == expected


def test_clear_clears_all_levels():
    s, qb = _strategy(levels=3)
    s.clear("q")
    assert qb.clear_queue.call_count == 3
    cleared = [c.args[0] for c in qb.clear_queue.call_args_list]
    assert cleared == [s._bucket_queue("q", level) for level in range(3)]


# ---------------------------------------------------------------------------
# snapshot / restore — ABC defaults (no in-process state)
# ---------------------------------------------------------------------------


def test_snapshot_returns_none():
    s, _ = _strategy()
    assert s.snapshot() is None


def test_restore_is_noop():
    s, _ = _strategy()
    s.restore(b"anything")  # no crash
    s.restore(None)


# ---------------------------------------------------------------------------
# config validation
# ---------------------------------------------------------------------------


def test_levels_zero_raises_value_error():
    with pytest.raises(ValueError, match="levels must be an integer"):
        _strategy(levels=0)


def test_levels_negative_raises_value_error():
    with pytest.raises(ValueError, match="levels must be an integer"):
        _strategy(levels=-1)


@pytest.mark.parametrize("levels", [True, 1.5, 257])
def test_levels_rejects_non_integer_and_unbounded_fanout(levels):
    with pytest.raises(ValueError, match="levels must be an integer"):
        _strategy(levels=levels)


def test_levels_one_routes_everything_to_p0():
    """Edge: levels=1 collapses to a single bucket — degenerate but valid."""
    s, qb = _strategy(levels=1)
    s.push("q", b"x", priority=1.0)
    s.push("q", b"y", priority=0.0)
    assert all(
        c.args == (s._bucket_queue("q", 0), expected)
        for c, expected in zip(qb.push.call_args_list, [b"x", b"y"], strict=True)
    )


@pytest.mark.parametrize("priority", [float("nan"), float("inf"), float("-inf")])
def test_non_finite_priority_is_rejected(priority: float):
    s, qb = _strategy(levels=3)

    with pytest.raises(ValueError, match="priority must be finite"):
        s.push("q", b"item", priority=priority)

    qb.push.assert_not_called()
