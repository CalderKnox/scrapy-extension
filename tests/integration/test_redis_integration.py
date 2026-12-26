"""Redis integration tests (R2-A4 foundation).

These tests exercise ``RedisBackend`` against a **real** Redis instance. They
exist because mock-based tests provably cannot verify the contracts that
matter most on this backend:

- R1-P0-1 / R5 / R6 — ZSET member collision, Lua push/pop atomicity, FIFO
  within a priority bucket. Mocks return whatever the test sets up; a
  regression in the Lua script or the hash-tagged key layout is invisible
  to them (the R31-R34 arc showed mocks can even codify the *wrong*
  contract).
- R31 — ``SetBackend.add`` returns False for "already existed" vs raises on
  error. A mock can't distinguish a real ``sadd`` result from a stub.
- R32 / R33 — ``retrieve``/``exists`` returning None/False means "absent",
  not "errored". Only a real Redis round-trip pins that.
- R5 — ``ttl()`` semantics (None for missing / no-TTL, positive int with TTL).

Running
-------
Skipped by default. To run, point at a Redis you don't mind a few throwaway
``inttest:*`` keys landing in and set the integration-tier gate::

    SCRAPY_TEST_INTEGRATION=1 SCRAPY_TEST_REDIS_URL=redis://localhost:6379/0 \
      uv run --no-sync pytest tests/integration -q \\
        --allow-hosts=localhost,127.0.0.1,::1

Each test uses a UUID-prefixed key namespace so concurrent runs and leftover
data don't interfere.
"""

from __future__ import annotations

import os
import threading
import time
import uuid
from urllib.parse import unquote, urlparse

import pytest

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        not os.environ.get("SCRAPY_TEST_REDIS_URL"),
        reason=(
            "Set SCRAPY_TEST_REDIS_URL (e.g. redis://localhost:6379/0) to run "
            "Redis integration tests against a live instance."
        ),
    ),
]


def _settings_from_url(url: str, *, namespace: str):  # type: ignore[no-untyped-def]
    """Build a RedisSettings from a redis:// URL via stdlib urlparse.

    Kept dependency-free (no redis-py ``parse_url``) so the module imports
    even when the redis extra isn't installed — it skips before any redis
    call is made.
    """
    from pydantic import SecretStr

    from scrapy_extension.settings.redis import RedisSettings

    parsed = urlparse(url)
    db_raw = parsed.path.lstrip("/") or "0"
    return RedisSettings(
        host=parsed.hostname or "localhost",
        port=parsed.port or 6379,
        db=int(db_raw),
        # urlparse returns '' (not None) for a password-only URL like
        # redis://:secret@host — coerce to None so redis-py doesn't AUTH with
        # an empty username (treated differently from no-username). Both
        # userinfo components are percent-encoded per RFC 3986 and must be
        # decoded before reaching redis-py.
        username=unquote(parsed.username) if parsed.username else None,
        password=(SecretStr(unquote(parsed.password)) if parsed.password else None),
        socket_timeout=5.0,
        socket_connect_timeout=5.0,
        namespace=namespace,
    )


@pytest.fixture(scope="module")
def redis_backend():  # type: ignore[no-untyped-def]
    """Connect a RedisBackend once per module; disconnect on teardown."""
    from scrapy_extension.backends.redis import RedisBackend

    backend = RedisBackend(
        _settings_from_url(
            os.environ["SCRAPY_TEST_REDIS_URL"],
            namespace=f"inttest-{uuid.uuid4().hex}",
        )
    )
    backend.connect()
    yield backend
    backend.disconnect()


@pytest.fixture
def unique_prefix() -> str:
    """UUID-prefixed namespace so tests can't collide with each other or stale data."""
    return f"inttest:{uuid.uuid4().hex}"


def test_push_pop_round_trip_no_collision(redis_backend, unique_prefix):
    """R1-P0-1 / R5 / R6: identical-byte items must NOT collide in the ZSET.

    The pre-R1 bug used raw item bytes as the ZSET member, so two identical
    payloads silently deduped to one (data loss). The Lua push (R6) uses an
    INCR counter + uuid member + sidecar hash so every push is distinct.
    Only a real ZADD/HGET round-trip can catch a regression here.
    """
    queue = f"{unique_prefix}:queue"
    payload = b"x" * 32  # identical bytes — would have collided pre-R1
    n = 50

    for _ in range(n):
        redis_backend.push(queue, payload, priority=1.0)

    assert redis_backend.queue_len(queue) == n
    popped = [redis_backend.pop(queue, timeout=0.0) for _ in range(n)]
    assert all(item == payload for item in popped)
    assert redis_backend.pop(queue, timeout=0.0) is None  # fully drained
    assert redis_backend.queue_len(queue) == 0


def test_same_priority_fifo(redis_backend, unique_prefix):
    """R6: same-priority items pop in insertion order (INCR counter tiebreak).

    Pre-R6 the member was a random uuid, so same-score items came out in
    lexicographic-uuid order (effectively random) — FIFO within a priority
    bucket was violated.
    """
    queue = f"{unique_prefix}:fifo"
    items = [b"first", b"second", b"third"]
    try:
        for item in items:
            redis_backend.push(queue, item, priority=5.0)

        popped = [redis_backend.pop(queue, timeout=0.0) for _ in items]
        assert popped == items
    finally:
        redis_backend.clear_queue(queue)


def test_priority_ordering(redis_backend, unique_prefix):
    """Higher priority pops first (ZPOPMIN on score)."""
    queue = f"{unique_prefix}:prio"
    try:
        redis_backend.push(queue, b"low", priority=1.0)
        redis_backend.push(queue, b"high", priority=10.0)
        redis_backend.push(queue, b"mid", priority=5.0)

        assert redis_backend.pop(queue, timeout=0.0) == b"high"
    finally:
        redis_backend.clear_queue(queue)


@pytest.mark.parametrize("method", ["pop", "pop_with_ack"])
def test_pop_skips_stale_members_before_one_live_delivery(
    redis_backend, unique_prefix, method
):
    """A nonblocking probe must not mistake a missing hash field for an empty queue."""
    queue = f"{unique_prefix}:stale"
    try:
        redis_backend.push(queue, b"later", priority=1)
        redis_backend.push(queue, b"", priority=2)
        redis_backend.client.zadd(
            redis_backend._queue_key(queue), {f"missing-{i}": -3 for i in range(15)}
        )

        result = getattr(redis_backend, method)(queue)
        assert result == (b"" if method == "pop" else (b"", None))
        assert redis_backend.queue_len(queue) == 1
        assert redis_backend.pop(queue) == b"later"
        assert redis_backend.client.exists(redis_backend._payload_key(queue)) == 0
    finally:
        redis_backend.clear_queue(queue)


@pytest.mark.parametrize("live_tail", [False, True])
def test_pop_bounds_orphan_cleanup_without_reporting_a_false_empty(
    redis_backend, unique_prefix, live_tail
):
    from scrapy_extension.exceptions import QueueError

    queue = f"{unique_prefix}:limit"
    try:
        redis_backend.client.zadd(
            redis_backend._queue_key(queue), {f"missing-{i}": -1 for i in range(16)}
        )
        if live_tail:
            redis_backend.push(queue, b"intact")
            with pytest.raises(QueueError, match="orphan cleanup limit"):
                redis_backend.pop(queue, timeout=1.0)
            assert redis_backend.queue_len(queue) == 1
            assert redis_backend.pop(queue) == b"intact"
        else:
            assert redis_backend.pop(queue) is None
        assert redis_backend.queue_len(queue) == 0
    finally:
        redis_backend.clear_queue(queue)


def test_pop_restores_member_on_wrong_payload_key_type(redis_backend, unique_prefix):
    """A hash read error is not evidence that a payload is missing."""
    from scrapy_extension.exceptions import QueueError

    queue = f"{unique_prefix}:wrong-type"
    client = redis_backend.client
    items = redis_backend._queue_key(queue)
    payload = redis_backend._payload_key(queue)
    try:
        client.zadd(items, {"member": -3.25})
        client.set(payload, b"not-a-hash")
        with pytest.raises(QueueError, match="structural corruption"):
            redis_backend.pop_with_ack(queue, timeout=1.0)
        assert client.zrange(items, 0, -1, withscores=True) == [(b"member", -3.25)]
        assert client.get(payload) == b"not-a-hash"
    finally:
        redis_backend.clear_queue(queue)


def test_set_add_duplicate_contract(redis_backend, unique_prefix):
    """R31: add() returns True (new), then False (duplicate); contains honored.

    R31 fixed Redis's ``except RedisError: return False`` which had conflated
    network errors with "already existed". A real ``sadd`` pins the contract:
    first add returns 1 (→ True), second returns 0 (→ False), no exception.
    """
    key = f"{unique_prefix}:set"
    fingerprint = b"request-fingerprint-abc"

    try:
        assert redis_backend.add(key, fingerprint) is True
        assert redis_backend.contains(key, fingerprint) is True
        assert redis_backend.add(key, fingerprint) is False  # duplicate
        assert redis_backend.set_len(key) == 1
    finally:
        redis_backend.clear_set(key)


def test_storage_contract(redis_backend, unique_prefix):
    """R32/R33: store/retrieve round-trip; exists; delete; retrieve-after-delete None.

    R32/R33 fixed retrieve()/exists() returning None/False on backend errors
    (which made callers overwrite existing keys during network blips). A real
    round-trip pins "None means absent, not errored".
    """
    key = f"{unique_prefix}:kv"
    payload = b'{"item": 1, "ts": "2026-06-18"}'

    try:
        assert redis_backend.exists(key) is False
        redis_backend.store(key, payload)
        assert redis_backend.exists(key) is True
        assert redis_backend.retrieve(key) == payload

        assert redis_backend.delete(key) is True
        assert redis_backend.retrieve(key) is None
        assert redis_backend.exists(key) is False
    finally:
        redis_backend.delete(key)


def test_ttl_contract(redis_backend, unique_prefix):
    """R5: ttl() returns a positive int with a TTL, None without one.

    R5 fixed Redis returning -1 for both "expired" and "missing" — the
    contract is None for missing/no-TTL, positive seconds remaining with a TTL.
    """
    with_ttl = f"{unique_prefix}:ttl"
    no_ttl = f"{unique_prefix}:persistent"

    try:
        redis_backend.store(with_ttl, b"x", ttl=300)
        redis_backend.store(no_ttl, b"y")  # persisted, no expiry

        remaining = redis_backend.ttl(with_ttl)
        assert isinstance(remaining, int)
        assert 0 < remaining <= 300
        assert redis_backend.ttl(no_ttl) is None  # no TTL set → None, not -1
    finally:
        redis_backend.delete(with_ttl)
        redis_backend.delete(no_ttl)


def test_same_logical_name_coexists_across_domains(redis_backend, unique_prefix):
    """Queue, set, and storage values with one logical name remain independent."""
    logical_name = f"{unique_prefix}:shared"

    try:
        redis_backend.push(logical_name, b"queued")
        assert redis_backend.add(logical_name, b"fingerprint") is True
        redis_backend.store(logical_name, b"stored")

        assert redis_backend.pop(logical_name) == b"queued"
        assert redis_backend.contains(logical_name, b"fingerprint") is True
        assert redis_backend.retrieve(logical_name) == b"stored"
    finally:
        redis_backend.clear_queue(logical_name)
        redis_backend.clear_set(logical_name)
        redis_backend.delete(logical_name)


def test_binary_subclass_round_trip_across_domains(redis_backend, unique_prefix):
    """Driver framing and membership must use the bytes, not subclass hooks."""

    from tests._binary_payload import HookedBytes

    value = b"\x00raw\xff"
    payload = HookedBytes(value)
    key = f"{unique_prefix}:binary"
    try:
        redis_backend.push(key, payload)
        assert redis_backend.pop(key) == value
        assert redis_backend.add(key, payload)
        assert not redis_backend.add(key, value)
        assert redis_backend.contains(key, payload)
        assert redis_backend.remove(key, payload)
        assert not redis_backend.contains(key, value)
        redis_backend.store(key, payload, ttl=60)
        assert redis_backend.retrieve(key) == value
    finally:
        redis_backend.clear_queue(key)
        redis_backend.clear_set(key)
        redis_backend.delete(key)


def test_blocking_pop_waits_for_delayed_atomic_push(redis_backend, unique_prefix):
    """The deadline-polling path observes an item produced after pop starts."""
    queue = f"{unique_prefix}:blocking"
    producer_errors: list[BaseException] = []

    def produce() -> None:
        try:
            time.sleep(0.1)
            redis_backend.push(queue, b"delayed")
        except BaseException as exc:  # pragma: no cover - asserted in parent thread
            producer_errors.append(exc)

    producer = threading.Thread(target=produce)
    producer.start()
    try:
        assert redis_backend.pop(queue, timeout=1.0) == b"delayed"
    finally:
        producer.join(timeout=2.0)
        redis_backend.clear_queue(queue)

    assert producer.is_alive() is False
    assert producer_errors == []


def test_clear_storage_checks_logical_key_before_deleting(redis_backend, unique_prefix):
    """A real SCAN glob can match keys that store() would never create."""
    from scrapy_extension.exceptions import StorageError

    malformed = redis_backend._storage_key(f"{unique_prefix}:invalid\n")
    client = redis_backend.client
    try:
        client.set(malformed, b"keep")
        with pytest.raises(StorageError, match="partially complete"):
            redis_backend.clear_storage(prefix=unique_prefix)
        assert client.get(malformed) == b"keep"
    finally:
        client.delete(malformed)


def test_clear_storage_preserves_foreign_and_other_domain_keys(
    redis_backend, unique_prefix
):
    """Owned storage cleanup must preserve shared-DB and backend queue/set keys."""
    logical_name = f"{unique_prefix}:owned"
    foreign_key = f"{unique_prefix}:foreign"
    client = redis_backend.client

    try:
        client.set(foreign_key, b"keep")
        redis_backend.push(logical_name, b"queued")
        redis_backend.add(logical_name, b"fingerprint")
        redis_backend.store(logical_name, b"stored")

        redis_backend.clear_storage()

        assert redis_backend.retrieve(logical_name) is None
        assert redis_backend.queue_len(logical_name) == 1
        assert redis_backend.contains(logical_name, b"fingerprint") is True
        assert client.get(foreign_key) == b"keep"
    finally:
        redis_backend.clear_queue(logical_name)
        redis_backend.clear_set(logical_name)
        client.delete(foreign_key)
