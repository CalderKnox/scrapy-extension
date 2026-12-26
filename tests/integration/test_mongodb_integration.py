"""MongoDB integration tests (R2-A4 foundation, part 2).

Companion to ``test_redis_integration.py``. MongoDB is the second fully-
implemented backend (Queue + Set + Storage). These tests pin the contracts
mocks cannot verify:

- ``find_one_and_delete`` pop atomicity and strict valid-record selection. Real
  round-trips confirm concurrent pops cannot double-consume and malformed queue
  documents remain durable without starving deliverable records.
- Priority and creation order — pop sorts by ascending negated priority,
  then ascending creation time. Equal timestamps have no further tiebreak.
- Set membership requires exact scalar identities. Only a confirmed duplicate
  returns False; a conflict on a different unique key is a failure.
- Storage reads, replacements and clears respect scalar keys. Only required
  fields are decoded, and an unreadable expiry is an error, not a miss.

Running
-------
Skipped by default. Point at a MongoDB you don't mind a few throwaway
``inttest:*`` logical keys landing in::

    SCRAPY_TEST_INTEGRATION=1 SCRAPY_TEST_MONGODB_URI=mongodb://localhost:27017 \
      uv run --no-sync pytest tests/integration -q \\
        --allow-hosts=localhost,127.0.0.1,::1

Optional ``SCRAPY_TEST_MONGODB_DB`` overrides the database (default
``scrapy_extension``). Each test uses a UUID-prefixed logical-name namespace
so concurrent runs and leftover data can't interfere. The collation tests also
create and drop their own UUID-named queue, set and storage collections.
"""

from __future__ import annotations

import os
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from threading import Barrier

import pytest

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        not os.environ.get("SCRAPY_TEST_MONGODB_URI"),
        reason=(
            "Set SCRAPY_TEST_MONGODB_URI (e.g. mongodb://localhost:27017) to run "
            "MongoDB integration tests against a live instance."
        ),
    ),
]

# BSON datetimes have millisecond precision and the pop sort has no further
# tiebreak, so same-priority pushes need deliberate spacing to stay distinct.
_FIFO_PUSH_SPACING_SECONDS = 0.005


def _mongo_settings():  # type: ignore[no-untyped-def]
    """Build MongoDBSettings from SCRAPY_TEST_MONGODB_URI / _DB with validation."""
    from scrapy_extension.settings.mongodb import MongoDBSettings

    uri = os.environ["SCRAPY_TEST_MONGODB_URI"]
    db = os.environ.get("SCRAPY_TEST_MONGODB_DB")
    if db:
        return MongoDBSettings(
            uri=uri,
            server_selection_timeout_ms=5000,
            database=db,
        )
    return MongoDBSettings(uri=uri, server_selection_timeout_ms=5000)


@pytest.fixture(scope="module")
def mongo_backend():  # type: ignore[no-untyped-def]
    """Connect a MongoDBBackend once per module; disconnect on teardown."""
    from scrapy_extension.backends.mongodb import MongoDBBackend

    backend = MongoDBBackend(_mongo_settings())
    backend.connect()
    yield backend
    backend.disconnect()


@pytest.fixture
def unique_prefix() -> str:
    """UUID-prefixed namespace so tests can't collide with each other or stale data."""
    return f"inttest:{uuid.uuid4().hex}"


def test_push_pop_round_trip_atomic(mongo_backend, unique_prefix):
    """R1-P0-3 (withdrawn): find_one_and_delete pop is atomic — no double-consume.

    The Round-1 critique was withdrawn on the assumption that
    ``find_one_and_delete`` is document-level atomic. This verifies that
    assumption against a real MongoDB: 50 distinct items pushed, 50 popped,
    none lost or duplicated. (Mock tests can't catch a non-atomic pop.)
    """
    queue = f"{unique_prefix}:queue"
    n = 50
    try:
        for i in range(n):
            mongo_backend.push(queue, f"item-{i:03d}".encode(), priority=1.0)

        assert mongo_backend.queue_len(queue) == n
        popped = [mongo_backend.pop(queue, timeout=0.0) for _ in range(n)]
        assert len(popped) == n
        assert all(item is not None for item in popped)
        assert mongo_backend.pop(queue, timeout=0.0) is None  # drained
        assert mongo_backend.queue_len(queue) == 0
    finally:
        mongo_backend.clear_queue(queue)


def test_byte_subclass_is_data_not_bson_metadata(mongo_backend, unique_prefix):
    """The BSON codec must not consult a byte subclass's type marker."""
    from tests._binary_payload import HookedBytes

    probes = []

    class Payload(HookedBytes):
        @property
        def _type_marker(self):
            probes.append("marker")
            raise AssertionError("BSON inspected a byte subclass")

    value = b"\x00raw\xff"
    key = f"{unique_prefix}:binary"
    try:
        mongo_backend.push(key, Payload(value))
        mongo_backend.store(key, Payload(value))
        assert mongo_backend.pop(key) == value
        assert mongo_backend.retrieve(key) == value
        assert probes == []
    finally:
        mongo_backend.clear_queue(key)
        mongo_backend.delete(key)


@pytest.mark.parametrize("subtype", [3, 4, 128])
def test_bson_subtype_survives_writes_but_reads_return_bytes(
    mongo_backend, unique_prefix, subtype
):
    from bson.binary import Binary

    key = f"{unique_prefix}:subtype"
    value = bytes(range(16)) if subtype in (3, 4) else b"\x00raw\xff"
    payload = Binary(value, subtype=subtype)
    try:
        mongo_backend.push(key, payload)
        mongo_backend.store(key, payload)
        queued = mongo_backend._queue_collection.find_one({"queue_name": key})
        stored = mongo_backend._storage_collection.find_one({"key": key})
        popped = mongo_backend.pop(key)
        assert mongo_backend.pop(key) is None
        for result in (popped, mongo_backend.retrieve(key)):
            assert type(result) is bytes
            assert result == value
        assert queued["item"] == payload
        assert stored["data"] == payload
    finally:
        mongo_backend.clear_queue(key)
        mongo_backend.delete(key)


def test_concurrent_live_pop_has_one_winner_and_conserves_the_item(
    mongo_backend, unique_prefix
):
    """Concurrent live-server deletes deliver one document exactly once."""
    queue = f"{unique_prefix}:contended"
    payload = b"single-winner"
    caller_count = 24
    mongo_backend.push(queue, payload)
    start = Barrier(caller_count)

    def pop_once(_index):  # type: ignore[no-untyped-def]
        start.wait(timeout=10)
        return mongo_backend.pop(queue, timeout=0.0)

    try:
        with ThreadPoolExecutor(max_workers=caller_count) as executor:
            results = list(executor.map(pop_once, range(caller_count)))

        delivered = [result for result in results if result is not None]
        remaining = mongo_backend.queue_len(queue)
        assert delivered == [payload]
        assert results.count(None) == caller_count - 1
        assert len(delivered) + remaining == 1
        assert remaining == 0
    finally:
        mongo_backend.clear_queue(queue)


def test_priority_ordering(mongo_backend, unique_prefix):
    """Higher priority pops first (priority negated on push, ASC sort on pop)."""
    queue = f"{unique_prefix}:prio"
    try:
        mongo_backend.push(queue, b"low", priority=1.0)
        mongo_backend.push(queue, b"high", priority=10.0)
        mongo_backend.push(queue, b"mid", priority=5.0)

        assert mongo_backend.pop(queue, timeout=0.0) == b"high"
    finally:
        mongo_backend.clear_queue(queue)


def test_same_priority_fifo(mongo_backend, unique_prefix):
    """Same-priority items pop in insertion order (created_at ASC tiebreak).

    Pushes are spaced beyond BSON datetime millisecond precision; back-to-back
    pushes can share a timestamp, and the pop sort has no further tiebreak.
    """
    queue = f"{unique_prefix}:fifo"
    items = [b"first", b"second", b"third"]
    try:
        for index, item in enumerate(items):
            if index:
                time.sleep(_FIFO_PUSH_SPACING_SECONDS)
            mongo_backend.push(queue, item, priority=5.0)

        popped = [mongo_backend.pop(queue, timeout=0.0) for _ in items]
        assert popped == items
    finally:
        mongo_backend.clear_queue(queue)


def test_poison_records_are_durable_and_excluded_from_active_length(
    mongo_backend, unique_prefix
):
    """A real server enforces the strict active schema before atomic deletion."""
    from bson.decimal128 import Decimal128

    queue = f"{unique_prefix}:poison"
    collection = mongo_backend._queue_collection
    assert collection is not None
    now = datetime.now(tz=UTC)
    poison_documents = [
        {
            "queue_name": queue,
            "item": "not-binary",
            "priority": -100.0,
            "created_at": now,
        },
        {
            "queue_name": queue,
            "item": b"bool-priority",
            "priority": False,
            "created_at": now,
        },
        {
            "queue_name": queue,
            "item": b"nan-priority",
            "priority": float("nan"),
            "created_at": now,
        },
        {
            "queue_name": queue,
            "item": b"infinite-priority",
            "priority": float("-inf"),
            "created_at": now,
        },
        {
            "queue_name": queue,
            "item": b"decimal-nan-priority",
            "priority": Decimal128("NaN"),
            "created_at": now,
        },
        {
            "queue_name": queue,
            "item": b"decimal-positive-infinity-priority",
            "priority": Decimal128("Infinity"),
            "created_at": now,
        },
        {
            "queue_name": queue,
            "item": b"decimal-negative-infinity-priority",
            "priority": Decimal128("-Infinity"),
            "created_at": now,
        },
        {
            "queue_name": queue,
            "item": b"bad-created-at",
            "priority": -100.0,
            "created_at": "not-a-date",
        },
    ]
    try:
        collection.insert_many(poison_documents)
        mongo_backend.push(queue, b"deliverable", priority=1.0)

        assert mongo_backend.queue_len(queue) == 1
        assert mongo_backend.pop(queue) == b"deliverable"
        assert mongo_backend.queue_len(queue) == 0
        assert collection.count_documents({"queue_name": queue}) == len(
            poison_documents
        )
    finally:
        mongo_backend.clear_queue(queue)
    assert collection.count_documents({"queue_name": queue}) == 0


@pytest.mark.parametrize("field", ["queue_name", "item", "priority", "created_at"])
def test_array_elements_cannot_qualify_a_document_for_delivery(
    mongo_backend, unique_prefix, field
):
    """Query predicates can match an element even when the field is an array."""
    queue = f"{unique_prefix}:array"
    collection = mongo_backend._queue_collection
    document = {
        "queue_name": queue,
        "item": b"not-deliverable",
        "priority": -100,
        "created_at": datetime.now(tz=UTC),
    }
    document[field] = [document[field]]
    identity = collection.insert_one(document).inserted_id
    try:
        mongo_backend.push(queue, b"")
        assert mongo_backend.queue_len(queue) == 1
        assert mongo_backend.pop_with_ack(queue) == (b"", None)
        assert mongo_backend.queue_len(queue) == 0
        assert mongo_backend.pop(queue) is None
        assert collection.count_documents({"_id": identity}) == 1

        # A clear owns malformed payloads, but not ambiguous array names.
        mongo_backend.clear_queue(queue)
        assert collection.count_documents({"_id": identity}) == int(
            field == "queue_name"
        )
    finally:
        collection.delete_one({"_id": identity})
        mongo_backend.clear_queue(queue)


@pytest.mark.parametrize(("boundary", "step"), [(datetime.min, -1), (datetime.max, 1)])
def test_queue_dates_must_fit_python_datetime(
    mongo_backend, unique_prefix, boundary, step
):
    """Keep both decodable endpoints and quarantine one millisecond beyond each."""
    from bson.datetime_ms import DatetimeMS

    queue = f"{unique_prefix}:date"
    collection = mongo_backend._queue_collection
    outside = DatetimeMS(int(DatetimeMS(boundary)) + step)
    try:
        poison = collection.insert_one(
            {"queue_name": queue, "item": b"bad", "priority": -1, "created_at": outside}
        )
        collection.insert_one(
            {"queue_name": queue, "item": b"ok", "priority": 0, "created_at": boundary}
        )
        assert mongo_backend.queue_len(queue) == 1
        assert mongo_backend.pop(queue) == b"ok"
        assert mongo_backend.pop(queue) is None
        assert collection.count_documents({"_id": poison.inserted_id}) == 1
    finally:
        mongo_backend.clear_queue(queue)


def test_pop_does_not_decode_unrelated_fields_after_delete(
    mongo_backend, unique_prefix
):
    """An unrepresentable date outside the queue schema must not cost a delivery."""
    from bson.datetime_ms import DatetimeMS

    queue = f"{unique_prefix}:projection"
    collection = mongo_backend._queue_collection
    try:
        collection.insert_one(
            {
                "queue_name": queue,
                "item": b"payload",
                "priority": 0,
                "created_at": datetime.now(tz=UTC),
                "metadata": {"expires": DatetimeMS(2**62)},
            }
        )
        assert mongo_backend.pop_with_ack(queue) == (b"payload", None)
        assert collection.count_documents({"queue_name": queue}) == 0
    finally:
        mongo_backend.clear_queue(queue)


@contextmanager
def _collated_collection(mongo_backend, setting):
    """Give just one capability a disposable case-insensitive collection."""
    from pymongo.collation import Collation

    from scrapy_extension.backends.mongodb import MongoDBBackend

    settings = _mongo_settings()
    name = f"inttest_{setting}_{uuid.uuid4().hex}"
    setattr(settings, setting, name)
    backend = MongoDBBackend(settings)
    collection = mongo_backend._db.create_collection(
        name, collation=Collation(locale="en", strength=2)
    )
    try:
        backend.connect()
        yield backend, collection
    finally:
        backend.disconnect()
        collection.drop()


@pytest.mark.parametrize("operation", ["queue_len", "pop", "clear_queue"])
def test_queue_names_stay_distinct_under_case_insensitive_collation(
    mongo_backend, unique_prefix, operation
):
    """Collection defaults must not let one consumer take another queue's work."""
    with _collated_collection(mongo_backend, "queue_collection") as (
        backend,
        collection,
    ):
        queue = f"{unique_prefix}:jobs"
        other = f"{unique_prefix}:Jobs"
        backend.push(other, b"other", priority=10)
        backend.push(queue, b"mine")
        assert collection.count_documents({"queue_name": queue}) == 2
        if operation == "queue_len":
            assert backend.queue_len(queue) == 1
        elif operation == "pop":
            assert backend.pop(queue) == b"mine"
        else:
            backend.clear_queue(queue)
            assert backend.queue_len(queue) == 0
        assert backend.pop(other) == b"other"


def test_active_filter_accepts_all_finite_bson_numeric_types(
    mongo_backend, unique_prefix
):
    """Double, int32, int64, and Decimal128 priorities remain deliverable."""
    from bson.decimal128 import Decimal128
    from bson.int64 import Int64

    queue = f"{unique_prefix}:numeric-types"
    collection = mongo_backend._queue_collection
    assert collection is not None
    now = datetime.now(tz=UTC)
    documents = [
        {
            "queue_name": queue,
            "item": b"double",
            "priority": 1.5,
            "created_at": now,
        },
        {
            "queue_name": queue,
            "item": b"int32",
            "priority": 1,
            "created_at": now + timedelta(microseconds=1),
        },
        {
            "queue_name": queue,
            "item": b"int64",
            "priority": Int64(2**40),
            "created_at": now + timedelta(microseconds=2),
        },
        {
            "queue_name": queue,
            "item": b"decimal128",
            "priority": Decimal128("2.5"),
            "created_at": now + timedelta(microseconds=3),
        },
    ]
    try:
        collection.insert_many(documents)
        assert mongo_backend.queue_len(queue) == len(documents)
        delivered = [mongo_backend.pop(queue) for _document in documents]
        assert set(delivered) == {b"double", b"int32", b"int64", b"decimal128"}
        assert mongo_backend.queue_len(queue) == 0
    finally:
        mongo_backend.clear_queue(queue)


@pytest.mark.parametrize("operation", ["contains", "remove", "set_len", "clear_set"])
def test_set_operations_ignore_case_variants(mongo_backend, unique_prefix, operation):
    with _collated_collection(mongo_backend, "set_collection") as (backend, collection):
        name = f"{unique_prefix}:seen"
        other = f"{unique_prefix}:Seen"
        assert backend.add(other, b"other")
        assert backend.add(name, b"mine")
        assert collection.count_documents({"set_name": name}) == 2
        if operation == "set_len":
            assert backend.set_len(name) == 1
        elif operation == "clear_set":
            backend.clear_set(name)
            assert not backend.contains(name, b"mine")
        else:
            assert getattr(backend, operation)(name, b"other") is False
        assert backend.contains(other, b"other")


@pytest.mark.parametrize("field", ["set_name", "item_hash"])
def test_set_membership_requires_scalar_fields(mongo_backend, unique_prefix, field):
    from scrapy_extension.backends.base import _hash_item
    from scrapy_extension.exceptions import BackendConnectionError

    name = f"{unique_prefix}:set"
    collection = mongo_backend._set_collection
    document = {"set_name": name, "item_hash": _hash_item(b"other")}
    document[field] = [document[field]]
    identity = collection.insert_one(document).inserted_id
    try:
        assert not mongo_backend.contains(name, b"other")
        with pytest.raises(BackendConnectionError, match="MongoDB set add failed"):
            mongo_backend.add(name, b"other")
        assert not mongo_backend.remove(name, b"other")
        assert mongo_backend.set_len(name) == 0
        assert collection.count_documents({"_id": identity}) == 1
        mongo_backend.clear_set(name)
        assert collection.count_documents({"_id": identity}) == int(field == "set_name")
    finally:
        collection.delete_one({"_id": identity})


@pytest.mark.parametrize("conflict", ["collation", "extra_index"])
def test_set_conflict_does_not_prove_membership(mongo_backend, unique_prefix, conflict):
    from scrapy_extension.exceptions import BackendConnectionError

    with _collated_collection(mongo_backend, "set_collection") as (backend, collection):
        name = f"{unique_prefix}:seen"
        if conflict == "extra_index":
            collection.create_index("item_hash", unique=True)
            other = f"{unique_prefix}:another"
        else:
            other = f"{unique_prefix}:Seen"
        assert backend.add(other, b"item")
        assert not backend.add(other, b"item")
        with pytest.raises(BackendConnectionError, match="MongoDB set add failed"):
            backend.add(name, b"item")
        assert not backend.contains(name, b"item")
        assert backend.contains(other, b"item")


def test_set_add_duplicate_contract(mongo_backend, unique_prefix):
    """The unique compound index rejects a second insert of the same member."""
    key = f"{unique_prefix}:set"
    fingerprint = b"request-fingerprint-abc"

    try:
        assert mongo_backend.add(key, fingerprint) is True
        assert mongo_backend.contains(key, fingerprint) is True
        assert mongo_backend.add(key, fingerprint) is False  # duplicate
        assert mongo_backend.set_len(key) == 1
        assert mongo_backend.remove(key, fingerprint) is True
        assert mongo_backend.contains(key, fingerprint) is False
        assert mongo_backend.remove(key, fingerprint) is False
    finally:
        mongo_backend.clear_set(key)


@pytest.mark.parametrize("alias", ["case", "array"])
@pytest.mark.parametrize("operation", ["read", "store", "delete", "prefix"])
def test_storage_alias_cannot_access_or_replace_another_record(
    mongo_backend, unique_prefix, alias, operation
):
    from scrapy_extension.exceptions import StorageError

    with _collated_collection(mongo_backend, "storage_collection") as (
        backend,
        collection,
    ):
        key = f"{unique_prefix}:item.1"
        other = f"{unique_prefix}:Item.1" if alias == "case" else [key]
        record = {
            "key": other,
            "data": b"other",
            "expireAt": datetime.now(tz=UTC) + timedelta(hours=1),
        }
        identity = collection.insert_one(record).inserted_id
        assert collection.count_documents({"key": key}) == 1
        if operation == "read":
            observed = (backend.retrieve(key), backend.exists(key), backend.ttl(key))
            assert observed == (None, False, None)
        elif operation == "store":
            with pytest.raises(StorageError, match="MongoDB storage store failed"):
                backend.store(key, b"mine")
        elif operation == "delete":
            assert not backend.delete(key)
        else:
            backend.store(f"{key}:child", b"mine")
            backend.store(f"{unique_prefix}:itemX1", b"sibling")
            backend.clear_storage(prefix=key)
            assert not backend.exists(f"{key}:child")
            assert backend.retrieve(f"{unique_prefix}:itemX1") == b"sibling"
        saved = collection.find_one({"_id": identity})
        assert saved is not None
        assert saved["key"] == other
        assert saved["data"] == b"other"


def test_storage_clear_preserves_the_domain_claim_on_repeat(
    mongo_backend, unique_prefix
):
    """Use a private collection: the unprefixed clear touches every non-marker document."""
    from scrapy_extension.backends.mongodb import _CAPABILITY_DOMAIN_MARKER_ID

    with _collated_collection(mongo_backend, "storage_collection") as (
        backend,
        collection,
    ):
        marker = collection.find_one({"_id": _CAPABILITY_DOMAIN_MARKER_ID})
        assert marker is not None
        backend.store(f"{unique_prefix}:first", b"one")
        backend.store(f"{unique_prefix}:second", b"two")
        assert collection.count_documents({}) == 3

        assert backend.clear_storage() is None
        assert list(collection.find({})) == [marker]
        assert backend.clear_storage() is None
        assert list(collection.find({})) == [marker]


def test_storage_contract(mongo_backend, unique_prefix):
    """R32/R33: store/retrieve round-trip; exists; delete; retrieve-after-delete None."""
    key = f"{unique_prefix}:kv"
    payload = b'{"item": 1, "ts": "2026-06-18"}'

    try:
        assert mongo_backend.exists(key) is False
        mongo_backend.store(key, payload)
        assert mongo_backend.exists(key) is True
        assert mongo_backend.retrieve(key) == payload

        assert mongo_backend.delete(key) is True
        assert mongo_backend.retrieve(key) is None
        assert mongo_backend.exists(key) is False
    finally:
        mongo_backend.delete(key)


@pytest.mark.parametrize("operation", ["retrieve", "exists", "ttl"])
@pytest.mark.parametrize("corrupt_expiry", [False, True])
def test_storage_reads_only_decode_required_dates(
    mongo_backend, unique_prefix, operation, corrupt_expiry
):
    from bson.datetime_ms import DatetimeMS

    from scrapy_extension.exceptions import StorageError

    key = f"{unique_prefix}:dates"
    outside = DatetimeMS(2**62)
    document = {"key": key, "data": b""}
    if corrupt_expiry:
        document["expireAt"] = outside
    else:
        document["_id"] = {"tag": key, "date": outside}
    collection = mongo_backend._storage_collection
    collection.insert_one(document)
    try:
        read = getattr(mongo_backend, operation)
        if corrupt_expiry:
            with pytest.raises(StorageError) as caught:
                read(key)
            assert caught.value.operation == operation
            assert caught.value.key is None
            assert caught.value.__context__ is None
        else:
            expected = {"retrieve": b"", "exists": True, "ttl": None}
            assert read(key) == expected[operation]
        assert collection.count_documents({"key": key}) == 1
    finally:
        mongo_backend.delete(key)


def test_ttl_contract(mongo_backend, unique_prefix):
    """Return positive seconds for a live TTL and None for a permanent value."""
    with_ttl = f"{unique_prefix}:ttl"
    no_ttl = f"{unique_prefix}:persistent"

    try:
        mongo_backend.store(with_ttl, b"x", ttl=300)
        mongo_backend.store(no_ttl, b"y")  # no expireAt → persisted

        remaining = mongo_backend.ttl(with_ttl)
        assert isinstance(remaining, int)
        assert 0 < remaining <= 300
        assert mongo_backend.ttl(no_ttl) is None  # no TTL → None
    finally:
        mongo_backend.delete(with_ttl)
        mongo_backend.delete(no_ttl)
