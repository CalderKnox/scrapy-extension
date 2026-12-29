# Backend Interface Contracts

- **Status:** active
- **Owner:** scrapy-extension maintainers
- **Version:** unversioned
- **Last reviewed:** 2026-12-26
- **Related:** [backend matrix](../07-reference/backend-matrix.md), [backend plugins](../06-guides/developer-guides/backend-plugins.md), `scrapy_extension.backends.base`

**Implement the roles you support and distinguish a missing value from a
failed operation.** Callers use that distinction to decide whether to
continue or retry.

## At a glance

- **Contract:** four **Stable** abstract base classes in
  `scrapy_extension.backends.base`, re-exported from the package root —
  `Backend` lifecycle, `QueueBackend`, `SetBackend`, and `StorageBackend`.
  Genuine misses return the documented `None`/`False` sentinel; SDK or transport
  failures raise typed backend errors.

### What can callers send?

- **Payloads:** pass serialized built-in `bytes` for portable queue, set and
  storage calls. To send a custom representation, produce it before the call.
  See [direct backend payloads](../06-guides/user-guides/migration-guide.md#direct-backend-payloads)
  for conversion examples and MongoDB's BSON subtype rules.
- **Key limits:** logical queue, set, storage, and clear-prefix names must be
  exact built-in strings within each backend's grammar, anchored at the
  absolute end of the string (a trailing newline is rejected). Elasticsearch
  caps logical names at 256 UTF-8 bytes; Memcached caps direct storage keys at
  the server-side 250-byte ceiling before I/O. The shared scalar grammar and
  other limits live in the [configuration reference](../07-reference/configuration.md#at-a-glance).

### How do callers recognize success or failure?

- **Acks:** the [backend matrix](../07-reference/backend-matrix.md) maps
  atomic-pop versus deferred-ack backends and their tokens. The scheduler
  rejects an unsafe `requires_ack`/`supports_concurrent_ack` combination under
  `CONCURRENT_REQUESTS > 1` unless `SCRAPY_ACK_UNSAFE_CONCURRENT_REQUESTS` opts
  out.
- **Error family:** lifecycle and transport failures raise
  `BackendConnectionError`, `QueueError`, `StorageError`, and the
  `*OutcomeIndeterminateError` subclasses; configuring a backend for an
  unsupported capability fails at config time with `ConfigurationError`.

### Which storage operations need extra checks?

- **Storage clearing:** check [the scope of `clear_storage`](#storage-clearing)
  before use. Memcached can only flush the entire server, not a prefix.
- **Maintenance listing:** `list_storage_keys()` is an optional capability
  whose default raises `NotImplementedError`; only a third-party storage
  backend with bounded listing can support snapshot GC.

Every backend — bundled or third-party — implements `Backend` plus whichever
capability interfaces it supports. The interfaces live in
`scrapy_extension.backends.base` and are re-exported from the package root.
All four are **Stable** (tiering in
[STABILITY.md](../../.github/STABILITY.md)); the `_`-prefixed durability
receipt helpers are Internal.

For entry-point registration, the `BackendDescriptor` dataclass, and a worked
plugin example, see [Backend Plugins](../06-guides/developer-guides/backend-plugins.md).
This document is the interface contract those plugins must satisfy.

## Canonical imports and value invariants

Application code should import the interfaces from the package root:

```python
from scrapy_extension import Backend, QueueBackend, SetBackend, StorageBackend
```

The implementation module (`scrapy_extension.backends.base`) re-exports the
same names for backend authors and type-checking. Queue and set payloads are
already serialized `bytes`; these interfaces do not encode or decode values.
Names and storage keys are logical `str` values. Genuine misses use the
documented `None`/`False` sentinel; SDK or transport failures must raise the
typed backend error rather than returning a success sentinel.

## `Backend` — lifecycle

Every backend inherits `Backend` and implements all of:

| Member | Signature | Contract |
| ------ | --------- | -------- |
| `connect` | `() -> None` | Establish connections and prepare the backend; raise `BackendConnectionError` when the backend is unreachable. |
| `disconnect` | `() -> None` | Cleanly close all connections and release resources. Bundled backends fence new admission, drain admitted SDK operations and any in-progress deferred handle finalization, and report bounded-drain timeouts rather than silently abandoning ownership. A control-flow interruption is re-raised only after admitted work drains and every distinct handle is attempted. |
| `is_connected` | `() -> bool` | `True` while connected. |
| `ping` | `() -> bool` | `True` when the backend is healthy and responsive. |
| `backend_type` | property `-> BackendType \| str` | Bundled backends return their `BackendType` member; third-party backends may return their registry-key string. |

## `QueueBackend` — queue operations

| Member | Signature | Contract |
| ------ | --------- | -------- |
| `push` *(abstract)* | `(queue_name: str, item: bytes, priority: float = 0.0) -> None` | Enqueue serialized bytes; higher priority = more urgent. Raises `QueueError` on failure. Bundled implementations accept the public `item=` keyword; Redis, MongoDB, and ElasticSearch validate `priority` as a finite non-boolean number before I/O, raising `ValueError` for invalid values. The higher-level `BackendQueue` also validates the serialized request fields with the pop-side wire contract before any queue mutation. |
| `pop` *(abstract)* | `(queue_name: str, timeout: float = 0.0) -> bytes \| None` | Dequeue one item; `timeout` is seconds to wait, `0` = non-blocking. Non-finite, negative, boolean, or overflowing timeouts raise `ValueError` with fixed text before I/O. Large finite timeouts are sliced across platform condition waits by the bundled Pulsar and RocketMQ receive pumps. `None` means no delivery. For SQS, [waiting for URL resolution or a clear](../05-runbooks/runbook.md#diagnose-sqs-receives) can use the entire budget before any receive. Raises `QueueError` on failure. |
| `queue_len` *(abstract)* | `(queue_name: str) -> int` | Number of items in the queue. Pulsar and RocketMQ raise `NotImplementedError` instead of reporting a false zero depth. |
| `clear_queue` *(abstract)* | `(queue_name: str) -> None` | Request removal of queue items. Kafka, Pulsar, and RocketMQ raise `QueueError` because their bundled clients expose no safe broker-side purge. RabbitMQ refuses while the target queue has local unsettled deliveries. SQS refuses reactor-thread calls and holds a [60-second post-request barrier](../05-runbooks/runbook.md#clear-an-sqs-queue). Amazon SQS purges in-flight messages as well as visible ones. Elasticsearch reports ambiguous transport/response loss as `QueueOutcomeIndeterminateError`. |
| `pop_with_ack` | `(queue_name: str, timeout: float = 0.0) -> tuple[bytes \| None, Any \| None]` | Pop plus an opaque ack token. Default returns `(self.pop(...), None)`. |
| `ack` | `(queue_name: str, *, token: Any \| None = None) -> None` | Acknowledge a popped message. Default is a no-op. |
| `nack` | `(queue_name: str, *, token: Any \| None = None) -> None` | Negatively acknowledge (requeue/re-deliver). Default is a no-op. |

**Pass serialized `bytes` to `push()`.** All eight bundled queues reject
other types with `TypeError("item must be bytes")` before broker setup or I/O.
For ordinary `bytes` subclasses, they send or encode the underlying content,
not a replacement from `__bytes__` or `__buffer__`. MongoDB also preserves
[explicit BSON subtypes](#mongodb-direct-callers).

**Check size separately.** Both limits below apply to the actual bytes, not
the length reported by a subclass. A violation raises `QueueError` before sending:

- **SQS:** send 1–786,432 raw bytes. The backend handles base64 encoding.
- **RocketMQ:** stay within the `max_message_size` in effect when the connection opened.

Every queue plugin implements the four abstract queue methods. **Atomic-pop
plugins** (`requires_ack=False`) may inherit the acknowledgement defaults.
**Deferred-ack plugins** (`requires_ack=True`) must also provide concrete,
synchronous `pop_with_ack`, `ack`, and `nack` methods. Inheriting the
`QueueBackend` defaults fails [plugin validation](../06-guides/developer-guides/backend-plugins.md#deferred-acknowledgement-migration-fail-closed).

**A failed pop does not imply the payload is still queued.** `BackendQueue`
rejects callback and errback names beginning with `__` at two different points:

- **Push:** serialization rejects the request before enqueueing it.
- **Pop:** reconstruction checks the name after dequeue or claim, before
  callback lookup. An atomic pop has already removed the bytes. For a malformed
  delivery with a token, the queue attempts to acknowledge it to prevent an
  endless retry, then raises `SerializationError`.

Deserialization removes any serialized `_backend_ack_token` metadata key and
installs only the authoritative token returned by `pop_with_ack()`; wire
payloads cannot smuggle or settle an ack token.

Logical queue, set, storage, and clear-prefix names must be exact built-in
strings within each backend's grammar, anchored at the absolute end of the
string (a trailing newline is rejected). Elasticsearch additionally caps every
logical name at 256 UTF-8 bytes before I/O; oversized names raise a static
`ValueError`. Memcached caps direct storage keys at the server-side 250-byte
ceiling before I/O.

### Ack capability contract

Two class attributes declare how a backend acknowledges deliveries:

| Attribute | Default | Meaning |
| --------- | ------- | ------- |
| `requires_ack` | `False` | `pop` yields a message the caller MUST `ack` (or it is redelivered). `False` for atomic-pop backends. |
| `supports_concurrent_ack` | `False` | Ack state is tracked per message, so overlapping deliveries are safe under `CONCURRENT_REQUESTS > 1`. Every bundled queue backend sets this `True`. |

Bundled backends split into two families:

- **Atomic-pop** — Redis, MongoDB, ElasticSearch. Pop removes the item in one
  step; `pop_with_ack()` returns `(item, None)` and `ack()` / `nack()` are no-ops.
- **Deferred-ack** — Kafka, RabbitMQ, RocketMQ, Pulsar, SQS. The broker may
  redeliver unsettled work. The scheduler carries each delivery’s token in
  `request.meta["_backend_ack_token"]` so `ack`/`nack` settle the *specific*
  message, not merely the last-popped one. Redelivery conditions vary by
  broker: RabbitMQ delivery tags belong to a channel, while SQS receipts
  have a visibility timeout.

The scheduler raises `ConfigurationError` for a backend with
`requires_ack and not supports_concurrent_ack` under `CONCURRENT_REQUESTS > 1`,
unless `SCRAPY_ACK_UNSAFE_CONCURRENT_REQUESTS` opts out. No bundled backend can
hit this gate — it is a defensive backstop for third-party implementations.

### Redis direct callers

**Test `item is None`, not `if not item`.** `b""` is a delivery. Redis has
already consumed it, and `pop_with_ack()` always returns `None` for the token.

- **One probe** checks up to 16 sorted-set members in priority order and
  removes at most one live payload. Missing payloads are skipped. If all 16
  are missing and more members remain, the call raises `QueueError` rather
  than returning an empty result.
- **One call** makes one probe at `timeout=0`. A positive timeout allows
  another probe after a confirmed empty result. It does not authorize a
  retry after a transport failure or malformed response.
- **Disconnect** stops further timed polling on the old client. An in-flight
  probe that returns a payload still delivers it to the caller.

See [Redis pop diagnostics](../05-runbooks/runbook.md#diagnose-redis-pops)
for timeout settings and recovery steps.

### MongoDB direct callers

**`None` means no eligible item matched.** `pop()` performs one atomic
selection and deletion. It validates `timeout` but does not wait for arrivals,
even with a positive value. `pop_with_ack()` returns `(item, None)`; `b""`
is a delivery. Driver latency still applies.

**Binary payloads keep their byte order.** `pop()` and `retrieve()` return
plain `bytes`, including for BSON UUID subtypes 3 and 4. The backend sets
`uuidRepresentation=unspecified` on its own client, overriding the URI option.
It never converts the payload to a Python UUID. Decode it in the application
only if you know the producer's representation.

- **Write:** `push()` and `store()` preserve the bytes and native subtype of
  `bson.binary.Binary`, not a subclass's encoding hooks. Invalid subtype
  metadata raises `QueueError` or `StorageError` before the write. Other
  `bytes` subclasses become plain bytes.
- **Push:** higher priority wins, then earlier creation time. Equal priorities and
  timestamps in the same BSON millisecond have no guaranteed order.
- **Depth:** `queue_len()` uses the same eligibility rules as pop. A result of
  `100000` means **at least** that many eligible documents. Both `queue_len()`
  and `set_len()` return a plain `int`, including for BSON `Int64` replies.
  Negative counts and counts above the requested limit raise an error.
- **Clear:** `clear_queue()` removes all records with the exact scalar queue
  name, including those skipped by pop. An array containing the name does not
  belong to the queue. See [MongoDB pop diagnostics](../05-runbooks/runbook.md#diagnose-mongodb-pops).

**A missing deletion count is not zero.** MongoDB `remove()` and `delete()`
return `False` for an acknowledged zero and `True` for one. Clears return
`None` for any confirmed nonnegative count, including zero. An unconfirmed
or impossible count raises `QueueError` for queues, `BackendConnectionError`
for sets or `StorageError` for storage. [Verify the target](../05-runbooks/runbook.md#verify-mongodb-deletions)
before retrying.

### RabbitMQ direct callers

**Use `pop_with_ack()` for overlapping deliveries.** Pass the returned token
back to the issuing backend. `pop()` has one legacy slot per backend, not per
queue. A tokenless `ack()` or `nack()` acts on that slot; the `queue_name`
argument does not select a delivery.

- **Polling:** `timeout=0` requests one probe. [The first probe and purge
  serialize](../05-runbooks/runbook.md#diagnose-rabbitmq-polls); the timeout
  limits retries, not synchronous broker calls.
- **Reconnect:** an operation that detects a channel change during admission
  raises `QueueError` rather than using the replacement. An old token passed
  to a later call on a new channel is ignored.
- **Clearing:** [settle outstanding deliveries](../05-runbooks/runbook.md#clear-a-rabbitmq-queue)
  on the target queue first. A callback cannot start a conflicting same-queue
  get or purge inside an active purge, or purge during delivery registration.

## `SetBackend` — membership operations

| Member | Signature | Contract |
| ------ | --------- | -------- |
| `add` | `(set_name: str, item: bytes) -> bool` | `True` if added; `False` if already present. |
| `remove` | `(set_name: str, item: bytes) -> bool` | `True` if removed; `False` if absent. |
| `contains` | `(set_name: str, item: bytes) -> bool` | `True` if present. |
| `set_len` | `(set_name: str) -> int` | Number of items in the set. |
| `clear_set` | `(set_name: str) -> None` | Remove all items from the set. |

**Use built-in `bytes` for portable set membership.** All three bundled set
backends reject text, numbers and `None` with `TypeError` before checking the
connection. Fix the argument rather than retrying the connection.

- **Redis** uses the underlying bytes for `add()`, `contains()` and `remove()`.
  A subclass and plain `bytes` with the same contents identify one member.
- **MongoDB** requires the exact `bytes` type, not a subclass, `bytearray` or
  `memoryview`. This also excludes BSON `Binary` values.

**Elasticsearch hashes and stores the same bytes.** `add()` takes one snapshot
of the member for both the stored body and the SHA-256 digest. `contains()` and
`remove()` derive the same document ID: the set name, a colon and the hex
digest. Direct set operations still accept C-contiguous buffers. A noncontiguous
view raises `BufferError` before I/O.

**MongoDB distinguishes an existing member from a rejected insert.** A
successful insert returns `True` without a lookup. On a unique-key conflict,
`add()` reads the primary once and returns `False` only for the exact scalar
`set_name` and `item_hash`. An unconfirmed conflict or BSON encoding failure
(including `DocumentTooLarge`) raises `BackendConnectionError`.
`BackendDupeFilter` then allows the request through rather than dropping it.

`contains()` and `remove()` use the same case-sensitive identity. `set_len()`
counts scalar string hashes under that exact name, stopping at 100,000
matches. At the cap, the result is a lower bound. `clear_set()` removes even
malformed members with that scalar name, but leaves array-valued names alone.

## `StorageBackend` — key/value operations

| Member | Signature | Contract |
| ------ | --------- | -------- |
| `store` | `(key: str, data: bytes, ttl: int \| None = None) -> None` | Store bytes under a key. |
| `retrieve` | `(key: str) -> bytes \| None` | Stored bytes, or `None` if not found. |
| `delete` | `(key: str) -> bool` | `True` if deleted; `False` if absent. |
| `exists` | `(key: str) -> bool` | `True` if the key exists. |
| `ttl` | `(key: str) -> int \| None` | Remaining time-to-live (see below). |
| `clear_storage` | `(prefix: str \| None = None) -> None` | Delete stored keys, optionally by prefix where supported. [Scope varies by backend](#storage-clearing). |
| `list_storage_keys` | `(prefix: str = "", *, limit: int = 1_000) -> list[str]` | Optional maintenance capability; the default raises `NotImplementedError`. No bundled backend currently implements it; only a third-party storage backend that provides bounded listing can support snapshot GC. |

**Pass `bytes` to `store()` when targeting the shared interface.** On a hit,
`retrieve()` returns `bytes`. All five bundled storage backends use the
underlying contents of ordinary `bytes` subclasses. The differences are:

- **Redis and MongoDB** require `bytes` with or without a TTL. MongoDB
  preserves [explicit BSON subtypes](#mongodb-direct-callers) on write.
- **Memcached and DynamoDB** also accept `bytearray` and `memoryview`, including
  strided views. They copy only the selected bytes. Other types raise `TypeError`
  before I/O.
- **Elasticsearch** accepts C-contiguous buffers for direct storage writes, as
  it does for set members. This does not relax the `push()` contract.

When `bytearray` is accepted, its underlying contents also take precedence over
custom `__bytes__` and `__buffer__` methods. See
[Direct backend payloads](../06-guides/user-guides/migration-guide.md#direct-backend-payloads)
if your application relied on those conversions.

Storage failures raise `StorageError` — never a silent sentinel; see the error
hierarchy in [Package Surface](package-surface.md). **An error does not imply
rollback.** Elasticsearch uses `*OutcomeIndeterminateError` subclasses for
ambiguous mutations. Other backends can report partial changes through their
ordinary operation errors. Check the affected records before retrying.

**MongoDB keys are case-sensitive scalar strings.** `store()` requires bytes
(including `b""`) and rejects nonbinary values with `TypeError` before writing.
An [index conflict](../05-runbooks/runbook.md#diagnose-mongodb-write-conflicts)
raises `StorageError` rather than overwriting another key. `retrieve()`,
`exists()` and `ttl()` check the same expiry field. Missing or null `expireAt`
means permanent; an invalid date raises `StorageError`. Cleanup of an expired
value matches both the exact key and the observed date.

### Storage clearing

**Never enable a Memcached flush on a shared server.** `clear_storage(prefix)`
raises `NotImplementedError` for a valid prefix. `clear_storage(None)` is also
disabled by default. Setting `SCRAPY_MEMCACHED_ALLOW_FLUSH_ALL=True` enables
that call and flushes **every key on the server**, including other applications'
keys.

Redis, MongoDB, Elasticsearch and DynamoDB support prefix clearing. **Stop
writers first if the prefix must be empty afterward.** Neither Redis nor
DynamoDB scans provide a snapshot across pages.

Redis checks each scanned key against the connected namespace, storage domain,
literal prefix and logical key grammar before deleting it. `None` selects the
whole storage domain; `""` raises `ValueError`. An unexpected key or an invalid
`DEL` count stops the scan with `StorageError(operation="clear_storage", key=None)`.
The unexpected key is left intact, but a deletion with an invalid reply may
have taken effect. [Check what remains](../05-runbooks/runbook.md#clear-redis-data)
before retrying.

### TTL contract

- `store(..., ttl=None)`: `None` is the permanent-value sentinel. A concrete
  TTL must be a positive integer; zero, negatives, floats, and bools raise
  `ValueError` uniformly across backends.
- `ttl(key)` returns non-negative seconds remaining, or `None` when the key is
  missing, has no TTL, or has already expired. A backend that cannot inspect
  remaining TTL (Memcached) may also return `None` for a live expiring key —
  callers must treat `None` as "no observable live TTL". Corrupt persisted
  storage metadata or data documents raise typed `StorageError`, as do TTL
  values that overflow the backend's time representation. Memcached converts
  relative TTLs above 30 days to an absolute Unix `exptime`; values beyond its
  unsigned 32-bit ceiling (`2**32 - 1`) are rejected before I/O as a redacted
  `StorageError(operation="store")`.
- `list_storage_keys()` is deliberately separate from `clear_storage`. Backends
  that cannot safely enumerate their owned namespace keep the default
  `NotImplementedError`; callers must never emulate listing by clearing or
  guessing physical keys.

## Capability matrix

Which interfaces each bundled backend implements, from the backend registry
(the single source of truth):

| Backend | Queue | Set | Storage |
| ------- | ----- | --- | ------- |
| `redis` | Yes | Yes | Yes |
| `mongodb` | Yes | Yes | Yes |
| `elasticsearch` | Yes | Yes | Yes |
| `kafka` | Yes | — | — |
| `rabbitmq` | Yes | — | — |
| `rocketmq` | Yes | — | — |
| `pulsar` | Yes | — | — |
| `sqs` | Yes | — | — |
| `memcached` | — | — | Yes |
| `dynamodb` | — | — | Yes |

`—` means the backend does not implement the interface; configuring it for
that component fails at config time with `ConfigurationError`.

The `QUEUE_CAPABLE_BACKENDS` / `SET_CAPABLE_BACKENDS` /
`STORAGE_CAPABLE_BACKENDS` constants in `scrapy_extension.backends.connectors`
are bundled-only snapshots (importing them never triggers plugin discovery).
Installed third-party capabilities are visible only through
`scrapy_extension.backends.connectors.capable_backends(capability)` or
`scrapy_extension.backends.registry.get_registry()`. Both `capable_backends()`
and `has_capability()` treat a non-string or string-subclass capability as
absent (empty set / `False`) without invoking subclass methods. Per-backend
maturity and mode details: [STABILITY.md](../../.github/STABILITY.md).
