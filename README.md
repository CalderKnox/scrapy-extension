# Scrapy Extension

**Scrapy Extension lets spiders share a request queue, duplicate history
and item storage across workers.** Start with Redis for all three roles.
Run the [first crawl](https://github.com/CalderKnox/scrapy-extension/blob/main/docs/06-guides/tutorials/first-crawl.md)
twice to verify that the second worker skips a request the first one handled.
You can move each role to a separate backend without changing your spider.

Before adding workers, make callbacks and item writes safe to repeat. Two
workers can accept the same request, and a download can finish before its
items reach storage.

[![CI](https://github.com/azwpayne/scrapy-extension/actions/workflows/ci.yml/badge.svg)](https://github.com/azwpayne/scrapy-extension/actions/workflows/ci.yml)
[![CodeQL](https://github.com/azwpayne/scrapy-extension/actions/workflows/codeql.yml/badge.svg)](https://github.com/azwpayne/scrapy-extension/actions/workflows/codeql.yml)
[![uv](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/uv/main/assets/badge/v0.json)](https://github.com/astral-sh/uv)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/azwpayne/scrapy-extension/blob/main/LICENSE)
[![Python](https://img.shields.io/badge/python-3.11+-blue.svg)](https://github.com/azwpayne/scrapy-extension/releases)

## Contract at a glance

**The defaults provide crash-safe, at-least-once scheduler admission, not
end-to-end item delivery.** With `passthrough` and `set`, the bundled scheduler
marks a request as seen only after the queue accepts it durably.

- **Expect duplicates.** Two workers can enqueue the same new request before
  either publishes the marker. A queue acknowledgement does not confirm
  callback completion or item persistence.
- **Check where state lives.** A crash can lose requests held by a local queue
  strategy or items waiting for a `batched` flush. Local duplicate filters do
  not share history across workers.

## Contents

| Task | Start here |
| --- | --- |
| Run a first crawl | [Install from source](#installation) and [configure Redis](#quick-start), or use the [runnable examples](https://github.com/azwpayne/scrapy-extension/tree/main/examples) |
| Choose services | [Backend capabilities](#backend-capabilities) → [split roles across backends](#multi-backend-coexistence) → [backend settings](#backend-configuration) |
| Add workers or change strategies | [Cross-worker guarantees](#guarantees) → [strategy settings](#pluggable-strategy-layers) → [ack and durability matrix](#ack-and-durability-matrix) |
| Upgrade or recover | [Backlog migration](https://github.com/azwpayne/scrapy-extension/blob/main/docs/06-guides/user-guides/migration-guide.md) · [Operations](https://github.com/azwpayne/scrapy-extension/blob/main/docs/05-runbooks/runbook.md) · [Recovery checks](https://github.com/azwpayne/scrapy-extension/blob/main/docs/05-runbooks/runbook.md#recovery-checks) |
| Extend the package | [Architecture](#architecture) · [Scrapy components](#scrapy-components) · [Backend plugins](https://github.com/azwpayne/scrapy-extension/blob/main/docs/06-guides/developer-guides/backend-plugins.md) · [Testing](#testing) |

## Features

Choose a backend for each role with `SCRAPY_{QUEUE,SET,STORAGE}_BACKEND_TYPE`.
Choose its behavior separately:

| Role | Strategy setting | Default | Alternatives |
| --- | --- | --- | --- |
| Distribute requests | `SCRAPY_QUEUE_STRATEGY` | `passthrough` uses the backend queue | Eight other strategies, including shared priority queues and per-worker delays |
| Filter duplicates | `SCRAPY_DEDUP_STRATEGY` | `set` shares exact membership through `SetBackend` | Local memory, Bloom or Cuckoo filters |
| Store items | `SCRAPY_STORAGE_STRATEGY` | `passthrough` writes each item to `StorageBackend` with optional expiration | `batched` buffers writes for throughput |

### Reference

- [Documentation index](https://github.com/azwpayne/scrapy-extension/blob/main/docs/README.md) · [Examples](#examples) · [Exceptions](#exceptions)
- [Security](https://github.com/azwpayne/scrapy-extension/blob/main/.github/SECURITY.md) · [API stability](https://github.com/azwpayne/scrapy-extension/blob/main/.github/STABILITY.md) · [License](#license)

## Installation

### Source checkout (currently available)

Use Python 3.11+ and `Scrapy>=2.20.0,<3`. Scrapy 2.20.0 fixes
[CVE-2017-14158](https://github.com/advisories/GHSA-h7wm-ph43-c39p) by limiting
memory used by in-flight responses. Update any older Scrapy pin before installing.
This project distributes through GitHub Release artifacts and does not publish to
PyPI. For a source checkout, install the backend extra you need:

```bash
git clone https://github.com/azwpayne/scrapy-extension.git
cd scrapy-extension
pip install -e ".[redis]"
```

### GitHub Release artifacts

After a release, download the wheel or source archive from the matching
[GitHub Release](https://github.com/azwpayne/scrapy-extension/releases). This
project does not publish to PyPI; install the downloaded artifact with
`pip install` and select the backend extra you need where supported. The same
extras work in a source checkout. The core package loads backend dependencies
only when you access a backend class (PEP 562).

### Distribution artifact contents

The wheel is the minimal runtime artifact: it contains the importable
`scrapy_extension` package, `py.typed`, and distribution metadata/license
files. The source distribution is intentionally self-contained for downstream
verification: in addition to the runtime sources it carries the root README and
license, user docs, examples, tests, root `conftest.py`, `uv.lock`, `tools/`
(including the audit-waiver checker), `.github` audit-waiver policy/fixtures,
and the CI workflows those tests inspect. CI installs both artifacts and runs a
locked test subset from an extracted sdist; docs, examples, and tests are not
copied into the wheel.

## Quick Start

For a ready-made project, follow the [example crawl](https://github.com/azwpayne/scrapy-extension/blob/main/examples/README.md#prerequisites).
To use your own Scrapy project, [install the Redis extra](#source-checkout-currently-available)
and start a server at `localhost:6379` if one isn't running:

```bash
docker run -d --rm --name scrapy-extension-redis -p 127.0.0.1:6379:6379 redis:7-alpine
```

> **Local development only:** This Docker command binds Redis to loopback; do
> not use it on shared, cloud, or production hosts.

Use a standard spider in your project's `spiders/` directory:

```python
import scrapy


class MySpider(scrapy.Spider):
    name = "example"
    start_urls = ["https://example.com/"]

    def parse(self, response):
        yield {"url": response.url}
```

Enable all three components in your project's `settings.py`:

```python
SCHEDULER = "scrapy_extension.schedule.scheduler.BackendScheduler"
DUPEFILTER_CLASS = "scrapy_extension.dupefilter.dupefilter.BackendDupeFilter"
ITEM_PIPELINES = {"scrapy_extension.pipeline.pipeline.BackendPipeline": 300}

SCRAPY_BACKEND_TYPE = "redis"
SCRAPY_REDIS_HOST = "localhost"
```

Run the spider in the same environment you used for installation. For a uv
project, run `uv run --no-sync scrapy crawl example` from the project root.
The scheduler, duplicate filter and pipeline manage their own connections. Use
`BackendSpiderMixin` only when your spider needs [direct backend access](#per-spider-settings).

## Backend Capabilities

For one service, choose Redis, MongoDB or Elasticsearch. For a queue-only
broker, keep a separate set for distributed duplicate filtering and a separate
item store. See [how to split roles](#multi-backend-coexistence) and the
[backend matrix](https://github.com/azwpayne/scrapy-extension/blob/main/docs/07-reference/backend-matrix.md)
for deployment modes and delivery guarantees. Select a backend below to open its settings.

| Backend       | Queue | Set | Storage | Modes                                        |
|---------------|-------|-----|---------|----------------------------------------------|
| [Redis](#redis-standalone-sentinel-cluster-deprecated-master_slave-alias) | Yes   | Yes | Yes     | standalone, sentinel, cluster; deprecated primary-only `master_slave` alias |
| [MongoDB](#mongodb-standalone-replica_set-sharded_cluster-atlas) | Yes   | Yes | Yes     | standalone, replica_set, sharded_cluster, atlas |
| [ElasticSearch](#elasticsearch-standalone-cloud) | Yes   | Yes | Yes     | standalone, cloud                            |
| [Kafka](#kafka-standalone-cluster-confluent) | Yes   | No  | No      | standalone, cluster, confluent               |
| [RabbitMQ](#rabbitmq-standalone-cluster-mirrored_queues) | Yes   | No  | No      | standalone, cluster, mirrored_queues         |
| [RocketMQ](#rocketmq-standalone-cluster-cloud) | Yes   | Guard | Guard  | standalone, cluster, cloud                   |
| [Pulsar](#pulsar-standalone-cluster) | Yes   | No  | No      | standalone, cluster                          |
| [SQS](#amazon-sqs-standalonelocalstack-cloudaws) | Yes   | No  | No      | standalone (LocalStack), cloud (AWS)         |
| [Memcached](#memcached-standalone-nosql-kv) | No    | No  | Yes     | standalone                                   |
| [DynamoDB](#dynamodb-standalonelocalstack-cloudaws-nosql-kv) | No    | No  | Yes     | standalone (LocalStack), cloud (AWS)         |

**Yes** means the backend implements the interface, not every optional
operation. **No** means the interface is absent. **Guard** means RocketMQ
rejects set and storage at configuration time with `ConfigurationError`; a
guard class rejects access even if the configuration check is bypassed.

### Clearing queues and settling deliveries

**Kafka clear limitation**: `clear_queue()` raises `QueueError`.
Deleting and recreating a topic is asynchronous and can reuse consumer-group
offsets, so it cannot provide the queue abstraction's safe-clear boundary.
Stop producers/consumers and use an operator-controlled Kafka maintenance or
drain workflow instead.

**RabbitMQ: settle the target queue’s deliveries before clearing.** Purge
removes ready messages, not unacknowledged deliveries. `clear_queue()` refuses
while this backend has unsettled work on that queue. Use `pop_with_ack()` for
overlapping deliveries: `pop()` remembers only the last one across **all**
queues on the backend. Never replay a tokenless ack or nack after reconnecting.
See [safe clearing](https://github.com/CalderKnox/scrapy-extension/blob/main/docs/05-runbooks/runbook.md#clear-a-rabbitmq-queue)
and [polling during contention](https://github.com/CalderKnox/scrapy-extension/blob/main/docs/05-runbooks/runbook.md#diagnose-rabbitmq-polls).

**Pulsar token settlement**: each token returned by `pop_with_ack()` accepts
one successful ACK or NACK. Repeating that action—or racing it with the
opposite action—does not issue another broker call. A client failure raises
`QueueError` and leaves the same token retryable. The token path is independent
of the legacy `pop()` / tokenless settlement slot.

**SQS: stop all writers and drain work you need to keep before clearing.**
Unlike RabbitMQ, Amazon SQS purges in-flight messages too. It can also delete
new sends during the purge. Run `clear_queue()` off the reactor thread and
allow at least 60 seconds **after** the purge request, even if the response
is lost or the call is interrupted. The barrier protects only this backend's
operations on the target queue, not other workers. See the
[SQS clearing procedure](https://github.com/CalderKnox/scrapy-extension/blob/main/docs/05-runbooks/runbook.md#clear-an-sqs-queue).

### Queue depth and storage limits

- Pulsar and RocketMQ cannot query broker backlog through their bundled clients;
  `queue_len()` raises `NotImplementedError`. Scheduler pending detection stays
  conservative and continues polling, while depth-based monitoring and
  backpressure are unavailable.
- Pulsar and RocketMQ also cannot purge queues through their bundled clients;
  `clear_queue()` raises `QueueError` (RocketMQ also raises it while
  disconnected). Kafka's unconditional `clear_queue()` rejection is described
  above.
- Memcached cannot prefix-clear keys. Its only global clear operation is gated
  by `SCRAPY_MEMCACHED_ALLOW_FLUSH_ALL=False` by default. Each operating thread
  uses its own pymemcache client from the validated connection snapshot, so
  concurrent transactions do not share a protocol socket; disconnect drains
  in-flight work and closes every distinct client once.
- SQS depth is an eventually consistent approximation (visible + in-flight +
  delayed counts), not an exact instantaneous value.

## Guarantees

For shared crawls, keep `passthrough` and `set` unless you need a specific
trade-off below. Check [when each backend removes a request](#ack-and-durability-matrix)
separately from how workers share it.

### Per-feature cross-worker behavior

| Layer | Strategy | Cross-worker safe? | Notes |
|---|---|---|---|
| Queue | `passthrough` (default) | Yes | Items remain in the backend queue. Redis/MongoDB/ElasticSearch remove atomically; Kafka/RabbitMQ/RocketMQ/Pulsar/SQS lease or deliver with a per-message ack token. |
| Queue | `delay` | Per-process | In-process `heapq`; clean-close state snapshots use the queue backend's storage capability, or the configured storage component when the queue is queue-only. Hard crashes lose state since the last clean checkpoint. In multi-worker deployments set a stable, unique `SCRAPY_QUEUE_SNAPSHOT_OWNER` (or `SCRAPY_QUEUE_WORKER_ID` fallback) to prevent workers from sharing a snapshot key. |
| Queue | `composite` | Per-process | Ready and delayed work stay local. Clean-close recovery requires the same policy and snapshot owner. |
| Queue | `round_robin` | Per-process | Fair dispatch across `request.meta['source']` using a per-worker index. |
| Queue | `throttle` | Per strategy instance | Requests stay in the backend. Separate instances have independent limits, even in the same process. |
| Queue | `priority` | Yes | Items live in backend-side priority buckets; Kafka and RocketMQ are rejected because their consumers cannot isolate a scan across strategy-created topics. |
| Queue | `time_wheel` | Per-process | Timing wheel and overflow heap are local; the same snapshot capability and owner requirements as `delay` apply. |
| Queue | `work_stealing` | Yes, with explicit topology | Worker queues live in the backend; use stable worker IDs and a complete peer list. Kafka and RocketMQ are rejected. |
| Queue | `ring_buffer` | Per-process | The bounded in-process buffer is the queue; the backend is intentionally bypassed. |
| Dedup | `set` (default) | Yes — exact stored membership | The bundled scheduler checks membership, durably pushes, then publishes the backend marker. Two workers concurrently observing an absent marker may both enqueue; after publication, backend membership is exact. |
| Dedup | `memory` | Per-process | In-process; optional LRU cap via `SCRAPY_DEDUP_MEMORY_MAXSIZE` (default 1,000,000). |
| Dedup | `bloom` | Per-process | Pure-stdlib bit-vector; **never produces false negatives** (a seen URL is always reported seen); false-positive rate is configurable. |
| Dedup | `cuckoo` | Per-process | Pure-stdlib; successful inserts **never produce false negatives**; item-level deletion is fail-safe unsupported because fingerprints can collide; failed-push compensation uses one bounded retry allowance; raises `FilterFull` at capacity (degrades to passthrough + warn-once). |
| Storage | all storage-capable backends | Yes | Via the `StorageBackend` KV+TTL contract. |

### Queue telemetry freshness

Queue-depth monitoring is sampled only while a non-zero cached depth is in its
sampling window: `SCRAPY_QUEUE_DEPTH_SAMPLE_EVERY` bounds real `queue_len()`
probes in that active state. An unknown or zero cache is probed on every call so
drain/idle detection stays fresh. A confirmed pop decrements a cached non-zero
depth immediately. A failed pop never decrements local depth, although a
scheduled depth sample on that attempt may refresh the cache from the backend.
Every pop attempt, including empty polls and backend failures, updates
`queue/last_pop_epoch` and increments `queue/pop_attempt_count` (the legacy
`queue/pop_count` alias is also incremented for existing dashboards).
`ScrapyStatsMonitor` emits the event-sampled rate at
`queue/pop_rate_1m` for the default 60-second window and at
`queue/pop_rate_{N}s` for an overridden window. The rate gauge may freeze when
pop events stop; use the last-pop epoch for freshness. Stats and default-monitor
resolution are best-effort: a failing custom `spider`/`crawler`/`stats` property
or hook cannot mask the queue result, and a falsey spider object still records
stats.

### Contractual promises

| Promise | Where enforced |
|---|---|
| **Fail-fast configuration.** Unknown nested fields and typoed flat `SCRAPY_<BACKEND>_*` names raise `ConfigurationError` (a safe nearest-name suggestion is included only for allowlisted non-sensitive names such as `database`/`SCRAPY_MONGO_DATABASE`). Project cross-field/capability checks also raise `ConfigurationError`; malformed bundled environment scalar text raises `ConfigurationError` attributed to the model field, while direct explicit-argument model construction keeps Pydantic `ValidationError` for field bounds/enums and scalar-grammar failures on float fields (other than Memcached timeouts) and base `Settings` integer fields; boolean/backend-integer scalar-grammar and policy validators raise `ConfigurationError`. Programmatic values that overflow float conversion fail closed as the field's typed redacted error without echoing the integer. Component/manager startup rebuilds configuration failures as `ConfigurationError` with redacted diagnostics. The same redaction and canonical scalar rules apply to `model_validate_json()`, `model_validate_strings()`, and `_secrets_dir` secret-file scalar sources. `ConfigurationError.setting_name` / `.setting_value` are Stable attributes, and sensitive setting names are redacted. | `backends.connectors.resolve_backend_config`, backend settings models; see [STABILITY.md](https://github.com/azwpayne/scrapy-extension/blob/main/.github/STABILITY.md) |
| **Structured credential redaction.** Password/token/API-key fields use `SecretStr`; selected SDK-bound values are additionally wrapped in a repr-redacting `str` subclass. `JSONSerializer` rejects `SecretStr` and `SecretBytes` so they cannot silently become queue/storage payloads. Persistence is possible only after the caller explicitly unwraps to an ordinary string or bytes value (or encrypts to another serializable value); that resulting data is caller-owned. Exception-boundary redaction recognizes sensitive mapping keys supplied as exact `bytes`, inspects only exact built-in strings/bytes/numbers and exact secret wrappers, and releases library-owned wrapper arguments on propagation and control-flow exceptions; hostile subclasses and metadata probes fail closed to static redacted diagnostics. | backend settings models, `backends._redaction`, `backends.base.JSONSerializer`, `exceptions._redaction` |
| **No code execution on the data path.** Serialization is JSON only — never `pickle`, never `eval`. Unknown types raise `TypeError` instead of being silently `str()`-ed. | `backends.base.JSONSerializer` |
| **Input names are validated.** Queue / set / index / topic names match the documented safe subsets; injection-shaped inputs are rejected before use. Names must be exact built-in `str` values (string subclasses are rejected without invoking protocol methods), match the whole string (a trailing newline is rejected), and `max_length` uses the real string length; Memcached and Elasticsearch enforce their 250-byte and 256-byte ceilings before I/O. | `scrapy_extension.core.types.validate_key_name` and backend topic validators |
| **Ack correctness under `CONCURRENT_REQUESTS > 1`.** Deferred-ack backends (Kafka, RabbitMQ, RocketMQ, Pulsar, SQS) carry a per-message ack token so the *specific* popped message is acked. Kafka binds each token to the issuing backend instance, consumer generation, assignment epoch, and delivery attempt. A token from another instance or an earlier attempt cannot commit or rewind a matching offset. Retry/redirect replacements transfer the token through their queue commit; user errbacks returning one or many requests use child tokens and settle the source only after every replacement is accepted. Queue deserialization strips any serialized `_backend_ack_token` metadata and installs only the backend-issued token. Settlement observers retry one rejected provider Deferred attachment; a second rejection fails closed or conservatively releases the source for redelivery without a second broker transition. A public timeout, timer failure, cancellation, or other public-view failure (including a backend error) never erases a confirmed authoritative settlement. The close barrier harvests workers that settle while it waits and re-drains any authoritative settlement accepted during an off-reactor queue close before releasing the dupefilter or managers. The scheduler's `from_settings` gate refuses a backend/plugin that declares single-slot ack unless `SCRAPY_ACK_UNSAFE_CONCURRENT_REQUESTS` is set. | `backends/base.py` (`QueueBackend` ack contract), `backends/kafka.py`, `schedule/scheduler.py` |
| **Queue-before-marker publication.** On the bundled atomic scheduler/dupefilter path, a persistent dedup marker is published only after a crash-durable queue push. Failed pushes discard local intent without deleting a competing worker's marker. Volatile queue strategies use a bounded lifecycle-local shadow; broker-token replacements are rejected before volatile acceptance. | `schedule/scheduler.py`, `dupefilter/dupefilter.py`, `queue/queue.py` |
| **DupeFilter lifecycle admission.** `BackendDupeFilter` transitions `NEW → OPENING → OPEN ⇄ CLEARING → CLOSING → CLOSED`; only `NEW`/`OPEN` admit requests. Clear and close stop admission before waiting for admitted filter calls, and old-epoch commit/forget receipts cannot mutate a replacement generation. A `forget()` racing an in-progress clear waits for that boundary; a failed clear retains the marker for the delayed forget, while a successful clear makes an old-generation forget a stale no-op. Filter and monitor callbacks run outside the lifecycle lock. A temporary lifecycle-unavailable decision is a `QueueError`/`RuntimeError` and the scheduler preserves the request through its enqueue fallback. | `dupefilter/dupefilter.py`, `schedule/scheduler.py` |
| **Lazy backend imports.** Core imports and settings need no backend SDK. Nine backend classes report a missing SDK at import; RocketMQ reports it at `connect()`. | [Import mechanics and install commands](https://github.com/CalderKnox/scrapy-extension/blob/main/docs/03-api/package-surface.md#import-mechanics) |
| **Probabilistic dedup never false-negatives.** Bloom and Cuckoo may produce false positives (a fresh URL reported as "seen"); they will never let a seen URL through as fresh. | `dupefilter/filters/bloom_filter.py`, `dupefilter/filters/cuckoo_filter.py` |
| **Backend capability honesty.** A backend never silently no-ops on an unsupported interface: queue-only backends omit `SetBackend`/`StorageBackend` entirely; RocketMQ set/storage are rejected at config time (`ConfigurationError` guard). The matrix above is the contract. | `backends/base.py` ABCs; `backends/connectors/` capability gates |
| **`py.typed` marker shipped.** Full type annotations on the public surface; downstream type-checkers consume the shipped typing. | `scrapy_extension/py.typed` in the wheel |

### What is **not** promised

- **Shared scheduling or filtering state.** `delay`, `composite`, `round_robin`, `time_wheel`, `ring_buffer`, `memory`, `bloom` and `cuckoo` keep local state. `throttle` limits each strategy instance independently (see table above).
- **Cross-worker single-winner enqueue for a new fingerprint.** The safe order
  is membership read → durable queue push → marker publication, so concurrent
  workers may both enqueue before either marker exists. Consumers must tolerate
  at-least-once replay.
- **Post-queue marker safety for legacy boolean-only dupefilters.** The guarantee
  applies to the bundled atomic `BackendScheduler` + `BackendDupeFilter` path
  (and explicit implementations of that extension). Compatibility fallback to
  `request_seen` / `consume_reservation` / `forget` retains its historical
  add-before-push behavior, including compensating a failed
  `consume_reservation()` call before the fallback enqueue.
- **Stability of the entry-point registration API** (`BackendDescriptor`) — experimental surface with no 3rd-party ecosystem yet; expect possible minor-bump changes. See [STABILITY.md](https://github.com/azwpayne/scrapy-extension/blob/main/.github/STABILITY.md).
- **Stability of fresh hooks** — `on_filter_full` and `backpressure_pause_at` / `backpressure_resume_at` are new; the hook signatures and setting semantics may evolve in a minor bump.
- **Wire compatibility for the SQS / Memcached / DynamoDB LocalStack paths** — exercised via LocalStack in CI; not certified against every AWS region or Memcached server version.

For the full stability/maturity tiering per backend, see [STABILITY.md](https://github.com/azwpayne/scrapy-extension/blob/main/.github/STABILITY.md). To report a security issue, see [SECURITY.md](https://github.com/azwpayne/scrapy-extension/blob/main/.github/SECURITY.md). For what changed in each release, see [CHANGELOG.md](https://github.com/azwpayne/scrapy-extension/blob/main/.github/CHANGELOG.md).

## Multi-Backend Coexistence

Set a global default and override only the roles that need a different
service. For example, route requests through Kafka, track seen requests in
Redis and store items in MongoDB.

| Component | Per-component keys | Fallback (backward compat) |
|-----------|-------------------|------|
| Scheduler (queue) | `SCRAPY_QUEUE_BACKEND_TYPE` / `SCRAPY_QUEUE_BACKEND_SETTINGS` | `SCRAPY_BACKEND_TYPE` / `SCRAPY_BACKEND_SETTINGS` |
| DupeFilter (set) | `SCRAPY_SET_BACKEND_TYPE` / `SCRAPY_SET_BACKEND_SETTINGS` | `SCRAPY_BACKEND_TYPE` / `SCRAPY_BACKEND_SETTINGS` |
| Pipeline (storage) | `SCRAPY_STORAGE_BACKEND_TYPE` / `SCRAPY_STORAGE_BACKEND_SETTINGS` | `SCRAPY_BACKEND_TYPE` / `SCRAPY_BACKEND_SETTINGS` |

A component with its own backend type uses its own settings. Otherwise it
inherits the global backend type and settings. Match each enabled component to
a [supported capability](#backend-capabilities).

### Example: queue in Redis-Cluster, dedup fingerprints + scraped data in MongoDB

```python
# settings.py
SCHEDULER = "scrapy_extension.schedule.scheduler.BackendScheduler"
DUPEFILTER_CLASS = "scrapy_extension.dupefilter.dupefilter.BackendDupeFilter"
ITEM_PIPELINES = {"scrapy_extension.pipeline.pipeline.BackendPipeline": 300}

# Queue: Redis-Cluster
SCRAPY_QUEUE_BACKEND_TYPE = "redis"
SCRAPY_QUEUE_BACKEND_SETTINGS = {
    "mode": "cluster",
    "cluster_startup_nodes": ["redis-1:6379", "redis-2:6379"],
    "namespace": "crawler-prod",
    "ssl_enabled": True,
    "ssl_cafile": "/etc/ssl/redis-ca.pem",
}

# Dedup fingerprints: MongoDB
SCRAPY_SET_BACKEND_TYPE = "mongodb"
SCRAPY_SET_BACKEND_SETTINGS = {
    "uri": "mongodb://mongo:27017",
    "database": "scrapy",
    "tls_enabled": True,
}

# Scraped data: MongoDB, sharing the same connection
SCRAPY_STORAGE_BACKEND_TYPE = "mongodb"
SCRAPY_STORAGE_BACKEND_SETTINGS = SCRAPY_SET_BACKEND_SETTINGS.copy()
```

`ConnectionManager` pools connections by `backend_type:settings_digest`. The
two MongoDB roles share a connection because their normalized settings match.

## Pluggable Strategy Layers

Change one setting per layer; no spider code changes are required. The defaults
are `set` for duplicate filtering and `passthrough` for both queues and storage.

### Dedup strategy — `SCRAPY_DEDUP_STRATEGY`

`BackendDupeFilter` delegates to a `MembershipFilter`:

| Strategy | Exact? | Cross-worker? | Delete? | Notes |
|----------|--------|---------------|---------|-------|
| `set` (default) | yes | yes | yes | Shared exact membership via `SetBackend` |
| `memory` | yes | no | yes | in-process, optional LRU cap (`SCRAPY_DEDUP_MEMORY_MAXSIZE`) |
| `bloom` | no (FP) | no | no | pure-stdlib bit-vector; `SCRAPY_DEDUP_BLOOM_CAPACITY` / `_ERROR_RATE` |
| `cuckoo` | no (FP) | no | no (clear only) | pure-stdlib; `SCRAPY_DEDUP_CUCKOO_CAPACITY` / `_ERROR_RATE` |

Probabilistic filters never produce false negatives; in-memory filters are
per-process (single-worker). Use `set` for multi-worker exact dedup. If item-level removal is required, choose the exact `memory` or `set` strategy; Cuckoo supports only `clear()` for a whole-filter reset.

A Bloom filter tests all supported hash counts from 1 through the 64-hash work
cap, chooses the smallest valid bit vector (preferring fewer hashes on ties),
and limits that vector to a conservative 128 MiB per instance.
Capacity/error-rate combinations that require more fail during configuration
before allocation.

The default `set` strategy requires a set-capable backend. Queue-only backends
can use a local `memory`, `bloom`, or `cuckoo` filter, but those filters do not
deduplicate across workers. For distributed exact dedup, bind
`SCRAPY_SET_BACKEND_TYPE` to Redis, MongoDB, or ElasticSearch.

### Queue semantics — `SCRAPY_QUEUE_STRATEGY`

`BackendQueue` uses a `QueueStrategy` to push and pop serialized requests:

| Strategy | Behavior |
|----------|----------|
| `passthrough` (default) | delegates directly to `QueueBackend` |
| `delay` | holds items until `now + delay`; per-request via `request.meta['delay']` or `SCRAPY_QUEUE_DELAY_DEFAULT` |
| `composite` | combine delays and rate limits with source fairness and ordering within each source |
| `round_robin` | fair dispatch across `request.meta['source']` (no starvation) |
| `throttle` | spaces successful deliveries per strategy instance (`SCRAPY_QUEUE_THROTTLE_MIN_INTERVAL`) |
| `priority` | strategy-layer priority buckets for backends without native priority |
| `time_wheel` | hashed timing wheel for many short delays (`SCRAPY_QUEUE_DELAY_DEFAULT` when no per-request delay is set); in-process timing state |
| `work_stealing` | own queue first, then steal from peer queues when idle |
| `ring_buffer` | bounded in-process circular buffer with explicit overflow policy |

`delay`, `composite`, `round_robin`, `throttle`, `time_wheel`, `work_stealing`, and `ring_buffer` keep some state in-process. `passthrough` keeps requests in the shared backend. See [Ack and durability matrix](#ack-and-durability-matrix) before using a stateful strategy in production.

#### Composable local scheduling

Choose `composite` when a worker needs to honor release times, share turns
across sources, and order requests within each turn. For example, give a
continuously backlogged catalog three requests per one from reviews:

```python
SCRAPY_QUEUE_STRATEGY = "composite"
SCRAPY_QUEUE_COMPOSITE_GROUP = "weighted_fair"
SCRAPY_QUEUE_COMPOSITE_WEIGHTS = {"catalog": 3, "reviews": 1}
SCRAPY_QUEUE_COMPOSITE_ORDER = "aging_priority"
SCRAPY_QUEUE_COMPOSITE_AGING_SECONDS = 30
SCRAPY_QUEUE_THROTTLE_MIN_INTERVAL = 0.25
```

Tag requests with `meta={"source": "catalog", "delay": 2}`. A positive delay
replaces the default. Missing or zero delay uses `SCRAPY_QUEUE_DELAY_DEFAULT`.
The worker chooses among ready requests in three steps:

1. **Eligibility.** Release due items in deadline order. The global interval
   spaces successful pops. A blocked poll spends no source turn.
2. **Source.** `global` pools all items. `round_robin` cycles active sources.
   `weighted_fair` picks the least virtual service and charges `1 / weight`
   per request. New and returning sources start at the active minimum. Shares
   measure dispatch counts, independent of download time or response size.
3. **Order.** `fifo` serves oldest ready first; `lifo` serves newest first.
   `priority` favors higher Scrapy priority. Both LIFO and strict priority can
   starve older requests. `aging_priority` adds ready seconds divided by the
   aging interval to the priority, continuously. Earlier ready sequence wins
   equal scores. This lets older work compete with higher-priority arrivals
   when priorities are bounded.

Deque operations cost O(1). Heap updates cost O(log D) per delayed item,
O(log G) per weighted source update and O(log B) per priority operation,
where D is delayed depth, G active sources and B the selected bucket size.
Aging uses a fixed key because the current-time term is common to all scores.
Depth is O(1) and includes held items. Memory grows with pending work and
configured weights. See the [runbook](https://github.com/azwpayne/scrapy-extension/blob/main/docs/05-runbooks/runbook.md#switch-queue-semantics)
for recovery and [configuration](https://github.com/azwpayne/scrapy-extension/blob/main/docs/07-reference/configuration.md) for defaults.

#### Request validation and routing

`BackendQueue.push()` validates the serialized request fields against the same
wire contract used on pop before any queue mutation: boolean or out-of-range
priorities, non-boolean `dont_filter`, non-string flags, malformed cookies,
empty or dunder callbacks/errbacks, and other wire-invalid fields fail without
enqueueing. Numeric-subclass conversion failures are classified as invalid
delay/priority rather than escaping as untyped errors. Push also consumes
`request.meta["delay"]` and `request.meta["source"]` from the live request and
does not serialize them, so a re-pushed request is delayed and routed only
once. A popped wire envelope cannot smuggle the internal ack-token key:
deserialization removes any serialized copy and installs only the token
returned by the backend pop. The Redis, MongoDB, and ElasticSearch `push()`
methods validate `priority` as a finite non-boolean number before I/O
(`ValueError`) and accept the public `item=` keyword.

#### How workers find ready requests

**Choose `delay` for per-request deadlines or `time_wheel` for many short
waits.** A wheel slot becomes eligible on the first tick at or after its
request's deadline. Delays longer than one rotation use their deadlines
without tick rounding. Both strategies need a worker to poll.

For either strategy, `pop` and `pop_with_ack` use one timeout. Time spent
publishing ready requests reduces the remaining backend wait. If a release
falls exactly at the deadline during an empty wait, the worker publishes it
and checks the live queue once more without waiting. `timeout=0` publishes
due work and checks once. Neither mode interrupts a synchronous backend call.
See [Diagnose delayed requests](https://github.com/CalderKnox/scrapy-extension/blob/main/docs/05-runbooks/runbook.md#diagnose-delayed-requests)
for timing examples.

**Use `priority` when urgent requests should go first.** The default three
buckets separate positive, zero and negative Scrapy priorities. Workers check
buckets from highest to lowest and spend only the remaining timeout waiting
on the highest bucket. After an empty wait, they check all buckets again
without waiting. [More buckets mean more backend calls on an empty queue](https://github.com/CalderKnox/scrapy-extension/blob/main/docs/05-runbooks/runbook.md#diagnose-priority-queue-latency).

**Use `throttle` to space deliveries on one strategy instance.** A successful
`pop` or `pop_with_ack` starts the interval. Until it ends, calls return empty
rather than sleeping. Separate instances can deliver at the same time, even in
one process. [Check the limit before adding workers](https://github.com/CalderKnox/scrapy-extension/blob/main/docs/05-runbooks/runbook.md#diagnose-throttled-pops).

**Use `work_stealing` to check peer queues after the local queue.** Both pop
methods scan peers in round-robin order. Backend lookup, the local probe,
lock contention and peer waits all count against [one caller timeout](https://github.com/CalderKnox/scrapy-extension/blob/main/docs/05-runbooks/runbook.md#diagnose-work-stealing).

- **Time runs out:** the next scan starts at the first unprobed peer. After a
  successful steal, it starts after the peer that delivered work.
- **Time remains after an empty scan:** wait on the local queue for at most
  the remainder. If that wait returns empty, recheck the local queue and any
  configured peers once without waiting.
- **Peer lock is busy:** a zero-timeout call or final rescan still checks
  the local queue but skips the peer scan.

#### When a push counts as durable

Only a literal `True` receipt permits a persistent dedup marker or source-token
ACK. `BackendQueue` fixes the route before serialization and obtains the receipt
from the backend or circuit breaker generation that performed the push. Unknown
custom queues, older third-party backends, and custom `QueueStrategy`
implementations remain conservatively volatile. The legacy
`is_push_durable(*, delay, source)` hook is retained for compatibility but is
not commit evidence; overriding it alone no longer opts a route into durable
publication. Ordinary volatile pushes remain usable through the lifecycle-local
dedup shadow, while source-token transfers fail closed before local mutation or
remain unacked after a backend policy rejection.

#### Queue names and migration

`priority` and `work_stealing` fan out one logical queue into multiple physical
queues. Their default `v2` names are versioned, length-delimited digests of the
complete strategy namespace, logical queue, and bucket/worker identity. This
keeps generated queues distinct from one another and from a literal
`passthrough` queue such as `jobs:p0`; Kafka-invalid separators and backend name
limits are avoided as well. Digests encode text with UTF-8 `surrogatepass`, so
arbitrary Python string identities (including lone surrogates) map
deterministically instead of raising. They fail fast with Kafka and RocketMQ
because those backends cannot isolate a pop to one strategy-selected topic.

There is no automatic dual-read of old colon-delimited fan-out queues. For a
one-time migration, stop all writers, drain the old backlog with
`SCRAPY_QUEUE_NAME_GENERATION="legacy_v1"` — the validated settings knob that
selects the legacy colon layout (default `v2`; invalid values fail fast) —
stop those drainers, then switch the whole worker group back to the default
`v2` generation. Never run both generations concurrently. Backend-delegating
strategies (`passthrough`, `delay`, `throttle`, `priority`, `time_wheel`, and
`work_stealing`) preserve MQ ack tokens where supported. `composite`, `round_robin`, and
`ring_buffer` are fully local and intentionally bypass broker durability.
With `ring_buffer`'s explicitly lossy `drop_oldest` policy, an overwritten
request remains in the lifecycle-local dedup shadow until that bounded shadow
evicts it or the queue lifecycle ends; the drop is therefore terminal for that
worker lifecycle rather than an automatic retry signal. The built-in deque
`drop_oldest` path evicts in O(1) and restores the buffer if insertion fails;
custom deque subclasses use the staged-copy path.

#### Restoring and retiring snapshots

`delay`, `composite`, `round_robin`, `time_wheel`, and `ring_buffer` implement clean-close
snapshots. Redis, MongoDB, and Elasticsearch queues use their own storage
capability. For a queue-only backend, set `SCRAPY_STORAGE_BACKEND_TYPE` (and
its settings) to a storage-capable backend; the scheduler independently uses
that manager for snapshots even when no item pipeline is enabled. A legacy
queue-only global configuration with no storage component may still start and
may close empty local state, but a nonempty stateful strategy fails clean close
rather than silently discarding held work; use explicit `close(lossy=True)` only
when that loss is intended. In a multi-worker deployment, configure a stable unique
`SCRAPY_QUEUE_SNAPSHOT_OWNER` per worker; when omitted,
`SCRAPY_QUEUE_WORKER_ID` is the fallback.

**Drain named projects before upgrading.** Verify checkpoint ownership and
use the original configuration to drain pending work. Named projects no longer
read unscoped checkpoints. Keep default storage separate from old named-project
data. See [snapshot migration](https://github.com/CalderKnox/scrapy-extension/blob/main/docs/06-guides/user-guides/migration-guide.md#check-storage-and-identity).

After restore, the checkpoint stays in storage until a clean close replaces it
or a clean drain deletes it. A crash may replay processed entries, but it
cannot lose the only copy of unprocessed entries.

- **Retire a checkpoint.** Every snapshot, legacy key and tombstone deletion
  requires a read-back confirming absence, even if the driver reports success.
  If the key is present or unreadable, close remains retryable and the legacy
  checkpoint or tombstone still protects against stale restores.
- **Recover from a read failure.** If startup cannot read an eligible legacy
  checkpoint and there is no replacement, close removes only the empty-state
  tombstone, leaving the old data reachable. Unavailable storage or an
  unconfirmed tombstone deletion prevents destructive cleanup. An unreadable
  current manifest or chunk blocks new snapshots. Verify the in-memory state
  before calling `BackendQueue.reset_snapshot()` or explicitly aborting with
  loss before teardown.
- **Reclaim orphaned v7 chunks.** There is no automatic collection. Stop
  writers first, then use `SnapshotRepository.gc()` with a storage plugin that
  supports bounded key listing. No bundled backend currently implements
  `list_storage_keys()`. Unsupported storage raises a maintenance-unavailable
  error; only deletions confirmed by read-back count toward the result.
- **Retry an interrupted close.** Retrying `BackendQueue.close()` notifies
  waiting callers of success if strategy cleanup already finished, or of a
  retryable failure otherwise. A same-thread close from a strategy cleanup
  hook is rejected without changing the outer close result.

### Storage strategy — `SCRAPY_STORAGE_STRATEGY`

Storage strategy names are case-sensitive and must use the documented lowercase
values (`passthrough` or `batched`). `BackendPipeline` delegates item writes to a
`StorageStrategy`:

| Strategy | Behavior | Durability note |
|----------|----------|-----------------|
| `passthrough` (default) | writes each serialized item directly to the selected `StorageBackend` | backend durability applies immediately after `store()` returns |
| `batched` | buffers backend-bound records and flushes them in global insertion order at threshold / spider close | every record retains the exact backend passed to its `store()` call through age/manual/close drains and partial-failure retry; accepted work is capped across the retry buffer and in-flight snapshot (default: `2 × threshold`), and a full strategy raises `StorageBackpressureError` before accepting another item. One `BatchedStorageStrategy` has one lifecycle owner; a distinct second pipeline attachment is rejected. A hard crash before or during flush can lose buffered or in-flight work. |

DynamoDB checks the 400 KiB item limit, including key and attribute overhead,
before batched admission. An oversized record is rejected before it can block
the remaining buffer.

Use `passthrough` when item loss is unacceptable. Use `batched` only when throughput is worth the crash-before-flush trade-off and duplicate writes are acceptable after partial flush retry.

`SCRAPY_PIPELINE_MAX_STORAGE_ERRORS` defaults to **10**: the eleventh
consecutive storage failure raises `BackendError` instead of being reported as a
successful item. Set it explicitly to `None` only when best-effort loss is an
intentional policy; the public `Settings` model, `BackendPipeline` factory, and
runtime constructor use the same default.

#### Buffer limits and shutdown

Set `SCRAPY_STORAGE_BUFFER_MAX_PENDING` to an integer no smaller than the
batch threshold when a tighter or larger live backlog is appropriate. The cap
counts both records still buffered and records detached for a currently blocked
backend flush, so it prevents unbounded process memory growth during an outage.

Direct `BatchedStorageStrategy.flush()` is a truthful durability operation: if
another flush still owns the drain lock after the bounded wait, it raises
`StorageError` and retains pending work instead of returning successfully.
`close()` likewise returns only after its drain completes. An item admitted
before close is allowed to finish its ordered store, and close waits for both
active stores and pending async item admissions; only admissions arriving after
close is requested are rejected. Duplicate `open_spider()` for the already-open
spider is idempotent, while a different spider is rejected and a duplicate
concurrent async open does not start a second lifecycle attempt. In synchronous
mode a close waiting behind an in-progress open receives the single teardown
transaction; if that open fails, rollback retains the opening fence until its
close completes before waking the waiter. An async close
continues teardown even if spider resolution fails, and an unobservable close
wait operation fails the close so state is released for retry instead of
tearing down beneath an active construction. If a strategy or `BackendPipeline.close_spider()`
call raises before that barrier, the pipeline enters a retry-only closing state:
`process_item()` and `open_spider()` reject new admissions, the connection
manager remains owned, and the caller **must retry close** until it succeeds. A
successful retry drains the retained tail before releasing the manager.

### Queue and dupefilter isolation

**Keep requests and fingerprints separate by project and spider.** The Scrapy
factories default to `scheduler-queue:{project}:{spider}` and
`dupefilter:{project}:{spider}`. `{project}` is Scrapy's `BOT_NAME` (or
`default` when no crawler settings exist), and `{spider}` is the spider name.
Substitution happens once: placeholders inside either name stay literal.

A named spider also checks each request's project and spider fields by default:

| Envelope identity | What the worker does |
|---|---|
| Both fields omitted | Reads the legacy request. |
| Two nonempty strings matching this worker | Continues decoding the request. |
| Two nonempty strings naming another owner | Nacks the delivery or republishes the original bytes after an atomic pop. |
| One field missing, or either value `null`, `""` or not a string | Raises `SerializationError` and treats the delivery as [poison](https://github.com/CalderKnox/scrapy-extension/blob/main/docs/05-runbooks/runbook.md#poison-payload-handling). |

For unmarked legacy request bodies, `SCRAPY_QUEUE_LEGACY_BODY_FORMAT` defaults
to `auto` (Base64 first, UTF-8 fallback). Set `utf8` when draining raw text
producers: `test` is also valid Base64. Use `base64` for strict decoding.
Drain mixed formats separately. Current marked bodies always use Base64.
JSON encoding and decoding both limit the wire representation to 900 nested
containers, including generated type markers.

Direct `BackendQueue` instances without a spider skip this check. Setting
`SCRAPY_QUEUE_ALLOW_CROSS_SPIDER = True` also bypasses it, including the check
for malformed stamps. Use this only when the application handles routing.

For a [shared-key migration](https://github.com/CalderKnox/scrapy-extension/blob/main/docs/06-guides/user-guides/migration-guide.md#pipeline-failure-policy-and-key-isolation),
set literal `SCRAPY_QUEUE_KEY` and `SCRAPY_DUPEFILTER_KEY` values while draining
the old queue. Re-enqueue into the new namespaced keys before removing the overrides.

### Ack and durability matrix

| Surface | Ack / state boundary | Crash behavior | Operational guidance |
|---|---|---|---|
| Redis / MongoDB / ElasticSearch queue pop | atomic backend pop; scheduler ack is inert; Redis does not replay an outcome-ambiguous transport failure; ElasticSearch conditionally quarantines structurally identified corrupt payload hits within a 32-record-per-pop budget | item is removed once popped; a later callback/pipeline crash can lose downstream item work. A lost Redis response may hide one already-consumed item, but the SDK will not consume a second item in the same call | pair with idempotent callbacks/pipelines when end-to-end exactly-once matters; reconcile an ambiguous Redis failure before another pop |
| Kafka / RabbitMQ / Pulsar queue pop | per-message token stored in request meta and acked on Scrapy `response_received` or `spider_error` (download-level) | crash before ack redelivers; crash after downloader response but before callback/pipeline completion can drop downstream processing | safe under `CONCURRENT_REQUESTS > 1`; RabbitMQ push waits for publisher confirmation, but a durable receipt additionally requires `durable=True`, `auto_delete=False`, `exclusive=False`, and `delivery_mode=2` on the connected generation |
| SQS / RocketMQ queue pop | per-message token plus a finite broker visibility/invisibility lease; settlement remains tied to Scrapy `response_received` or `spider_error` | an unacked message becomes deliverable again when the lease expires, including while a slow download is still running | no automatic lease renewal; set the lease above maximum pop-to-response time. SQS nack is immediate; RocketMQ nack uses its 10-second floor |
| Backend/plugin declaring `supports_concurrent_ack=False` | single ack slot only | `CONCURRENT_REQUESTS > 1` raises at startup unless `SCRAPY_ACK_UNSAFE_CONCURRENT_REQUESTS=True` | keep `CONCURRENT_REQUESTS=1` for such backends, or choose one with a real in-flight ack set |
| Stateful queue strategies | in-process scheduling/fairness/rate/buffer state, with best-effort snapshot only where implemented | hard crash can lose held strategy state even if backend queue survives; a token-bearing replacement is rejected before entering volatile delay/time-wheel/round-robin/composite/ring-buffer state | use a backend-durable push path (`passthrough`, `priority`, `work_stealing`, `throttle`, or zero effective delay) when replacing an unacked broker delivery |
| `batched` storage | backend-bound in-process item buffer before backend `store()` | hard crash before flush loses buffered items and a crash during a detached in-flight flush can lose that work; partial store exceptions retry the backend-bound unwritten tail in global FIFO order; a second pipeline owner is rejected | keep every caller-provided backend alive until drain; prefer `passthrough` when persistence must happen before item acknowledgement |

Within a live TimeWheel drain, each slot entry remains owned until its backend
push returns. A failure keeps the failing item and untouched tail in their
original order, while a confirmed prefix is removed. If the backend accepts an
item and a process-control signal arrives before local removal, retry may
publish that one item again; consumers must retain at-least-once idempotence.

Ack is tied to Scrapy downloader response delivery — `response_received` or
`spider_error` — not spider callback or item pipeline completion. If a crawl must
tolerate process death after response download but before item persistence, make
item processing idempotent and use a durable storage strategy/topology; do not
read the queue ACK as a pipeline-level at-least-once guarantee.

Callback copies follow normal duplicate filtering even while the response ACK
is pending. Retry and redirect replacements before response delivery retain
the source handoff. Atomic pop recovery runs before checkpointing; ordinary
transient retries that succeed count as recovery. Schedule close outside an
active atomic pop monitor callback to avoid a reentrant close error.

Replacement publication and source acknowledgement are two broker operations,
not one distributed transaction. The scheduler orders them as “replacement
commit, then source ACK,” so a crash in between can publish a duplicate after
source redelivery but cannot lose both copies. Keep deduplication enabled and
make `dont_filter=True` replacement handlers idempotent. If the replacement
would enter only process-local strategy state (`delay`/`time_wheel` with a
positive effective delay, `composite`, `round_robin`, or `ring_buffer`), the push fails
closed before mutating that state and leaves the source unacknowledged.

Pulsar and RocketMQ do not expose queue depth through the bundled clients.
Their scheduler stays conservative (`has_pending_requests()` returns true when
depth is unavailable) and continues polling, but depth-driven backpressure and
`queue/depth` monitoring cannot operate.

## Backend Configuration

Set `SCRAPY_BACKEND_TYPE` to the backend that covers all enabled roles, or
use [per-component settings](#multi-backend-coexistence). For individual
fields, the first explicit value wins:

1. Nested Scrapy `*_BACKEND_SETTINGS` dictionary
2. Flat Scrapy setting, such as `SCRAPY_REDIS_HOST`
3. Environment variable of the same name
4. Model default

Unknown or malformed values fail at startup. See the [configuration reference](https://github.com/azwpayne/scrapy-extension/blob/main/docs/07-reference/configuration.md)
for accepted values and error types.

### Reactor and scheduler latency contract

`SCRAPY_REACTOR_IO_TIMEOUT` defaults to **5 seconds** and is bounded to 60
seconds. Pipeline storage/open/close, scheduler queue close/connection
warm-up/release, spider-mixin lifecycle waits (manager connect/close when a
crawler is attached; crawler-less instances keep the 5-second default), and
deferred broker acknowledgements run synchronous backend SDK calls in
Twisted's thread pool so a slow backend does not stop the reactor heartbeat.
Pipeline store and close deadlines include time waiting behind earlier writes.
Timed-out queued writes can still run. Writes remain FIFO and close retains
ownership until the worker finishes; a caller-visible timeout does not cancel a Python thread or pretend
that a write/ack completed.

Scrapy's `Scheduler.enqueue_request()`, `next_request()`, and
`has_pending_requests()` are inherently synchronous and cannot return a
Deferred. They remain bounded synchronous calls: manager retry **waits** are
capped by this setting, while the selected backend's native socket/RPC timeout
must bound each individual request. Configure both policies; this extension
cannot interrupt an arbitrary synchronous third-party SDK call from the reactor
thread. A slow backend can therefore still delay one scheduler poll up to its
native timeout, but cannot add unbounded retry sleeps. Use an async-capable
backend or a smaller native timeout when a tighter heartbeat budget is needed.

### Redis (standalone, sentinel, cluster; deprecated master_slave alias)

**Use a unique namespace and treat a returned payload as consumed.** Redis
removes the item during `pop()`; there is no later acknowledgement. If the
reply is lost, reconcile the work before popping again. A cleanup-limit
error is different: the script discarded 16 entries with missing payloads
and left the rest of the queue untouched.
[Diagnose Redis pops](https://github.com/CalderKnox/scrapy-extension/blob/main/docs/05-runbooks/runbook.md#diagnose-redis-pops).

```python
SCRAPY_BACKEND_TYPE = "redis"
SCRAPY_REDIS_HOST = "localhost"
SCRAPY_REDIS_PORT = 6379
SCRAPY_REDIS_NAMESPACE = "my-crawler"  # unique per application/deployment
```

Redis physical keys are now isolated as `<namespace>:set:*`,
`<namespace>:storage:*`, and hash-tagged `{<namespace>:queue:<name>}:*` keys. There is
deliberately no fallback to the legacy unnamespaced layout because that could
read or delete another application's keys in a shared database. Persistent
deployments must drain or explicitly migrate the old keys before upgrading;
see the [migration guide](https://github.com/CalderKnox/scrapy-extension/blob/main/docs/06-guides/user-guides/migration-guide.md#redis-physical-key-layout).

Redis topology settings are deliberately explicit:

| Mode | Effective topology | Required limits |
|------|--------------------|-----------------|
| `standalone` | one static primary at `host:port` | `db >= 0` |
| `master_slave` | deprecated primary-only alias of `standalone` | `replicas=[]`; `read_from_replicas=False`; no discovery, load balancing, replica reads, or failover |
| `sentinel` | Sentinel-discovered primary | non-empty `sentinels` and `sentinel_master_name`; data and control credentials are configured separately |
| `cluster` | redis-py Cluster discovery/sharding | `db=0`; startup seeds are optional and otherwise fall back to `host:port` |

Use `standalone` for a static primary or Sentinel for discovery and failover.
The first validated `master_slave` connection emits `FutureWarning`. Replica
settings never routed reads; non-empty replica lists and replica reads are
rejected because asynchronous replication can leave queue depth, duplicate
checks and stored items stale.

`SCRAPY_REDIS_CLUSTER_MAX_REDIRECTS` (default 5, range 0–100) controls each
Cluster client's own MOVED/ASK/TRYAGAIN continuation budget. It does not enable
transport retry: the initial attempt is separate, and the data-plane
`Retry` count remains zero. Cluster supports database zero only; use the Redis
namespace or a separate Cluster for isolation.

Hosts are bare ASCII DNS names, canonical IPv4 addresses, or IPv6 addresses.
Active Sentinel and Cluster list entries use `host:port` or `[IPv6]:port`; the
deprecated replica list must remain empty. Scalar ports accept integers or
ASCII decimal text only. URI schemes, userinfo, paths, queries, fragments,
whitespace/control characters, non-ASCII port digits, and legacy numeric IPv4
spellings fail before SDK construction without echoing the address. Legacy
numeric IPv4 lookalikes include `127.1`, `0177.0.0.1`, `2130706433`,
`0x7f.0.0.1`, and bare `0x` labels such as `0x.1`; use a canonical dotted quad
or DNS name. Non-selected topology nodes and non-default mode controls fail
rather than being ignored.

**Reconnect explicitly after a failed `ping()` or a configuration change.**
Call `disconnect()` and then `connect()`. Calling `connect()` alone on an
active client does not check health or apply new settings. Each operation
uses one client and namespace snapshot.

- During disconnect, new operations are rejected. A waiting timed pop raises
  `QueueError` instead of polling again. Keep any payload an in-flight command
  returns, including `b""`.
- Admitted operations drain before their clients close. A storage clear cannot
  scan through one client and delete through a replacement. If it fails, some
  deletes may already have succeeded.
- After teardown, a **new** operation can connect lazily. The raw `client`
  property has no lease after it returns; do not retain it across reconnects.
  See [Redis reconnect and shutdown](https://github.com/CalderKnox/scrapy-extension/blob/main/docs/05-runbooks/runbook.md#redis-reconnect-and-shutdown-boundary).

Bundled Redis data commands are not automatically replayed after an
outcome-ambiguous connection, write, or response failure. Redis may have
committed a push, pop, set mutation, or delete before its response was lost;
sending the command again could duplicate a push, consume another queued item,
extend a TTL, or change a boolean mutation result. The explicit zero-replay
policy discards the failed connection but cannot roll back or reveal the first
attempt's outcome. Protocol continuations after the server explicitly reports
that execution did not occur, such as NOSCRIPT or Cluster MOVED/ASK/TRYAGAIN,
remain available. Do not blindly repeat an ambiguous push or pop; reconcile or
deduplicate at the application boundary.

redis-py uses the same Cluster outer-retry count for transport failures and
ClusterDown/SlotNotCovered responses. Setting that count to zero therefore
also makes those two topology failures fail fast; MOVED/ASK/TRYAGAIN routing
uses the separately bounded protocol continuation budget above. A slot missing
during initial target selection is not guaranteed to refresh topology on a
later ordinary command. After a typed topology failure, explicitly
`disconnect()` / `connect()` to build a fresh generation; reconcile an
outcome-ambiguous mutation before repeating it.

`SCRAPY_REDIS_RETRY_ON_TIMEOUT` remains accepted with its historical default
for configuration compatibility, but is deprecated and neither value enables
data-plane replay; remove it from new configurations. Explicit use emits a
`FutureWarning` when the backend is constructed. The separate
`SCRAPY_REDIS_SENTINEL_RETRY_ON_TIMEOUT` setting applies only to read-only
Sentinel discovery: `True` permits at most one immediate SDK retry after a
timeout for each control request. This per-request Retry policy does not retry
authentication failures, although Sentinel may continue to another configured
endpoint. The ConnectionManager's connection-attempt policy remains separate,
and the discovered Redis master still uses the zero-replay data policy.

In Sentinel mode, `SCRAPY_REDIS_SSL_ENABLED=True` secures both Sentinel
discovery and the discovered master. Configure `SCRAPY_REDIS_SSL_CAFILE`; when
using mTLS, provide `SCRAPY_REDIS_SSL_CERTFILE` and
`SCRAPY_REDIS_SSL_KEYFILE` together. Hostname verification remains enabled by
default. This is one transport policy—there is no silent plaintext Sentinel
control-plane fallback. Supplying any CA/certificate/key path while TLS is
disabled is rejected rather than silently opening a plaintext connection.
`sentinel_username` / `sentinel_password` authenticate only the discovery
plane; `username` / `password` authenticate only the discovered data plane,
with no fallback between them. With S Sentinel addresses, `max_connections` is
a per-pool cap across S control pools plus one data pool, not a generation-wide
total. An unset limit is normalized to the effectively-unbounded value
(`2**31`) so redis-py 8's 100-connection default cannot silently cap the
pool.

Bundled queue and storage APIs remain byte-oriented. If
`SCRAPY_REDIS_DECODE_RESPONSES=True`, redis-py receives `surrogateescape` and
the backend losslessly converts decoded strings back to bytes, including
non-UTF-8 payloads consumed by atomic Lua pop. Public typed operation errors do
not copy redis-py exception or response text; terminal boundaries also discard
the original exception chain (`__cause__`/`__context__` are unset). Malformed
queue/set length replies raise typed `QueueError`/`BackendConnectionError`
errors, and malformed storage TTL replies raise typed `StorageError` rather than
being coerced.

Authenticated plaintext is preserved only for direct, literal-loopback
standalone Redis and MongoDB development connections. This narrow compatibility
path excludes Redis Sentinel/Cluster and MongoDB replica-set/sharded/Atlas
modes, even when a discovery seed is loopback. For Redis discovery modes the
anonymous-plaintext exemption is excluded too: `SCRAPY_REDIS_ALLOW_REMOTE_PLAINTEXT=True`
is required even when every configured Sentinel or Cluster seed is loopback.
The deprecated primary-only `master_slave` alias is a direct connection mode
and keeps the standalone *anonymous-plaintext* loopback exception;
authenticated `master_slave` connections still require verified TLS. Remote
authenticated Redis and MongoDB connections require verified TLS;
`ALLOW_REMOTE_PLAINTEXT` authorizes only remote anonymous plaintext on an
explicitly trusted network and never weakens credential transport requirements.

### MongoDB (standalone, replica_set, sharded_cluster, atlas)

**Match names and keys exactly. Keep the three collections separate.**
MongoDB operations distinguish `jobs` from `Jobs` even on a case-insensitive
collection. A unique index can still block the second spelling. If writes
fail, [check the indexes before clearing data](https://github.com/CalderKnox/scrapy-extension/blob/main/docs/05-runbooks/runbook.md#diagnose-mongodb-write-conflicts).

- **Queues:** a pop removes one eligible item without waiting for new work.
  If `queue_len()` is zero but documents remain, [inspect the backlog before clearing](https://github.com/CalderKnox/scrapy-extension/blob/main/docs/05-runbooks/runbook.md#diagnose-mongodb-pops).
- **Sets:** after an insert conflict, `add()` returns `False` only if the
  primary confirms the exact set name and fingerprint. Otherwise the
  duplicate filter allows the request through, so a repeat fetch is possible.
- **Storage:** pass bytes to `store()`. A nonbinary value raises `TypeError`
  before it can overwrite a readable value.

```python
SCRAPY_BACKEND_TYPE = "mongodb"
SCRAPY_MONGO_URI = "mongodb://localhost:27017"
SCRAPY_MONGO_DATABASE = "scrapy"
```

- **Collections:** `SCRAPY_MONGO_QUEUE_COLLECTION`, `SCRAPY_MONGO_SET_COLLECTION`,
  and `SCRAPY_MONGO_STORAGE_COLLECTION` must name three distinct physical
  collections. A storage-wide clear deletes every non-marker document. Local
  collisions are rejected at construction and again before client I/O.
- **Durability:** MongoDB mutations use an acknowledged write concern. Set
  `SCRAPY_MONGO_W` to a positive integer or `"majority"` (recommended for
  replicated durability). The backend rejects `0`, negative values, booleans
  and custom tag strings before client I/O. `SCRAPY_MONGO_W_TIMEOUT_MS`, when
  set, must be non-negative.
- **Ownership:** each collection carries a reserved
  `scrapy-extension:capability-domain:v1` marker to prevent other components
  or processes from reusing it for another capability. Replica-set, sharded
  and Atlas marker claims use isolated primary/majority reads and majority
  writes even when ordinary writes use `w=1`.

Corrupt storage documents (non-bytes `data` or non-date `expireAt`) and
unrepresentable storage TTLs raise `StorageError`. BSON encoding failures
during set adds (including `DocumentTooLarge`) raise `BackendConnectionError`,
so the dupefilter degrades instead of crashing.

`SCRAPY_MONGO_REPLICA_SET_MEMBERS`, `SCRAPY_MONGO_MONGOS_ROUTERS`, and URI
authorities use the strict seed grammar: `host`, `host:port`, or
`[IPv6]:port`, with no URL syntax. Legacy numeric IPv4 lookalikes such as
`127.1`, `0177.0.0.1`, `0x7f.0.0.1`, and bare `0x` labels such as `0x.1` are
rejected; canonical IPv4, DNS names, and bracketed IPv6 remain valid.

### Kafka (standalone, cluster, confluent)

```python
SCRAPY_QUEUE_BACKEND_TYPE = "kafka"
SCRAPY_KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
```

Kafka authentication is mechanism-aware and fails before client I/O when it is
incomplete. `PLAIN` and `SCRAM-SHA-*` require a non-empty username/password
pair; `GSSAPI` uses the ambient Kerberos context and must not carry the ignored
PLAIN pair. `OAUTHBEARER` is rejected because this backend does not expose the
token-provider object required by kafka-python-ng. Confluent mode requires a
non-empty API key and secret and always builds a `SASL_SSL` client; when
`confluent_bootstrap_servers` is unset, an empty, whitespace-only, or
case-insensitive `localhost:9092` `bootstrap_servers` value is rejected.

Queue publication accepts only broker-confirmed `acks=1` or `acks="all"`
(default). New topics receive the configured retention and minimum in-sync
replica policy. Because priorities map directly to partitions,
`NUM_PARTITIONS` and `MAX_PRIORITY_PARTITIONS` must match. Existing topics are
not mutated automatically; the backend verifies their partition, replication,
retention, and minimum-ISR policy and refuses a mismatch until it is reconciled
with Kafka operator tooling.

`queue_len()` reports conservative consumer-group lag. It uses committed
offsets rather than the local fetch position, so fetched-but-unacknowledged
records remain pending. For a fresh group, `auto_offset_reset="earliest"`
counts existing backlog, `"latest"` begins at the end, and `"none"` fails
instead of returning a false zero. Consumer metadata calls are serialized with
poll and settlement because KafkaConsumer is not thread-safe; admin/topic
metadata calls use a per-generation lock because KafkaAdminClient wraps a
non-thread-safe client, so concurrent pushes and health probes wait behind an
in-flight admin call.

**Logical queues and physical topics.** The queue name is the stable logical
identity; Kafka receives a resolved physical topic. `SCRAPY_KAFKA_TOPIC_NAME_GENERATION`
defaults to `auto`: safe historical names continue to use
`scrapy-<queue>`, while names containing `:`, non-ASCII or lone-surrogate text,
`.`/`..`, or exceeding Kafka's limit use one deterministic
`scrapyext-v2-<digest>` topic.
Physical-name digests encode identities with UTF-8 `surrogatepass`, so Python
strings containing lone surrogates hash deterministically instead of raising;
the legacy direct mapping rejects identities it cannot represent. `v2` selects
the hashed mapping for every queue and `legacy` is a migration-only mode that
rejects identities the old direct mapping could not represent. The resolver is
used consistently by create, send, pop, depth, and maintenance paths; it never
dual-reads or silently migrates a backlog. Drain the old topic before switching
an existing queue to `v2`.

A Kafka operation leases its producer/admin/consumer generation until the SDK
call returns. `disconnect()` waits for admitted work before closing opaque
handles, and reconnects fence old delivery tokens. A lazy consumer-only state
left by pop-before-connect is detached before a fresh producer/admin generation
is published, so a residual consumer cannot block `connect()`. A failed ack
commit (ordinary exception or process-control interruption) restores the
uncommitted offset for the exact owning assignment/attempt cohort, so retrying
the same token can still commit while a reconnect/rebalance still retires old
tokens. A send timeout or transport loss after `send()` is a
`QueueOutcomeIndeterminateError`: no success receipt is issued, retry is
at-least-once and may duplicate, and callers should reconcile by their own
idempotency key. `clear_queue()` always raises `QueueError`; use operator
tooling to stop producers/consumers and drain or delete the topic.

### RabbitMQ (standalone, cluster, mirrored_queues)

```python
SCRAPY_QUEUE_BACKEND_TYPE = "rabbitmq"
SCRAPY_RABBITMQ_URL = "amqp://localhost:5672/"
SCRAPY_RABBITMQ_USERNAME = "guest"
SCRAPY_RABBITMQ_PASSWORD = "guest"
```

RabbitMQ URLs must not contain userinfo; provide both credential fields so
passwords remain secret-wrapped. Plaintext `amqp://` is accepted only when
every configured node is loopback. Remote standalone and cluster connections
must use verified TLS (`amqps://` or `SCRAPY_RABBITMQ_SSL_ENABLED=True`) with
`CERT_REQUIRED`; Pika receives each node's hostname for SNI and certificate
matching. Optional mTLS requires both `SCRAPY_RABBITMQ_SSL_CERTFILE` and
`SCRAPY_RABBITMQ_SSL_KEYFILE`. Publishes use `mandatory=True` and synchronous
publisher confirms; an unroutable or broker-nacked publish raises `QueueError`.
Push failures from both the public `push()` path and the scheduler's direct
durability-receipt path are redacted to a fixed `QueueError` without copying
driver or input text; the internal durability-policy rejection remains a
non-failure that leaves the source token replayable. One fully prepared
connection/channel pair is published as a generation. A live `connect()` is
idempotent; use an explicit `disconnect()` / `connect()` to apply changed queue
policy or connection settings. Disconnect immediately fences private candidates
and stale acknowledgement tokens, and a timed pop fails rather than crossing
onto a replacement channel. Clear refuses while the target queue has local
unsettled deliveries and only purges ready messages.

### ElasticSearch (standalone, cloud)

```python
SCRAPY_BACKEND_TYPE = "elasticsearch"
SCRAPY_ELASTICSEARCH_HOSTS = ["http://localhost:9200"]
```

Each connected generation uses the configured retry policy for safe reads and
control-plane setup, but a shared-transport `client.options(...)` view disables
all automatic retries for queue, set, and storage mutations. This prevents an
SDK replay from silently applying a committed mutation twice; it does **not**
provide exactly-once semantics. If a mutation response is lost or malformed,
the backend raises a typed `QueueOutcomeIndeterminateError`,
`SetOutcomeIndeterminateError`, or `StorageOutcomeIndeterminateError`. Callers
must reconcile by stable document/domain identity before deciding whether to
retry. Search, count, and single-document responses fail closed on shard
failures, partial results, or malformed acknowledgements. Delete-by-query has
no documented top-level `_shards` block; its synchronous response instead must
prove no timeout, failures, version conflicts, or delete-count mismatch.
A structurally identified queue hit whose payload cannot be decoded is
conditionally deleted using its observed `_seq_no`/`_primary_term` and skipped,
within a bounded budget of 32 quarantined records per `pop()`; a malformed hit
identity fails closed with `QueueError` without deleting. A quarantine delete
whose response is lost or malformed raises `QueueOutcomeIndeterminateError`
rather than being retried automatically. `queue_len()` counts corrupt records
until a pop quarantines them. Elasticsearch logical queue, set, storage, and
clear-prefix names are limited to 256 UTF-8 bytes and fail with a static
`ValueError` before I/O when oversized. Index setup creates explicit mappings
(`text` fields with `keyword` subfields under `ignore_above: 256`, `priority`
as `double`, and date fields), so numeric-looking names do not dynamically map
to non-keyword field types; an integer priority is serialized as a float.
Existing indices are not rewritten: setup probes them best-effort and logs a
warning when logical-name, priority, or date mappings drift, leaving
migration or reindexing to the operator.
`SCRAPY_ELASTICSEARCH_CA_CERTS` and cloud
`SCRAPY_ELASTICSEARCH_CLOUD_ID` must not be blank or whitespace-only; blank TLS
paths are rejected at startup instead of being silently dropped.

### RocketMQ (standalone, cluster, cloud)

```python
SCRAPY_QUEUE_BACKEND_TYPE = "rocketmq"
# Point at the broker's gRPC PROXY (port 8081), not the legacy NameServer.
# The broker must run with --enable-proxy (apache rocketmq-python-client 5.1.1).
SCRAPY_ROCKETMQ_NAMESRV_ADDRESS = "localhost:8081"
SCRAPY_ROCKETMQ_INVISIBLE_DURATION = 300

# Required for cloud mode and for every authenticated connection.
SCRAPY_ROCKETMQ_TLS_ENABLED = True
SCRAPY_ROCKETMQ_ACCESS_KEY = "your-access-key"
SCRAPY_ROCKETMQ_SECRET_KEY = "your-secret-key"
```

RocketMQ accepts an anonymous standalone/cluster connection with TLS either on
or off. Once either credential is configured, both must be non-empty and TLS is
mandatory. Cloud mode always requires the complete credential pair and TLS.
This policy protects both the gRPC message body and the SDK's authentication
metadata; use anonymous plaintext only for an explicitly trusted local broker.
Non-loopback anonymous plaintext requires
`SCRAPY_ROCKETMQ_ALLOW_REMOTE_PLAINTEXT=True`.

<details><summary><b>Topic creation — required setup</b> (the first push otherwise fails)</summary>

The apache rocketmq 5.x gRPC proxy does **not** auto-create topics via the
`QueryRoute` path by default — a first push to a fresh topic fails with
`failed to fetch topic route`. `broker.conf`'s `autoCreateTopicEnable=true`
covers only the legacy remoting path, not the gRPC path the python client
speaks. Pick **one** of:

**Option A — enable proxy-side auto-create (recommended for dev):**

Mount an `rmq-proxy.json` and point the broker at it via `-pc`:

```json
{
  "rocketMQClusterName": "DefaultCluster",
  "enableAutoTopicCreation": true,
  "topicQueueConfig": { "defaultReadQueueNum": 8, "defaultWriteQueueNum": 8 }
}

```

```bash
sh mqbroker -n namesrv:9876 -c /path/broker.conf --enable-proxy -pc /path/rmq-proxy.json
```

**Option B — pre-create topics (production / locked-down brokers):**

```bash
mqadmin updateTopic -n namesrv:9876 -b broker:10911 -t scrapy-queue_<your-queue>
```

Also set `brokerIP1` in `broker.conf` to an address your client can resolve
(`127.0.0.1` for single-host docker; the broker's real IP for remote clients)
— the proxy returns this to clients, and the default container hostname is
usually unreachable from the host.

</details>

> **At-least-once delivery:** RocketMQ uses a deferred-ack model — `pop`
> returns a message body **without** acking; the scheduler settles the token
> when Scrapy emits `response_received` or `spider_error` (download-level). A
> crash before settlement → the broker's invisible-duration window redelivers
> (at-least-once, not exactly-once).
> The lease is not auto-renewed: configure `INVISIBLE_DURATION` above the
> maximum expected pop-to-downloader-response time. Explicit nack shortens the
> lease to RocketMQ's 10-second minimum.
> A delivery token has one terminal outcome: concurrent ack/nack calls are
> serialized, token-aware pops cannot be settled through the legacy slot, and
> only a failed broker RPC leaves the token locally retryable.
>
> **Direct receive API restriction:** one connected RocketMQ consumer generation
> can select exactly one logical queue/topic. Calling `pop()` or `pop_with_ack()`
> with a different queue on that generation raises `QueueError`. To migrate,
> stop its waiters, call `disconnect()`, call `connect()`, and make the first pop
> on the replacement queue; tokens from the retired generation must not be
> reused. A receive-pump failure is likewise terminal and visible to every waiter
> until this disconnect/reconnect migration creates a fresh generation. Producer
> sends and token settlements lease their exact RocketMQ generation until the SDK
> call returns; a caller timeout does not release that lease. The bundled client
> still cannot prove whether a lost send response committed, so reconcile and
> retry conservatively. A receive pump that exits before disconnect joins it
> clears only its own captured stop event; a stale pump shutdown never clears a
> replacement generation's stop event. `connect()` revalidates mutable
> `consumer_group`, `max_message_size`, and `invisible_duration` settings before
> constructing SDK clients, and large finite `pop()` timeouts are sliced across
> receive-condition waits.

### Pulsar (standalone, cluster)

```python
SCRAPY_QUEUE_BACKEND_TYPE = "pulsar"
SCRAPY_PULSAR_SERVICE_URL = "pulsar://localhost:6650"
```

Token-authenticated deployments must use fully verified TLS:

```python
SCRAPY_PULSAR_SERVICE_URL = "pulsar+ssl://broker.example:6651"
SCRAPY_PULSAR_AUTH_TOKEN = "..."
# Optional for private PKI; system roots are used when omitted.
SCRAPY_PULSAR_TLS_TRUST_CERTS_FILE = "/etc/ssl/private-pki-ca.pem"
```

Authenticated connections reject blank tokens, URL userinfo,
`SCRAPY_PULSAR_ALLOW_INSECURE_CONNECTION=True`, and
`SCRAPY_PULSAR_TLS_VALIDATE_HOSTNAME=False`.
Clusters use one scheme followed by comma-separated `host[:port]` members;
ports must be numeric and in range, and IPv6 members must be bracketed.

Pulsar producer sends and per-message token settlements retain the client
connection generation until the synchronous SDK call returns. Receive pumps
have a separate stop/close fence so disconnect can interrupt a blocked receive;
late deliveries from a retired pump are discarded rather than published into a
replacement generation. Disconnect (and failed-connect rollback) waits for
admitted SDK leases and any pending consumer-close retirement (including a
terminal failed pump already detached from the pump map) before closing the
client; a stale failed-connect rollback closes only its private candidate or
the client its own generation still owns, never a replacement generation's
client. When a stuck consumer close outlives the bounded teardown wait, client
close is deferred until that consumer retirement exits so the driver never
closes beneath an active consumer close; a stale waiter woken from a retired
pump cannot remove a replacement pump. A poll already waiting on a terminal
failed pump observes the shared failure rather than an empty result. Retiring a
pump clears its legacy tokenless delivery slot, and an in-flight legacy
settlement clears only the slot it consumed, never a replacement generation's
slot. Large finite `pop()` timeouts are sliced across platform condition waits,
and a consumer retirement started through a low-level fallback thread is not
re-closed by pump shutdown. The sync client does
not provide a durable send receipt contract for response-loss reconciliation,
so real-broker deployments must use idempotent payloads.

### Amazon SQS (standalone=LocalStack, cloud=AWS)

```python
SCRAPY_QUEUE_BACKEND_TYPE = "sqs"
SCRAPY_SQS_MODE = "standalone"
SCRAPY_SQS_REGION_NAME = "us-east-1"
SCRAPY_SQS_ENDPOINT_URL = "http://localhost:4566"  # optional standalone override
SCRAPY_SQS_VISIBILITY_TIMEOUT = 300
```

**Set visibility for processing time, not polling time.** The backend does not
renew the visibility lease. Set it above the longest expected time from pop to
downloader response. Explicit nack makes the message immediately visible
(`VisibilityTimeout=0`). A separate [receive budget](https://github.com/CalderKnox/scrapy-extension/blob/main/docs/05-runbooks/runbook.md#diagnose-sqs-receives)
covers setup, waiting behind a purge, and long polling. An empty pop does not
prove the queue is drained.

Standalone mode defaults an omitted endpoint to loopback LocalStack. To use
real AWS, set `SCRAPY_SQS_MODE = "cloud"` and leave the endpoint unset.

Region names use a future-compatible ASCII structural check. Multi-label region
identifiers used across AWS partitions, such as `us-gov-west-1`,
`us-iso-east-1`, and `eusc-de-east-1`, are accepted; this package does not
freeze a region allowlist, so the SDK/service endpoint still decides whether a
structurally valid name supports SQS.

An SQS connection is an immutable client generation: credentials, endpoint,
region, queue prefix, visibility timeout, QueueUrl cache, and receipt tokens do
not cross a reconnect boundary. Calling `connect()` while already connected is
an idempotent no-op. To apply changed settings, call `disconnect()` and then
`connect()`; old receipt tokens become stale without being sent through the new
client. Disconnect rejects newly arriving operations, waits for already
admitted SDK calls (including long polls or a purge barrier), and closes the
retired client only after they finish. First-use QueueUrl discovery is
single-flight per logical queue; a slow lookup does not serialize unrelated
queues or delay an already-issued receipt acknowledgement.

Each SQS generation also owns a private `boto3.session.Session` and low-level
client. This avoids concurrent use and cross-generation credential caching in
boto3's process-wide default Session. Botocore's ambient credential provider
chain—credential environment variables (including a session token),
`AWS_PROFILE`-selected shared files, and IAM/workload identities—is resolved
independently for every new generation. Region always comes from
`SCRAPY_SQS_REGION_NAME`, a custom endpoint URL can come only from
`SCRAPY_SQS_ENDPOINT_URL`, and an explicit SQS access/secret pair overrides
ambient credentials. `AWS_ENDPOINT_URL`, `AWS_ENDPOINT_URL_SQS`, and
shared-config custom endpoints are ignored so they cannot bypass cloud-mode
HTTPS validation. Botocore FIPS/dual-stack endpoint selection remains
available when the SQS endpoint is unset. A custom
`boto3.setup_default_session(...)` or event hook attached only to that global
Session is intentionally not inherited; see the
[migration guide](https://github.com/azwpayne/scrapy-extension/blob/main/docs/06-guides/user-guides/migration-guide.md#sqs-private-boto3-sessions).

### Memcached (standalone, NoSQL KV)

```python
SCRAPY_STORAGE_BACKEND_TYPE = "memcached"
SCRAPY_MEMCACHED_HOST = "127.0.0.1"
SCRAPY_MEMCACHED_PORT = 11211
# Required only for a non-loopback server on an isolated trusted network:
# SCRAPY_MEMCACHED_ALLOW_REMOTE_PLAINTEXT = True
# SCRAPY_MEMCACHED_ALLOW_FLUSH_ALL = True  # dedicated servers only
```

Memcached traffic in this backend is unauthenticated and unencrypted. The
default is the explicit IPv4 loopback (`127.0.0.1`) so IPv6-first `localhost`
resolution cannot miss an IPv4-only local daemon. Loopback hosts work by
default; any remote host fails at startup unless
`ALLOW_REMOTE_PLAINTEXT=True` explicitly accepts that trusted-network risk.
Mutating operations disable pymemcache's `noreply` default and wait for the
server response before reporting StorageBackend success. Because pymemcache's
ordinary client owns one request/response socket and is not thread-safe, each
operating thread owns a separate client built from the same validated generation
snapshot; transactions run concurrently on their own sockets, while disconnect
drains in-flight transactions and closes every distinct client once.
Disconnect keeps that generation snapshot and thread registry readable until
admitted transactions (including an in-progress `clear_storage`) drain; a
process-control interruption during the drain is re-raised after every distinct
client closes, and clients are deduplicated by identity rather than driver
equality. Relative TTLs above 30 days are converted to an absolute Unix expiry,
and a value beyond Memcached's unsigned 32-bit `exptime` ceiling
(`2**32 - 1`) is rejected before I/O as a redacted
`StorageError(operation="store")`.
Memcached cannot enumerate or prefix-delete application keys. Consequently,
`clear_storage(prefix=...)` is unsupported and `clear_storage(None)` raises by
default. Direct storage keys longer than Memcached's 250-byte server ceiling
are rejected before I/O. Enabling `ALLOW_FLUSH_ALL` permits a server-wide destructive flush and
is appropriate only for a dedicated Memcached instance. That permission is
captured by the connected client generation; later settings mutation cannot
enable a flush, and the server must return an explicit successful reply. The
supported `pymemcache>=4,<5` range currently resolves to the unmaintained 4.0.0
release; treat that as an explicit supply-chain caveat when approving this
backend.

### DynamoDB (standalone=LocalStack, cloud=AWS, NoSQL KV)

```python
SCRAPY_STORAGE_BACKEND_TYPE = "dynamodb"
SCRAPY_DYNAMODB_MODE = "standalone"
SCRAPY_DYNAMODB_TABLE_NAME = "scrapy-extension"
SCRAPY_DYNAMODB_REGION_NAME = "us-east-1"
SCRAPY_DYNAMODB_ENDPOINT_URL = "http://localhost:4566"  # optional standalone override
```

As with SQS, standalone mode defaults to loopback LocalStack. Set mode to
`cloud` and leave `endpoint_url` unset for real AWS. The same multi-label
region grammar accepts GovCloud, ISO, and EUSC identifiers without claiming
that DynamoDB is available in every structurally valid region.

DynamoDB gives every connection candidate a private boto3 Session and publishes
the prepared Session/Resource/Table set as one generation. A live `connect()`
is idempotent; apply endpoint, region, table, or credential-setting changes with
an explicit `disconnect()` / `connect()`. Data-plane operations (`put_item`,
`get_item`, `delete_item`, `scan`, clear-fence deletes, and the `DescribeTable`
health check) use the generation's thread-safe low-level client and may overlap;
the clear barrier remains exclusive. Disconnect drains all admitted operations
before closing that generation's botocore client. Paginated clears and lazy TTL
cleanup remain on their issuing generation.

The item schema is a string partition key `pk`, binary `value`, optional numeric
`expire_at`, and package-reserved string `_scrapy_revision`. Every `store()`
generates `_scrapy_revision` with `uuid.uuid4().hex`; its required stored grammar
is exactly 32 lowercase hexadecimal characters, and it is included in the 400
KiB size check. Direct table writers that replace package rows must set
`_scrapy_revision` to a freshly generated `uuid.uuid4().hex` on every
replacement; copying a stale revision defeats replacement detection.

Region and custom endpoint URLs are authoritative backend settings. Ambient
`AWS_ENDPOINT_URL`, `AWS_ENDPOINT_URL_DYNAMODB`, and shared-config custom
endpoints are ignored, so they cannot redirect cloud mode around its HTTPS
guard. Botocore's credential provider chain and normal FIPS/dual-stack endpoint
selection are unchanged.

`clear_storage()` issues one conditional `DeleteItem(ALL_OLD)` per observed
revision-fenced row, using the exact `_scrapy_revision` returned by the strongly
consistent Scan and validating the returned old-item identity. It never uses
key-only BatchWrite deletes. A revisionless legacy row fails closed and remains
present: an identical-value delete/recreate (ABA) cannot be distinguished from
the scanned row. Migrate such rows while writers are stopped, or enable the
high-risk `SCRAPY_DYNAMODB_ALLOW_UNFENCED_LEGACY_CLEAR=True` override for one
quiesced maintenance generation. The override conditionally deletes legacy
rows without enlarging them, including pre-existing 400 KiB items, but cannot
make identical-value ABA safe. Disable it and reconnect before resuming writers.
SDK failures, condition loss, and malformed responses have an explicit
partial-result `StorageError` contract; accepted earlier deletes are not rolled
back. Scan is not a cross-page snapshot, so even normal revision fencing cannot
exclude newly inserted, unobserved rows.

`delete()` returns `False` only when `DeleteItem(ALL_OLD)` omits `Attributes`,
which is AWS's missing-item result. A present old item must contain the exact
string partition key requested; malformed proxy, emulator, or SDK responses
raise typed `StorageError` rather than being mistaken for deletion success.

See the [examples directory](https://github.com/azwpayne/scrapy-extension/tree/main/examples) for representative spiders and deployment-mode recipes (Sentinel, Cluster, Atlas, Confluent, etc).

## Architecture

Each backend implements `Backend` for connection management and one or more
interfaces for the roles it supports. The Scrapy components request those
interfaces through `ConnectionManager`.

### Interface Hierarchy

```text
Backend (ABC)
├── connect(), disconnect(), is_connected(), ping()
│
├── QueueBackend (ABC)
│   ├── push(queue_name, item, priority)
│   ├── pop(queue_name, timeout)
│   ├── queue_len(queue_name)
│   └── clear_queue(queue_name)
│
├── SetBackend (ABC)
│   ├── add(set_name, item)
│   ├── remove(set_name, item)
│   ├── contains(set_name, item)
│   ├── set_len(set_name)
│   └── clear_set(set_name)
│
└── StorageBackend (ABC)
    ├── store(key, data, ttl)
    ├── retrieve(key)
    ├── delete(key)
    ├── exists(key)
    ├── ttl(key)
    ├── list_storage_keys(prefix, limit)  # optional maintenance capability
    └── clear_storage(prefix)
```

An unsupported role fails at configuration time. Some optional operations,
such as querying Pulsar queue depth, fail explicitly at runtime. See
[Backend Capabilities](#backend-capabilities) for the limits of each service.

### Connection Management

```python
from scrapy_extension import ConnectionManager, BackendType

manager = ConnectionManager.get_manager(backend_type=BackendType.REDIS)
try:
    queue = manager.get_queue_backend()
    queue.push("my_queue", b"item_data", priority=1.0)
finally:
    manager.close()
```

`ConnectionManager` provides:

- **Lazy singleton**: thread-safe registry keyed by `backend_type:settings_digest`
- **Retry logic**: one initial attempt plus up to `SCRAPY_RETRY_ATTEMPTS`
  retries (default 3, range 0..20), with full-jitter exponential backoff whose
  base is `SCRAPY_RETRY_DELAY` (default 1 second). Retry waits share one
  `SCRAPY_REACTOR_IO_TIMEOUT` budget from the initial attempt. Set the backend's
  own timeout to bound an in-flight call.
- **Reference-counted lifecycle**: every successful `get_manager()` acquisition
  must be paired with exactly one `close()`. A shared manager is disconnected
  only when its final holder releases it; do not close the same acquisition
  twice

### Per-Spider Settings

```python
class MySpider(BackendSpiderMixin, scrapy.Spider):
    backend_type = BackendType.REDIS
    backend_settings = {
        "host": "localhost",
        "port": 6379,
        "namespace": "my-spider",
    }
```

For spiders created by Scrapy, `BackendSpiderMixin.from_crawler()` performs
backend setup automatically after the crawler is attached and binds lifecycle
signals exactly once. Do not add a second `from_crawler()`; calling
`setup_backend()` from `__init__` is tolerated—setup is idempotent and
`from_crawler()` re-finalizes it once the crawler is attached—but it is not
required. Only code that constructs `MySpider()` directly, outside Scrapy's
factory, must call `setup_backend()` before using the low-level backend
properties and must later call `close_backend()`.

The class attributes configure the mixin's direct manager. `get_queue()` and
`get_scheduler()` reuse the standard scheduler/dupefilter factories with that
manager borrowed, so queue strategy, ACK-concurrency safety, monitor/stats,
snapshot owner, dedup strategy, and queue limits still come from Scrapy
settings. A failed queue/scheduler getter releases its consumer-queue claim so a
retry may supply a different literal name, and a rejected close-wait worker
surfaces the failure instead of releasing the manager under an active
construction. A partial signal-registration rollback retains its exact lease
and a retry of `setup_backend()` reconnects only the missing handler; connecting
signal leases also disconnects a stale aggregate manager, and close disconnects
both exact leases and any legacy aggregate manager. Orphan cleanup that cannot
attach an observer to a lease release still proceeds to the
manager candidate and retains the failed lease for retry; a factory cleanup
attachment failure releases the construction reservation or keeps the
unpublished scheduler candidate retryable. `close_backend()`
releases the manager only after every component and
snapshot lease succeeds; a surfaced close failure is retryable by calling it
again. The mixin has no implicit lossy abort—use the explicit
`BackendQueue.close(lossy=True)` or `BackendScheduler.abort(reason)` APIs when
that lower-level ownership is available.

## Scrapy Components

| Component    | Class                | Purpose                                          |
|--------------|----------------------|--------------------------------------------------|
| Scheduler    | `BackendScheduler`   | Distributes requests across spider instances      |
| DupeFilter   | `BackendDupeFilter`  | Filters duplicate requests using `SetBackend`     |
| Pipeline     | `BackendPipeline`    | Stores scraped items using `StorageBackend`       |
| Queue        | `BackendQueue`       | Serializes/deserializes Scrapy requests           |
| SpiderMixin  | `BackendSpiderMixin` | Convenient access to backend components           |

Factory availability is component-specific:

| Component | Supported construction entry points |
|---|---|
| `BackendScheduler` | `from_settings()` and `from_crawler()` |
| `BackendDupeFilter` | `from_settings()` and `from_crawler()` |
| `BackendPipeline` | `from_settings()` and `from_crawler()` |
| `BackendQueue` | Direct constructor only; optional keyword-only `spider=None` |
| `BackendSpiderMixin` | `from_crawler()` through Scrapy, or direct construction followed by explicit `setup_backend()` |

### Public API tiers

This concise symbol guide does not add or remove exports; the complete inventory
and compatibility rules are in the [stability policy](https://github.com/azwpayne/scrapy-extension/blob/main/.github/STABILITY.md).

| Tier | Representative symbols | Compatibility contract |
|---|---|---|
| Stable | Core components above; `Backend`, `QueueBackend`, `SetBackend`, `StorageBackend`; `ConnectionManager`; `BackendType`, `Serializer`, `JSONSerializer`; root-exported exceptions | No intentional patch-release break. Before 1.0, an unavoidable break requires a minor release, changelog entry, and migration guidance. |
| Experimental | `BackendDescriptor` plugin registration; strategies, hooks, and settings explicitly marked Experimental in the stability policy | May change in a pre-1.0 minor release with notice. |
| Private (Internal) | `_`-prefixed symbols and unlisted implementation helpers | No compatibility promise; do not import directly. |

### Scheduler

```python
SCHEDULER = "scrapy_extension.schedule.scheduler.BackendScheduler"
```

Integrates `BackendQueue` for request distribution and `BackendDupeFilter` for deduplication. For Kafka, RabbitMQ, RocketMQ, Pulsar, and SQS, ack/nack is tied to Scrapy's downloader response lifecycle; it does not wait for callback or item pipeline completion. A queue-manager lease acquired by `from_settings()` is owned and released by the scheduler even when called with `owns_connection_manager=False`; that flag governs only a caller-supplied manager.

### DupeFilter

```python
DUPEFILTER_CLASS = "scrapy_extension.dupefilter.dupefilter.BackendDupeFilter"
```

Uses a `MembershipFilter` for duplicate detection (default:
`SetBackend.add()`). Select the strategy via `SCRAPY_DEDUP_STRATEGY` (see
[Pluggable Strategy Layers](#pluggable-strategy-layers)). The default `set`
strategy fails fast when the selected set backend lacks that capability; bind a
separate set backend for distributed dedup or deliberately choose a local
filter.

Lifecycle admission is explicit: `NEW` and `OPEN` accept `request_seen()`;
`OPENING`, `CLEARING`, `CLOSING`, and `CLOSED` reject new admission. `clear()`
and `close()` wait for filter calls already admitted before invoking opaque
filter/manager callbacks, and receipt epochs fence late `commit_reservation()`,
`rollback_reservation()`, and `forget()` calls. The scheduler treats a temporary
lifecycle rejection as a queue error and preserves the request rather than
silently dropping it. Direct pre-open `request_seen()` remains supported.
`BackendDupeFilter.from_settings()` always owns and releases a manager lease it
acquires internally, including on factory rollback, even when called with
`owns_connection_manager=False`; that flag governs only a caller-supplied
manager.
When used from a running reactor, scheduler-owned `open()`/`clear()`/`release()`
and mixin-owned direct dupefilter close run through authoritative worker
Deferreds;
`BackendSpiderMixin.get_queue_async()` is the off-reactor companion for queue
construction. Synchronous direct callers retain the existing APIs.

### Pipeline

```python
ITEM_PIPELINES = {"scrapy_extension.pipeline.pipeline.BackendPipeline": 300}
SCRAPY_PIPELINE_KEY_PREFIX = "items"
SCRAPY_PIPELINE_TTL = 3600  # seconds, optional
```

Stores items as JSON with keys:
`{prefix}:{spider_name}:{ISO-8601-timestamp}:{uuid8}`, where `{uuid8}` is the
first eight lowercase hexadecimal characters of a fresh UUID4.
Duplicate `open_spider()` for the same spider is idempotent while a different
spider is rejected; a concurrent synchronous open while another open is still
in progress is rejected, and `spider_opened` does not connect while a close owns
teardown. Failed close or store cleanup becomes a retry-only state,
and an async close wait that cannot be observed fails for retry instead of
releasing ownership under an active construction.

## Exceptions

```text
BackendError (base)
├── BackendOperationTimeout  — bounded reactor-facing operation wait exceeded (.operation, .timeout)
├── BackendConnectionError   — connection failures (.backend_type, .message)
│   └── SetOutcomeIndeterminateError — a set mutation may have committed before its response was lost
├── QueueError               — queue operation failures (.queue_name, .operation)
│   └── QueueOutcomeIndeterminateError — a queue mutation may have committed before its response was lost
├── StorageError             — storage operation failures (.operation, .key)
│   ├── StorageOutcomeIndeterminateError — a storage mutation may have committed before its response was lost
│   └── StorageBackpressureError — item was not admitted to a full batched buffer
├── SerializationError       — serialization failures (.data, .serializer)
└── ConfigurationError       — invalid settings (.setting_name, .setting_value)
```

Project exceptions expose the context shown above where applicable. Direct
explicit-argument settings-model schema failures raise `pydantic.ValidationError`,
not `BackendError`; malformed bundled environment scalar text raises
`ConfigurationError` (attributed to the model field), as do boolean/backend-integer
scalar-grammar and policy failures; direct scalar-grammar failures on float
fields (other than Memcached timeouts) and base `Settings` integers surface as
redacted `ValidationError`. Component/manager startup rebuilds configuration
failures as `ConfigurationError`. Project cross-field, capability, and
unknown-setting failures use `ConfigurationError`.
`FilterFull` (membership-filter capacity) derives from `RuntimeError`, not
`BackendError`.

### Serialization error privacy migration

Public `BackendQueue.push()`, scheduler-facing queue push, `BackendQueue.pop()`,
and `BackendPipeline.process_item()` rebuild terminal `SerializationError`
instances with fixed operation text, `data=None`, `serializer="json"`, and no
exception chain. This prevents request URLs/headers/bodies, broker payloads,
items, and serializer diagnostics from reaching application error handlers or
monitor extensions. Treat `.data` as unavailable at these terminal boundaries;
private serializer helpers may still use it for local debugging.

## Examples

See the [examples guide](https://github.com/azwpayne/scrapy-extension/blob/main/examples/README.md) for representative spiders and the RocketMQ recipe. The remaining partial-capability backends are documented as configuration recipes in [Backend Configuration](#backend-configuration):

| Spider | Backend | Features Demonstrated |
|--------|---------|----------------------|
| `quotes_redis` | Redis | All three extension components (queue, set, storage) |
| `quotes_mongodb` | MongoDB | All three extension components |
| `quotes_kafka` | Kafka | Kafka queue plus Redis set/storage |
| `quotes_rabbitmq` | RabbitMQ | RabbitMQ queue plus Redis set/storage |
| `quotes_elasticsearch` | ElasticSearch | All three extension components |
| `quotes_multi_mode` | Redis | Selectable Sentinel and Cluster configurations |
| `quotes_connection_manager` | Redis | Low-level manager and capability accessors |
| `quotes_programmatic` | Redis | Mixin `backend_settings` for direct manager access |
| `quotes_crawl` | None | CrawlSpider variant with plain Scrapy components |
| RocketMQ | examples guide recipe | Queue-only settings; pair with set/storage-capable partners as needed |
| Pulsar / SQS / Memcached / DynamoDB | configuration recipes | Backend-specific settings in [Backend Configuration](#backend-configuration); pair partial-capability backends as needed |
| `quotes` | None | Basic Scrapy spider (no backend) |

## Security

Keep credentials in dedicated secret fields and encrypt sensitive payloads
before queueing or storing them. The extension enforces these checks:

- **Key name validation**: validated whole-string against
  `^[a-zA-Z0-9._:-]+\Z` (a trailing newline is rejected)
- **Topic name validation**: Kafka topics validated whole-string against
  `^[a-zA-Z0-9._-]+\Z`
- **Input sanitization**: all user-provided queue/set names validated before use
- **Redis endpoint isolation**: credentials belong in dedicated fields; node
  addresses reject URI/userinfo and normalize bracketed IPv6 before SDK use
- **TLS intent validation**: blank TLS file paths (including Elasticsearch
  `ca_certs`, Kafka/Redis/RabbitMQ TLS paths, and MongoDB certificate paths) and
  blank Elasticsearch `cloud_id` fail at startup instead of being dropped;
  Redis credential checks inspect only exact built-in wrappers and fail closed
  for custom wrappers without invoking their methods
- **Credential-shape redaction**: exception messages redact quoted and inline
  `key=value` secrets, container-valued sensitive assignments, credential-shaped
  Basic/Bearer tokens anywhere in a message, AWS access key IDs, and JWT-shaped
  tokens
- **No code execution**: JSON serialization only — never pickle or eval

JSON safety is not confidentiality. `JSONSerializer` rejects Pydantic
`SecretStr` and `SecretBytes` wrappers; it never unwraps them implicitly. A
caller can persist a secret only by explicitly calling `get_secret_value()` (or
otherwise converting/encrypting it) and passing the resulting ordinary
serializable value. Request metadata, request bodies, and scraped items may
still contain caller-owned secret-bearing strings or bytes. Use TLS for every
backend connection, least-privilege broker and database ACLs, and encryption at
rest. Do not place secrets in queued or stored payloads unless the application
encrypts them before handing them to the extension. Raw DSN/URI values are
caller-owned strings even though the bundled validators reject userinfo and
credential-bearing query options; never log raw DSNs or rejected values, and
keep credentials in dedicated secret fields.

See the complete [security policy](https://github.com/azwpayne/scrapy-extension/blob/main/.github/SECURITY.md).

## Testing

```bash
# Run all tests
uv run pytest

# Run specific backend tests
uv run pytest tests/test_mongodb_backend.py

# Run with the same machine-readable coverage data used by CI
uv run pytest --cov=scrapy_extension --cov-report=term-missing \
  --cov-report=json:coverage.json

# Run full matrix (all Python versions)
uv run poe test
```

Test infrastructure includes pytest-xdist (parallel), pytest-randomly (randomized order), pytest-mock, pytest-cov, pytest-timeout, and pytest-socket (the default suite runs with sockets disabled). CI emits `coverage.json` and independently requires at least 95% statement coverage and 91% branch coverage; it does not report a misleading blended floor. Ruff, strict Pyrefly, and Bandit run as direct read-only gates through `uv run poe check`, rather than as pytest plugins.

`tests/test_reference_model_token_concurrency.py` and `tests/test_reference_model_list_queue.py` are collected under `-m reference_model`. They execute local token/set/list models and provide **no production backend evidence**. Run them with `uv run pytest -m reference_model`; do not cite them for Kafka, RabbitMQ, SQS, Redis, MongoDB, or `BackendQueue` load/concurrency claims. `tests/test_memory_membership_filter_scale.py` separately executes the production `MemoryMembershipFilter`, but still supplies no shared-backend or multi-process evidence.

Live integration tests require `SCRAPY_TEST_INTEGRATION=1`, the applicable backend environment variables, and an explicit loopback boundary, for example `uv run --no-sync pytest tests/integration -m integration --allow-hosts=localhost,127.0.0.1,::1`.

## License

MIT — see [LICENSE](https://github.com/azwpayne/scrapy-extension/blob/main/LICENSE).
