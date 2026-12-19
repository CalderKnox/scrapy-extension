# Stability

## Summary

This document describes the stability tiers of `scrapy-extension`'s public
surface, so downstream users can decide what is safe to depend on.

- **Who it is for:** downstream operators and third-party plugin authors who
  build on the package or its backend contracts.
- **What it promises:** tiers follow Semantic Versioning 2.0.0, including its
  pre-1.0 rule; Stable surfaces avoid intentional breaking changes in patch
  releases, Experimental surfaces may change in a minor release with changelog
  notice, and Internal surfaces carry no compatibility promise.
- **What to do first:** check the component, strategy, and backend tables below
  before depending on a symbol, treat Experimental rows as subject to change,
  and never import Internal helpers directly.

## Stability model

The tiers follow [Semantic Versioning 2.0.0](https://semver.org/), including its
pre-1.0 rule: a `0.x` minor release may contain a breaking change. For this
project:

- **Stable** — no intentional breaking change in a patch release. Before 1.0,
  an unavoidable break requires a minor version bump, an explicit changelog
  entry, and migration guidance. At and after 1.0 it requires a major bump.
- **Experimental** — usable, but the signature, setting name, wire format, or
  semantics may change in a pre-1.0 minor release with changelog notice.
- **Internal** — `_`-prefixed symbols and unlisted implementation helpers. No
  compatibility promise; do not import them directly.

### Public surface

Public surface is determined by the owning namespace, not only the package
root. It includes names in `scrapy_extension.__all__`, names exported by a
subpackage's documented `__all__`, and the fully qualified public symbols
explicitly listed below (for example
`scrapy_extension.backends.connectors.resolve_backend_config`). A name's tier
comes from this document; being exported does not automatically make it Stable.

## Component and strategy tiers

### Components and tiers

| Surface | Tier | Notes |
|---|---|---|
| `BackendScheduler` (`schedule/scheduler.py`) | Stable | Provides `from_settings` and `from_crawler`; backpressure gates (round-4) are separately flagged Experimental below. Settlement observers retry a rejected provider Deferred attachment once and fail closed on a second rejection; tracked settled operations whose observer was rejected are reclaimed on the next track or close barrier, and close re-drains settlements accepted during an off-reactor queue close. |
| `BackendDupeFilter` (`dupefilter/dupefilter.py`) | Stable | Provides `from_settings` and `from_crawler`. Strategy selection via `SCRAPY_DEDUP_STRATEGY` is Stable; per-strategy tiers in the next table. A `forget()` racing `clear()` waits for that boundary; failed clears retain the marker for the delayed forget, successful clears make old-generation forgets stale no-ops. |
| `BackendPipeline` (`pipeline/pipeline.py`) | Stable | Provides `from_settings` and `from_crawler`. Duplicate `open_spider()` for the same spider is idempotent and a different spider is rejected; close waits for active stores and pending async admissions, and an unobservable close-wait fence fails for retry rather than releasing ownership. |
| `BackendQueue` (`queue/queue.py`) | Stable | Direct construction only; `spider` is optional and keyword-only. `depth_sample_every` (round-9 U4) is Stable with a safe default. `push()` accepts the public `item=` keyword and rejects dunder callback/errback names before enqueue; wire `_backend_ack_token` metadata is stripped on pop and only the backend-issued token is installed. A retried close reclaims an interrupted owner and publishes the abandoned attempt's outcome to waiters; a reentrant close from inside strategy cleanup cannot downgrade the outer result. |
| `BackendSpiderMixin` (`spider/spider_mixin.py`) | Stable | Provides `from_crawler`; direct construction requires explicit `setup_backend()` before backend access. `close_backend()` is idempotent and retryable: failed component/lease/manager cleanup is surfaced and ownership is retained; the mixin has no lossy abort. Partial signal-registration rollback retains its exact lease so retry reconnects only missing handlers; orphan cleanup proceeds to the manager when a lease observer cannot attach. Getters reuse standard component-factory settings. |
| `Backend` / `QueueBackend` / `SetBackend` / `StorageBackend` ABCs | Stable | The abstract contract 3rd-party backends implement. `QueueBackend.push()` retains its stable signature/`None` return; the `_`-prefixed operation-bound durability receipt is Internal and existing plugins inherit a source-compatible volatile default. |
| `ConnectionManager` (`backends/connectors/`) | Stable | Lazy shared registry keyed by `backend_type:settings_digest`. Each `get_manager()` acquisition requires exactly one `close()` release. |
| `scrapy_extension.backends.connectors.resolve_backend_config()` | Stable | Public fully qualified import used by all three component factories. |
| `ConnectionManager.acquire_lease()` / `ConnectionManagerLease` / `release_manager_acquire()` (`scrapy_extension.backends.connectors`) | Experimental | Additive lease-scoped acquisition over the Stable `ConnectionManager` pool: each `acquire_lease()` call is released by exactly one idempotent `lease.release()`, and `release_manager_acquire(owner, exact=True)` rolls back one acquire with one safe retry while preserving the factory's primary failure (the default `exact=False` closes the shared manager). Signature and teardown semantics may evolve in a pre-1.0 minor release with changelog notice. |
| `ConnectionManager.apply_scrapy_breaker_policy()` | Experimental | Applies an explicit Scrapy `SCRAPY_CIRCUIT_BREAKER_*` policy to an already-resolved shared manager without changing pool identity; a later differing already-explicit policy is dropped with a one-shot diagnostic. Shares the Experimental breaker-settings tier below. |
| `scrapy_extension.monitor.Monitor` / `NullMonitor` / `ScrapyStatsMonitor` | Stable | Public subpackage exports. The hook set is additive; `on_error("pop", ...)` includes backend pop failures as well as pop deserialization failures. `ScrapyStatsMonitor` emits the rolling pop-rate gauge under `queue/pop_rate_1m` for the default 60-second window and `queue/pop_rate_{N}s` for an overridden window; operation tags outside the safe tag grammar or credential-shaped are recorded as `errors/redacted`; fresh hooks are tiered below. |
| `BackendType`, `Serializer`, `JSONSerializer`, and `Settings` | Stable | Root-package exports and core extension contracts. |
| Root-exported exception classes | Stable | `BackendError`, `BackendConnectionError`, `BackendOperationTimeout`, `QueueError`, `StorageError`, `StorageBackpressureError`, `SerializationError`, and `ConfigurationError`; documented context attributes are part of each concrete exception's contract. The additive Elasticsearch outcome subclasses (`QueueOutcomeIndeterminateError`, `SetOutcomeIndeterminateError`, and `StorageOutcomeIndeterminateError`) remain catch-compatible with the established queue/set/storage contracts and expose only static redacted diagnostics. As a security boundary, terminal queue/pipeline `SerializationError` instances intentionally expose `data=None` and fixed text only; `serializer` remains available. |
| Root-exported concrete backend, mode, and backend-settings classes | Inherit backend tier | Stable except the Memcached classes, which are Experimental with that backend. |
| Root-exported membership filters, `DedupeStrategy`, and `build_membership_filter()` | Inherit strategy tier | See the strategy table below. |
| Established component/backend selection settings | Stable | Includes `SCRAPY_BACKEND_TYPE`, per-component backend type/settings pairs, and dedup/queue/storage strategy selectors. Fresh settings and hooks are listed separately below. |
| `ConfigurationError.setting_name` / `.setting_value` attributes | Stable | Operators use these for structured config diagnostics; a rename would break downstream log handlers. The sensitive-name redaction heuristic (password/secret/API-key/token/credential plus related access-key, pass/pwd, header/cookie, and URI/URL fragments → `***REDACTED***`) is part of the contract. All settings validation entry points (`model_validate`, `model_validate_json`, `model_validate_strings`) and `_secrets_dir` scalar sources share the redacted error boundary. |
| `StorageError(BackendError)` exception | Stable | Round-14 R14-A. Storage ops raise this instead of returning a silent sentinel; `except BackendError` catches every storage-path failure uniformly. `operation` + `key` kwargs are part of the contract. |

### Strategy tiers

| Strategy | Tier | Notes |
|---|---|---|
| Dedup `set` | Stable | Byte-identical to pre-strategy behavior; backed by `SetBackend`. |
| Dedup `memory` | Stable | LRU eviction; `SCRAPY_DEDUP_MEMORY_MAXSIZE` default 1,000,000 (round-9 U5). |
| Dedup `bloom` | Stable | Pure-stdlib; configurable FP rate; never false-negatives. |
| Dedup `cuckoo` | Stable | Pure-stdlib; raises `FilterFull` at capacity → degrades to passthrough + warn-once. |
| Queue `passthrough` | Stable | Default; delegates to `QueueBackend`. |
| Queue `delay` | Experimental | In-process `heapq`; hard crashes lose state since the last clean checkpoint. Clean-close snapshot uses queue storage, or `SCRAPY_STORAGE_BACKEND_*` for a queue-only backend; requires a unique owner in multi-worker deployments. |
| Queue `round_robin` | Experimental | Fully in-process per-worker queues/fairness cursor; same snapshot capability and ownership rules as `delay`; bypasses an MQ broker when paired with one. |
| Queue `throttle` | Experimental | In-process rate limiter; effective rate scales with worker count. |
| Queue `priority` | Experimental | Backend-side physical buckets; rejected with Kafka/RocketMQ because their consumers cannot isolate physical-topic scans. |
| Queue `time_wheel` | Experimental | In-process timing wheel + overflow heap; same snapshot capability and ownership rules as `delay`. |
| Queue `work_stealing` | Experimental | Backend-side worker queues; requires stable worker IDs and an explicit peer list; rejected with Kafka/RocketMQ. |
| Queue `ring_buffer` | Experimental | Bounded fully in-process storage; bypasses an MQ broker; snapshot uses queue or configured storage; hard crashes lose state since the last clean checkpoint. |
| Storage `passthrough` | Stable | Default; writes directly to `StorageBackend`. |
| Storage `batched` | Experimental | In-process buffer; hard crashes can lose an unflushed or detached in-flight batch. One strategy has one lifecycle owner: a same-owner attachment is idempotent, but a distinct second pipeline attachment is rejected. |

### Validation and redaction boundaries

These Stable contracts are security-relevant and fail closed:

- Key/queue/set names require exact built-in `str` values; string subclasses are
  rejected without invoking their protocol methods, and `max_length` measures
  the real string length. Programmatic booleans, `backend_type`, and identity
  helpers require exact built-in types (`bool`, `BackendType`/registered `str`,
  exact `str`) and reject spoofed `__class__`/protocol subclasses; a
  subclass-valued `BOT_NAME` falls back to `default`. A rejected `BackendType`
  lookup renders only exact primitives and redacts arbitrary objects without
  invoking their `repr`/`hash`/equality hooks; settings diagnostics accept only
  exact core Pydantic location containers.
- Redaction masks container-valued sensitive assignments (list/tuple/set/dict
  and quoted forms) and embedded DSN/authorization credential shapes while
  preserving safe siblings in wrapper mappings; it never inspects a hostile
  `__class__` property.
- Backend `push()` accepts the public `item=` keyword, and the Redis, MongoDB,
  and ElasticSearch implementations validate finite non-boolean priority; queue
  `pop()` validates finite non-negative timeout. Both use static `ValueError`
  text before I/O and never echo rejected values.
- Legacy numeric IPv4 lookalikes (including bare `0x` labels such as `0x.1`)
  are rejected by endpoint validators; MongoDB seed endpoints and URI
  authorities use the same strict seed grammar.
- Redaction recognizes sensitive bytes mapping keys, inspects only exact
  built-in strings/bytes/numbers and exact secret wrappers, and fails closed for
  hostile subclasses or metadata probes. Library-owned boundary frames release
  argument references on propagation and control-flow exceptions.
- Circuit-breaker transition observers are emitted outside the breaker lock but
  serialized in state-machine order; observer failures are swallowed.

### Fresh hooks and settings

Newer surfaces are grouped here with their explicit tier: **Experimental**
entries may still evolve in a minor bump with changelog notice, while
**Stable** entries follow the general pre-1.0 rule above.

| Surface | Tier | Why |
|---|---|---|
| `Monitor.on_filter_full()` + `FilterFull` exception path | Experimental | Round-7; want flexibility on the degrade contract. |
| `backpressure_pause_at` / `backpressure_resume_at` | Experimental | Round-4; fresh hysteresis semantics. |
| `SCRAPY_QUEUE_SNAPSHOT_OWNER` and snapshot-key v2 | Experimental | New worker-isolation and consumed-snapshot semantics; key format may evolve before 1.0. |
| `SCRAPY_REDIS_NAMESPACE` physical-key layout | Stable | Persistent data boundary. Future changes require explicit migration guidance. |
| `SCRAPY_MEMCACHED_ALLOW_FLUSH_ALL` | Stable | Destructive-operation safety gate; default remains false. |
| SQS/RocketMQ visibility/invisibility settings | Stable | Finite non-renewing lease semantics are operationally significant. |
| `SCRAPY_RETRY_ATTEMPTS` / `SCRAPY_RETRY_DELAY` | Stable | Initial attempt plus bounded retries with full-jitter exponential backoff. Scheduler-facing waits are capped by `SCRAPY_REACTOR_IO_TIMEOUT`. |
| `SCRAPY_REACTOR_IO_TIMEOUT` | Stable | Defaults to 5s, maximum 60s. Deferred-capable pipeline lifecycle, scheduler connection warm-up/manager release, and ack paths are offloaded; inherently synchronous scheduler methods retain a native-backend-timeout contract and only cap retry waits. |
| `scrapy_extension.backends.registry.BackendDescriptor` entry-point registration | Experimental | Public fully qualified import; no broad 3rd-party ecosystem yet. |
| `SCRAPY_CIRCUIT_BREAKER_ENABLED` (+ `_FAILURE_THRESHOLD`, `_RESET_TIMEOUT`) | Experimental | Opt-in 3-state breaker proxy (off by default); fresh failure-filter/admission contract may evolve. |
| `SCRAPY_DEDUP_STRICT` | Experimental | Strict per-process dedup rejection semantics; fresh degrade contract. |
| `SCRAPY_PIPELINE_MAX_STORAGE_ERRORS` | Experimental | Reliability-safe default is 10 consecutive failures; explicit `None` opts into best-effort loss. |
| `SCRAPY_QUEUE_ALLOW_CROSS_SPIDER` | Experimental | Explicit escape hatch for legacy/shared queue keys; identity fencing remains enabled by default. |
| `SCRAPY_STORAGE_BUFFER_MAX_AGE_S` | Experimental | Bounds the batched-storage age-flush window (crash-before-flush loss surface). |
| `SCRAPY_PIPELINE_MAX_ITEM_BYTES` | Experimental | Per-item serialized store cap (pipeline-side; distinct from queue-side `SCRAPY_QUEUE_MAX_ITEM_BYTES`). |

### Internal (no stability promise)

Everything `_`-prefixed, including `_RedactedStr`, `_json_default`,
`_validate_key_name`, `_hash_item`, `_get_mode_text`, and backend `_connect_*`
methods, is Internal. Unlisted helpers that are not exported by their owning
namespace are also Internal. These may be renamed, moved, or removed in any
release.

## Backend maturity tiers

| Backend | Queue | Set | Storage | Tier | Notes |
|---|---|---|---|---|---|
| Redis | Yes | Yes | Yes | Stable — full | Namespaced queue/set/storage domains; atomic Lua queue operations; leased immutable client/namespace generations with draining teardown and exact operation lease tokens released with bounded retries; no automatic data-command transport replay. Three effective topologies: standalone, Sentinel, and Cluster; `master_slave` is a deprecated primary-only compatibility alias, while its replica-read inputs are deprecated and reject unsupported intent. Cluster is DB0-only and its bounded redirect continuation budget is distinct from transport retry. The Stable `retry_on_timeout` compatibility input is deprecated and does not enable data replay. Hosts and endpoint lists reject legacy numeric IPv4 lookalikes including bare `0x` labels. The raw `client` property is a point-in-time SDK escape hatch. Legacy unnamespaced keys require explicit migration. |
| MongoDB | Yes | Yes | Yes | Stable — full | Acknowledged writes (`w>=1`/`majority`); TLS/auth; 4 modes (standalone, replica_set, sharded_cluster, atlas). Replica/mongos seed endpoints and URI authorities reject legacy numeric IPv4 lookalikes. BSON set-add encoding failures (including `DocumentTooLarge`) are wrapped as `BackendConnectionError`; corrupt storage expiry/data documents raise typed `StorageError`. |
| ElasticSearch | Yes | Yes | Yes | Stable — full | 2 modes (standalone, cloud); immutable leased generations; configured retry policy retained for safe reads/control setup, while all data mutations use a shared-transport no-replay view. Mutation response loss is surfaced as a typed indeterminate outcome and must be reconciled by callers: no automatic replay is not exactly-once. Partial, timed-out, failed-shard, and malformed responses fail closed. Logical names and clear prefixes are capped at 256 UTF-8 bytes; index setup creates explicit mappings (`priority` as `double`, keyword subfields `ignore_above: 256`, date fields) and integer priorities serialize as floats. Existing indices are not rewritten, but setup probes their mappings best-effort and warns on drift. Structurally identified corrupt payload hits are conditionally quarantined within a bounded per-pop budget; malformed hit identities fail closed without deleting. |
| Kafka | Yes | No | No | Stable — queue-only | Mechanism-aware SASL/SSL (PLAIN, SCRAM, ambient GSSAPI; OAUTH provider unsupported); broker-confirmed sends (`acks=1/all`), configured topic durability, conservative committed-offset group lag, and concurrent-safe per-message tokens. `priority`/`work_stealing` strategies are rejected; `clear_queue()` raises `QueueError`. |
| RabbitMQ | Yes | No | No | Stable — queue-only | Priority queues; per-message channel-generation tokens; mandatory synchronous publisher confirms. A worker-crash durable push receipt additionally requires the connected snapshot to be durable, non-auto-delete, non-exclusive, and delivery mode 2. HA policy remains operator-managed. |
| Pulsar | Yes | No | No | Stable — queue-only | Topic-bound concurrent ack tokens; per-topic background receive pumps make the first zero-time poll non-blocking, bound local prefetch to 100, recycle failed pumps only after serialized consumer retirement, and use bounded close/worker teardown waits. Large finite pop timeouts are sliced across condition waits; fallback-started retirements own their consumer close without pump shutdown re-closing it. Unreturned buffered deliveries remain unsettled for redelivery. Queue depth and purge require an admin API and are unsupported here. |
| SQS | Yes | No | No | Stable — queue-only | Standard queues; LocalStack + AWS; per-message receipt tokens; approximate depth; finite visibility lease without auto-renewal. |
| RocketMQ | Yes | Guard | Guard | Stable — queue-only | gRPC proxy (`--enable-proxy`, port 8081); single-outcome per-message deferred ack; finite invisibility lease; connect revalidates mutable consumer group, message-size, and invisibility settings before SDK construction; large finite pop timeouts are sliced across condition waits; queue depth and purge unsupported; `priority`/`work_stealing` rejected. |
| DynamoDB | No | No | Yes | Stable — storage-only | KV+TTL; LocalStack + AWS. |
| Memcached | No | No | Yes | **Experimental** | KV+TTL (storage-only); each operating thread owns a separate pymemcache client built from the validated generation snapshot so transactions run concurrently, mutations await server replies, and disconnect drains in-flight work before closing every distinct client; a control-flow interruption during drain is re-raised after clients close. Relative TTLs above 30 days convert to absolute Unix expiry and values beyond the unsigned 32-bit ceiling (`2**32 - 1`) fail before I/O as a redacted `StorageError`. TTL introspection and prefix clear unsupported; server-wide clear requires generation-scoped `allow_flush_all`; remote plaintext requires explicit `allow_remote_plaintext`. **Supply-chain caveat:** the supported `pymemcache>=4,<5` range currently resolves to the unmaintained 4.0.0 release. |

A "Guard" Set/Storage column means configuring that backend for the set/storage
component is rejected at config time (`ConfigurationError`) — the backend has
no native set/KV semantics. Pair it with a full backend (Redis, MongoDB,
ElasticSearch, Memcached, or DynamoDB) for dedup/storage.

## Hardening changes

### Configuration and performance hardening

The round-9 arc tightened the contract in three places that operators should
know about:

- **SV1–SV5 — config-time validation.** ~32 settings footguns closed across
  `settings/*.py`: mode enum types (SV1), mode-conditional
  `model_validator`s (SV2), cross-field auth/transport coherence (SV3 —
  security cluster, 3 high-severity credential bugs), URL/scheme format
  guards (SV4), and empty-string + unbounded-int gaps (SV5). Project
  cross-field/capability/unknown-name checks, boolean/backend-integer
  bundled scalar-grammar errors, and malformed environment-sourced scalar text
  raise `ConfigurationError`; direct explicit-argument Pydantic field
  bounds/enums, float-field (other than Memcached timeouts) and base `Settings`
  integer scalar-grammar failures raise `ValidationError`, while
  component/manager startup rebuilds both families as redacted
  `ConfigurationError`. See the
  [settings-validation spec](https://github.com/azwpayne/scrapy-extension/blob/main/docs/08-archive/insight/SPEC-round8-settings-validation.md).
- **U4 — `queue_len` depth sampling.** `BackendQueue(depth_sample_every=100)`
  bounds real backend depth probes while a non-zero cached depth is in its
  sampling window, reclaiming pop-path RTT budget at default config
  (`queue/queue.py`). An unknown or zero cache is probed on every call so
  drain/idle detection stays fresh; set `depth_sample_every=1` to restore
  per-call probing even for non-zero depth. A confirmed pop decrements a cached
  non-zero depth immediately. A failed pop never decrements local depth, though
  a scheduled depth sample on that attempt may refresh the cache from the
  backend. Pop attempts, including backend failures, refresh
  `queue/last_pop_epoch`; the rolling rate is event-sampled and may freeze after
  a stall. Pulsar and RocketMQ have no configured depth API, so their scheduler
  degrades conservatively to continued polling without depth-based backpressure.
- **U5 — memory default cap.** `MemoryMembershipFilter(maxsize=1_000_000)`
  default + `DelayQueueStrategy(max_held=100_000)` soft-cap warn-once
  prevent silent OOM on long high-cardinality crawls. Explicit
  `maxsize=None` / non-positive `max_held` remain as advanced opt-outs.

### Breaking hardening changes

The round-9c SV3 security cluster + the round-14 R14-A/R14-B/R14-F units
introduced **breaking** config-time validators. Each item is security- or
correctness-motivated; none are revertible without re-opening the footgun.

- **Pulsar `auth_token` requires `pulsar+ssl://`** (round-9c SV3-2). Token
  over plaintext leaks on the wire.
- **Redis `ssl_enabled=True` requires `ssl_cafile`** (round-9c SV3-3). TLS
  without a pinned CA is MITM-vulnerable.
- **`BackendQueue.push` pops `delay`/`source` from `request.meta`**
  (round-14 R14-F). Re-pushes no longer re-delay / re-source.
- **Memcached / DynamoDB / MongoDB storage ops RAISE `StorageError`**
  instead of returning a silent sentinel (round-14 R14-A). Fixes a
  data-loss contract bug — `store()` returning `None` was treated as success.
- **`SCRAPY_BACKEND_TYPE` raises `ConfigurationError`** (not pydantic
  `ValidationError`) for unknown values (round-14 R14-B). Additive:
  registered 3rd-party backend strings are now ACCEPTED at the Settings
  layer (restores round-5 R5-1).
- **Redis physical keys are namespaced and domain-separated.** Current code does
  not read legacy raw queue/set/storage keys. Persistent deployments must drain
  or explicitly migrate them before switching versions.
- **Storage TTL is uniform.** Direct storage calls accept only `None` or a
  positive integer; `ttl()` normalizes missing/permanent/expired states to
  `None` rather than backend-native negative/zero sentinels.
- **Memcached global clear is opt-in.** `clear_storage(None)` now raises unless
  `SCRAPY_MEMCACHED_ALLOW_FLUSH_ALL=True`; prefix clear remains unsupported.
- **Unknown bundled backend settings fail fast.** Nested extras and typoed flat
  prefix names no longer disappear into defaults.
- **Unsupported depth is explicit.** Pulsar/RocketMQ `queue_len()` now raises
  `NotImplementedError` instead of reporting a false zero; scheduler pending
  detection remains conservative.
- **Kafka/RocketMQ reject fanout queue strategies** (`priority` and
  `work_stealing`) instead of running with incorrect consumer/topic isolation.
- **Deterministic poison deliveries are terminally consumed.** Malformed queued
  payloads with an ack token are acked/dropped, surfaced as
  `SerializationError`, and counted rather than redelivered forever.

See the **Breaking** section of [`CHANGELOG.md`](CHANGELOG.md) `[Unreleased]`
and the [migration guide](../docs/06-guides/user-guides/migration-guide.md) for operator steps.

For the full change history, see [`CHANGELOG.md`](CHANGELOG.md).
