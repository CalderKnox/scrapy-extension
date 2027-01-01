# scrapy-extension — Codebase Deep Insight

**Shared backends let workers coordinate requests, duplicate history and item storage independently.**

> ⚠️ **HISTORICAL — pre-v1-hardening snapshot (last updated 2026-07-11).** This
> document predates the 2026-07-21 v1-hardening line, which introduced
> generation-fencing, durability-bound push, single-outcome token settlement, and
> capability isolation. The layered model in §2 and several per-backend notes no
> longer reflect current behavior; read this as historical context, not a current
> description. For the current architectural record see
> [`insight/ITERATIVE-HARDENING-2026-07-21.md`](https://github.com/CalderKnox/scrapy-extension/blob/53b1f8c910219e93d5f154b28a297475fd05378f/docs/08-archive/insight/ITERATIVE-HARDENING-2026-07-21.md);
> for the active frontier/closeout see
> [`insight/SPEC-2026-07-23-post-hardening-frontier.md`](https://github.com/CalderKnox/scrapy-extension/blob/53b1f8c910219e93d5f154b28a297475fd05378f/docs/08-archive/insight/SPEC-2026-07-23-post-hardening-frontier.md).
>
> **Generated:** 2026-07-05 (incremental from `/loop` + author deep-read of core ABCs)
> **Updated:** 2026-07-09 — §3.2 RocketMQ ack model corrected (it is **deferred-ack**, not atomic-pop; matches `rocketmq.py:66 requires_ack=True`); §3.3 serialization is now **symmetric** (P0 landed, `{"__b64__":...}` marker); test counts refreshed (1,972 passed). For the verified implementation-level risk register, see [`docs/08-archive/insight/DEEP-INSIGHT-2026-07-09-parallel-verified.md`](https://github.com/CalderKnox/scrapy-extension/blob/53b1f8c910219e93d5f154b28a297475fd05378f/docs/08-archive/insight/DEEP-INSIGHT-2026-07-09-parallel-verified.md).
> **Updated:** 2026-07-11 — in-session follow-up landed three TDD fixes (adversarially reviewed): (1) circuit breaker now wraps `pop_with_ack` AND `queue.py:_pop_with_ack` unwraps the breaker proxy so MQ per-message ack tokens survive under `SCRAPY_CIRCUIT_BREAKER_ENABLED`; (2) `BackendScheduler.from_settings` warns on strategy+MQ ack bypass; (3) `BackendSpiderMixin.setup_backend` acquires via the `ConnectionManager.get_manager` singleton. Suite re-synced: **2,026 collected / 1,989 passed / 37 skipped; coverage 99.42%; ruff + mypy --strict clean**. Remaining open: spider_mixin `from_settings` routing (issue), ES `StorageError`/`ttl()` (issue).
> **Updated:** 2026-07-10 — §3.2/§3.4 ack model collapsed from **three buckets to two**: SQS + Pulsar reclassified from "single-slot ack" to per-message-ack (both set `supports_concurrent_ack=True` at `sqs.py:140` / `pulsar.py:205`); the `_enforce_ack_concurrency_gate` is now documented as unreachable for bundled backends; added the strategy×MQ ack-bypass caveat (the largest risk the prior doc missed). Metrics re-synced to a 14-agent parallel verification run (**2,009 collected / 1,972 passed / 37 skipped; coverage 99.34%; ruff + mypy --strict clean**). Verified register: [`docs/08-archive/insight/DEEP-INSIGHT-2026-07-10-parallel-verified.md`](https://github.com/CalderKnox/scrapy-extension/blob/53b1f8c910219e93d5f154b28a297475fd05378f/docs/08-archive/insight/DEEP-INSIGHT-2026-07-10-parallel-verified.md).
> **Scope:** systematic, structured deep-dive. Covers all subsystems at architectural depth.
> **Sources:** `backends/base.py`, `exceptions/base.py`, the 3 strategy ABCs, `settings/base.py` (full reads); `connectors.py` / `scheduler.py` / `queue.py` (structural + prior agent findings); CLAUDE.md; coverage data; `.omc/plans/backlog-2026-07-03.md`.

---

## 1. System Purpose & Boundary

**`scrapy-extension`** is a Scrapy extension that turns a single-process crawler into a **distributed** one by externalizing Scrapy's in-process scheduler state, dedup set, and item sink onto pluggable backends.

**In scope:**

- Distributed request queue (priority-ordered, FIFO within priority)
- Distributed deduplication (exact or probabilistic membership)
- Distributed item storage (KV with TTL)
- 10 backend adapters (Redis, MongoDB, Kafka, RabbitMQ, ElasticSearch, RocketMQ, Pulsar, SQS, Memcached, DynamoDB)
- 3 pluggable strategy layers above the backends
- Resilience: retry, circuit breaker, backpressure, snapshot/restore
- Observability: Scrapy stats hooks

**Out of scope:**

- Scraping logic itself (spiders are user-authored; this package provides the *plumbing*)
- Proxy rotation, rate limiting at the HTTP layer, JS rendering
- Backend administration (brokers are externally managed)

**Scale:** ~18,191 LOC in `src/`, 73 unit-test files + 9 integration suites, **2,026 tests collected / 1,989 passed / 37 skipped (7 unit + 30 integration deselected) (2026-07-11)**, 99.42% coverage (95% floor), ruff + mypy --strict clean, 26/26 integration green.

---

## 2. The Layered Mental Model

Five layers, each independently substitutable:

```text
┌──────────────────────────────────────────────────────────────────┐
│  L5  Scrapy components    scheduler / dupefilter / queue /        │
│      (Scrapy-facing)      pipeline / spider_mixin                │
├──────────────────────────────────────────────────────────────────┤
│  L4  Strategy layers      ① MembershipFilter (dedup)             │
│      (pluggable)          ② QueueStrategy (queue semantics)      │
│                           ③ StorageStrategy (persistence)        │
├──────────────────────────────────────────────────────────────────┤
│  L3  Backend ABCs         Backend / QueueBackend /               │
│      (the contract)       SetBackend / StorageBackend            │
├──────────────────────────────────────────────────────────────────┤
│  L2  ConnectionManager    registry, lifecycle, retry, breaker    │
│      (lifecycle)                                                 │
├──────────────────────────────────────────────────────────────────┤
│  L1  Backend adapters     redis / mongodb / kafka / ... (10)     │
│      (implementations)    + registry + circuit_breaker + _redaction │
└──────────────────────────────────────────────────────────────────┘
        Configuration (pydantic-settings) cuts vertically through all layers
```

Each layer talks **only downward** through injected interfaces. Strategies receive a `ConnectionManager`; factory-backed components receive strategies+backends through their supported `from_settings()` / `from_crawler()` entry points, while `BackendQueue` is constructed directly. No layer reaches up.

---

## 3. The Backend Contract (L3) — `backends/base.py`

### 3.1 The 4-ABC family

| ABC | Methods | Capability |
|-----|---------|-----------|
| `Backend` | `connect`, `disconnect`, `is_connected`, `ping`, `backend_type` (property) | Lifecycle — every backend implements this |
| `QueueBackend` | `push`, `pop`, `queue_len`, `clear_queue` + `pop_with_ack`, `ack`, `nack` (defaults) | Priority queue |
| `SetBackend` | `add`, `remove`, `contains`, `set_len`, `clear_set` | Membership (dedup) |
| `StorageBackend` | `store`, `retrieve`, `delete`, `exists`, `ttl`, `clear_storage` | KV with TTL |

A concrete backend (e.g. `RedisBackend`) inherits `Backend` + whichever capability ABCs it supports. `BackendType` enum (`REDIS`, `MONGODB`, `KAFKA`, `RABBITMQ`, `ELASTICSEARCH`, `ROCKETMQ`, `PULSAR`, `MEMCACHED`, `SQS`, `DYNAMODB`) — 10 members, with a `_missing_` hook that's the **defensive backstop** for direct `BackendType(x)` calls; user-facing validation goes through `Settings._validate_backend_type` → `ConfigurationError` (round-14 R14-B).

### 3.2 The Ack-Capability Contract (round-2) — the most subtle design

`QueueBackend` declares two class-level flags:

```python
requires_ack: bool = False          # True for all MQ backends (Kafka/RabbitMQ/RocketMQ/SQS/Pulsar)
supports_concurrent_ack: bool = True  # True for ALL bundled backends — no bundled backend is single-slot (2026-07-10)
```

- **Atomic-pop backends** (Redis, MongoDB, ElasticSearch): `requires_ack=False`. Their `pop` removes the item in one step; `ack`/`nack` are no-ops; `pop_with_ack` returns `(item, None)`.
- **Per-message-ack (MQ) backends** (Kafka, RabbitMQ, **RocketMQ**, **SQS**, **Pulsar**): `requires_ack=True`, `supports_concurrent_ack=True` — **all five** MQ backends carry a per-message token (`pop_with_ack` returns `(item, token)`), so each pop is ackable independently and correctness holds under `CONCURRENT_REQUESTS > 1`. The scheduler carries the token in `request.meta["_backend_ack_token"]` and hands it to `ack(token=...)`. Per-backend ack mechanism: Kafka = contiguous-offset watermark commit (`kafka.py:678-687`); RabbitMQ = per-message delivery tag; RocketMQ = apache 5.1.1 gRPC `consumer.ack(msg)` over an invisible-duration window; SQS = per-message `ReceiptHandle` (`sqs.py:120-128`); Pulsar = per-message `MessageId` over a Shared subscription (`pulsar.py:182-193`).

> **Historical note (corrected 2026-07-10):** earlier versions described SQS
> and Pulsar as single-slot ack backends and allowed only passthrough strategy
> pops to preserve tokens. Both defects are closed. Every bundled MQ backend
> now has a per-message token, and every backend-delegating queue strategy uses
> the shared incarnation-bound `pop_with_ack` path. Fully local strategies
> (`round_robin`, `ring_buffer`) do not pop a broker delivery at all.

This contract is the reason the package can claim correct at-least-once semantics across heterogeneous MQ backends. It is non-obvious and load-bearing — touching it requires understanding both buckets and the backend-incarnation token fence.

### 3.3 Serialization

`JSONSerializer` + `_json_default` handles the non-JSON-native types in real Scrapy `request.meta`: `datetime`/`date` → ISO, `bytes`/`bytearray` → **tagged `{"__b64__": "..."}` marker reversed symmetrically on deserialize (2026-07-09 P0 — previously one-way base64-str)**, `Decimal` → str, `UUID` → str, `set` → list, `Enum` → `.value`, `Path` → str. Unhandled types raise `TypeError` — **no silent `str()` coercion**. `Serializer` is a `Protocol` (substitutable). Request **bodies** bypass this path entirely: `BackendQueue._request_to_dict` pre-base64-encodes the body and `_decode_body` decodes it (legacy UTF-8 migration + `validate=True`); the serializer's bytes branch therefore governs only `meta`/`cookies`/`cb_kwargs`. `"__b64__"` is a reserved `request.meta` key.

### 3.4 Capability matrix (verified vs CLAUDE.md)

| Backend | Queue | Set | Storage | Notes |
|---------|-------|-----|---------|-------|
| Redis | ✅ | ✅ | ✅ | ZADD/ZPOPMIN; full |
| MongoDB | ✅ | ✅ | ✅ | Full |
| ElasticSearch | ✅ | ✅ | ✅ | Full |
| Kafka | ✅ | — | — | MQ; `requires_ack=True` |
| RabbitMQ | ✅ | — | — | MQ; `requires_ack=True` |
| RocketMQ | ✅ (deferred-ack) | Guard | Guard | `queue_len` unsupported — `NotImplementedError`, callers degrade |
| Pulsar | ✅ | — | — | Shared subscription; per-message `MessageId` ack (`supports_concurrent_ack=True`) |
| SQS | ✅ | — | — | Standard queues; per-message `ReceiptHandle` ack (`supports_concurrent_ack=True`) |
| Memcached | — | — | ✅ | KV+TTL only |
| DynamoDB | — | — | ✅ | KV+TTL; app-level TTL |

3rd-party backends register via `[project.entry-points."scrapy_extension.backends"]` (entry-point name = backend-type string → callable returning a `BackendDescriptor`). The 10 bundled are statically seeded in `backends/registry.py` as dotted-path strings; **lazy-import is preserved** (paths only, no backend module imported at registry-build time).

---

## 4. The Three Strategy Layers (L4)

All three follow the same shape: ABC + concrete strategies + factory, selected via a `SCRAPY_*_STRATEGY` setting, defaults byte-identical to pre-strategy behavior.

### 4.1 ① Dedup — `MembershipFilter` (`dupefilter/filters/`)

| Strategy | `SCRAPY_DEDUP_STRATEGY` | Exactness | Cross-worker | Capacity |
|----------|-------------------------|-----------|--------------|----------|
| `SetMembershipFilter` | `set` (default) | Exact | Yes (via SetBackend) | Backend-bound |
| `MemoryMembershipFilter` | `memory` | Exact | No (per-process) | RAM-bound |
| `BloomMembershipFilter` | `bloom` | Probabilistic (no false-neg) | Depends on backing store | Fixed |
| `CuckooMembershipFilter` | `cuckoo` | Probabilistic (no false-neg) | Depends on backing store | Bounded (raises `FilterFull`) |

`FilterFull` lives on the abstract interface (not the concrete filter) so the dupefilter layer catches it by type without importing concrete strategies. `BackendDupeFilter` treats `FilterFull` as "treat as not-seen" rather than crashing the crawl — graceful degradation.

### 4.2 ② Queue semantics — `QueueStrategy` (`queue/strategies/`)

Eight strategies — the original four (default / delay / fairness / rate-limit) plus four added in round-15 for backend-agnostic priority, high-throughput short-delay scheduling, pop-side load balancing, and bounded-memory streaming:

| Strategy | `SCRAPY_QUEUE_STRATEGY` | Behavior | Snapshot/restore |
|----------|-------------------------|----------|------------------|
| `PassthroughQueueStrategy` | `passthrough` (default) | Direct delegate to QueueBackend | — (state backend-side) |
| `DelayQueueStrategy` | `delay` | In-process binary heap (`O(log n)`); pop blocks until ready | ✅ versioned JSON heap |
| `RoundRobinQueueStrategy` | `round_robin` | Push-side fairness across `source` tags | — |
| `ThrottleQueueStrategy` | `throttle` | Rate-limited pop (min seconds between pops) | — |
| `PriorityQueueStrategy` | `priority` | N-level physical buckets — strategy-layer priority that works on isolated-queue backends including SQS Standard; Kafka/RocketMQ are rejected because their consumers cannot isolate bucket scans. Higher caller priority → lower level index → popped first. | — (state backend-side) |
| `TimeWheelQueueStrategy` | `time_wheel` | `O(1)` hashed timing wheel + overflow heap for long delays. Faster than `delay`'s heap on workloads with many short-delay items. | ✅ versioned JSON (wheel + overflow) |
| `WorkStealingQueueStrategy` | `work_stealing` | Pop-side load balancing — own queue `<name>:<worker_id>` first, steal from peer queues round-robin when idle. Composes with `round_robin` (push-side). | — (state backend-side) |
| `RingBufferQueueStrategy` | `ring_buffer` | Bounded in-process circular buffer with overflow policy (`reject` / `drop_oldest` / `block`). Buffer IS the storage (backend QueueBackend ignored). Items lost on crash (documented). | ✅ versioned JSON (buffer + dropped count) |

Each strategy receives a `ConnectionManager` and drives the underlying QueueBackend (and StorageBackend where needed) — except `RingBufferQueueStrategy`, which ignores the backend entirely (the buffer is the storage). **Snapshot/restore** (`snapshot()` / `restore()`, initiative #3) lets strategies with in-process held state (`Delay` / `TimeWheel` / `RingBuffer`) persist state for crash/restart recovery — `BackendQueue` calls `snapshot()` on `close()` and `restore()` on startup. Default is `None` (nothing to persist). `Priority` and `WorkStealing` carry no in-process state (all state lives in backend-side physical queues).

Push durability is not a strategy capability probe. `BackendQueue` prepares one
immutable local/backend route before serialization, then commits the serialized
item through that route. Backend routes call one `ConnectionManager` operation
that snapshots the exact raw backend and circuit breaker, performs the push,
and returns a private worker-crash durability receipt. Only literal `True`
publishes a persistent dedup marker or permits source ACK. Delay/time-wheel
default changes cannot flip the prepared branch; older strategy claims,
third-party backends, and custom queue return values fail closed to the
lifecycle-local shadow. RabbitMQ derives the receipt under its delivery lock
from the connected queue/message policy, not from publisher confirmation alone.

### 4.3 ③ Storage — `StorageStrategy` (`storage/strategies/`)

| Strategy | `SCRAPY_STORAGE_STRATEGY` | Behavior |
|----------|---------------------------|----------|
| `PassthroughStorageStrategy` | `passthrough` (default) | Direct write per item |
| `BatchedStorageStrategy` | `batched` | Global FIFO of backend-bound records; threshold/manual/age/close drains each record through its originating backend; ordinary partial failure re-enqueues the backend-bound unwritten tail; crash-before-flush loses the in-flight batch (documented) |

**Backend-agnostic:** each `store()` call receives the `StorageBackend` (the pipeline owns the backend lifecycle). This is the cleanest of the three strategy layers.

---

## 5. Scrapy Components (L5)

Factory support is component-specific: scheduler, dupefilter, and pipeline expose
both `from_settings()` and `from_crawler()`; `BackendSpiderMixin` exposes
`from_crawler()`; `BackendQueue` is constructed directly.

| Component | File | Responsibility |
|-----------|------|----------------|
| `BackendScheduler` | `schedule/scheduler.py` (806 LOC) | Scrapy scheduler; uses `BackendQueue` + dedup; defensive third-party ack-concurrency gate; backpressure pause/resume |
| `BackendDupeFilter` | `dupefilter/dupefilter.py` (403 LOC) | Delegates to a `MembershipFilter`; handles `FilterFull` gracefully |
| `BackendQueue` | `queue/queue.py` (725 LOC) | Request serialization/deserialization; delegates push/pop to a `QueueStrategy`; carries ack tokens in `request.meta`; depth-probe sampling (U4) |
| `BackendPipeline` | `pipeline/pipeline.py` (351 LOC) | Item storage via a `StorageStrategy` + `StorageBackend`; C2 escalation (max consecutive errors) |
| `BackendSpiderMixin` | `spider/spider_mixin.py` (395 LOC) | Spider mixin; `from_crawler()` performs automatic setup, while direct construction requires explicit `setup_backend()` |

`resolve_backend_config()` (in `backends/connectors/`) is the central config resolver used by all three component factories — enables **multi-backend coexistence**: queue in Redis, dedup in MongoDB, storage in ElasticSearch, each via independent connection managers keyed separately by `backend_type:settings_hash`.

---

## 6. Connection Management (L2) — `backends/connectors/` (939 LOC at snapshot; now a package split across `_manager.py` / `_config.py`)

`ConnectionManager` is the most complex single class in the codebase:

- **Lazy singleton registry** — class-level `_managers` dict keyed by `backend_type:settings_hash`; thread-safe via `_registry_lock`
- **LRU eviction at cap** — `MAX_MANAGERS` (default unbounded-configurable); `_collect_orphans_under_lock()` pops orphaned (refcount=0) entries under the lock, returns victims; **caller disconnects AFTER lock release** (round-14 R14-E fix — was a verified lock-mismatch bug, fixed in `.omc/ultragoal/plans/connection-manager-suite-lock-fix/`)
- **Exponential backoff retry** — full-jitter; `retry_attempts` (capped 0-20), `retry_delay`; `on_retry` monitor hook
- **A2 single-connect ownership** — N threads racing on `.backend` → exactly one owner takes the slow connect path; peers wait on `_connected_event`; owner errors propagate to all waiters
- **Circuit-breaker wiring** — `_get_breaker()` reads `SCRAPY_CIRCUIT_BREAKER_ENABLED` lazily; `get_queue_backend()` / `get_set_backend()` / `get_storage_backend()` return wrapped proxies when enabled, raw backends when disabled (byte-identical default)
- **`_create_backend()`** — imports backend classes dynamically (lazy)

`resolve_backend_config(settings, type_key, settings_key)` — module-level helper; per-component backend override (`SCRAPY_QUEUE_BACKEND_TYPE` etc.) with fallback to global `SCRAPY_BACKEND_TYPE`.

---

## 7. Cross-Cutting Concerns

### 7.1 Lazy Import (PEP 562)

`__init__.py` uses `_OPTIONAL_IMPORTS` dict + `__getattr__`. **Critically (R14-H)**: `__getattr__` distinguishes "genuine missing optional dep" (→ wrap as install hint) vs "real bug inside backend module" (→ re-raise original traceback) by checking `ModuleNotFoundError.name` against `_OPTIONAL_DEP_MODULES`. This prevents masking real bugs as "install scrapy-extension[X]". `pip install scrapy-extension` works without any backend deps.

### 7.2 Multi-Backend Coexistence

The killer feature. Override per component:

```text
SCRAPY_QUEUE_BACKEND_TYPE=redis     + SCRAPY_QUEUE_BACKEND_SETTINGS=...
SCRAPY_SET_BACKEND_TYPE=mongodb     + SCRAPY_SET_BACKEND_SETTINGS=...
SCRAPY_STORAGE_BACKEND_TYPE=elasticsearch + SCRAPY_STORAGE_BACKEND_SETTINGS=...

```

Unset keys fall back to `SCRAPY_BACKEND_TYPE` / `SCRAPY_BACKEND_SETTINGS`. Each component gets its own `ConnectionManager` (keyed separately in the registry).

### 7.3 Resilience — four independent mechanisms

1. **Retry** — `ConnectionManager.connect()` full-jitter exponential backoff (max 20 attempts)
2. **Circuit breaker** (`backends/circuit_breaker.py`, 440 LOC, **100% coverage**) — opt-in (`SCRAPY_CIRCUIT_BREAKER_ENABLED`); CLOSED→OPEN on N consecutive failures; OPEN→HALF_OPEN after timeout; HALF_OPEN→CLOSED on success or back to OPEN on failure. Wraps backends via `_QueueBackendProxy` / `_SetBackendProxy` / `_StorageBackendProxy`.
3. **Backpressure** (`backpressure_pause_at` / `backpressure_resume_at`) — depth-based pause/resume with **hysteresis** (resume ≤ pause, else `ConfigurationError`); scheduler returns `None` (Scrapy's contract-correct "slow down" signal)
4. **Snapshot/restore** — queue strategies persist in-process state on close, restore on startup (initiative #3); corrupt state is logged + skipped, never crashes

### 7.4 Observability — `monitor/` (Unit F Tier-2)

| Class | Role |
|-------|------|
| `Monitor` (ABC) | Interface every component accepts |
| `NullMonitor` | Safe default (no crawler, no stats) |
| `ScrapyStatsMonitor` | Wired by `from_crawler` when `crawler.stats` available |

Components accept `monitor: Monitor = NullMonitor()` and call hooks: `on_queue_depth(depth)`, `on_pop_rate(count)`, `on_filter_saturation(ratio)`. Wiring is **additive** — existing stat keys unchanged. Gated by `SCRAPY_MONITOR_BACKPRESSURE_THRESHOLD` (1000) and `SCRAPY_MONITOR_POP_RATE_WINDOW_S` (60.0).

### 7.5 Defensive Secret Redaction — `exceptions/base.py`

`ConfigurationError(setting_name, setting_value)` **auto-redacts** when `_is_sensitive_name(name)` (fragments: password/secret/api_key/apikey/token/credential) OR `_is_secret_value(value)` (pydantic SecretStr/SecretBytes detected by type-name — no pydantic import). Raw value never retained on the exception once redacted. Prevents accidental secret leaks via `repr(exc)` or debug-logging.

### 7.6 Input Validation at Boundaries

`_validate_key_name()` (regex `^[a-zA-Z0-9._:-]+$`) prevents queue/set/index name injection. `_hash_item()` SHA256 for fingerprints. `queue_max_item_bytes` / `pipeline_max_item_bytes` (1 MiB default) reject oversized items at push/store time — prevents silent drops by capped backends (Memcached 1 MB, DynamoDB 400 KB).

---

## 8. Configuration Surface — `settings/base.py` (322 LOC)

`Settings(BaseSettings)` — pydantic-settings, `env_prefix="SCRAPY_"`, `case_sensitive=False`, `extra="ignore"`.

**Categories:**

| Category | Settings |
|----------|----------|
| Backend selection | `backend_type`, per-component `_BACKEND_TYPE` overrides |
| Connection | `retry_attempts` (0-20), `retry_delay` |
| Sizing | `queue_max_item_bytes`, `pipeline_max_item_bytes` (1 MiB each) |
| Strategies | `storage_strategy` (passthrough/batched); dedup/queue strategies via their own keys |
| Pipeline escalation | `pipeline_max_storage_errors` (C2: None=swallow, N=raise after N+1 consecutive) |
| Circuit breaker | `circuit_breaker_enabled` (False default), `_failure_threshold` (5), `_reset_timeout` (30s) |
| Backpressure | `backpressure_pause_at`, `backpressure_resume_at` (BP-1, hysteresis cross-validated) |
| Queue sampling | `queue_depth_sample_every` (100, round-9 U4), `queue_delay_max_held` (100k, round-9 U5 OOM cap) |
| Observability | `monitor_backpressure_threshold` (1000), `monitor_pop_rate_window_s` (60.0) |

Cross-validation: `_validate_backpressure_thresholds` (round-4 BP-1) — pause/resume non-negative, resume ≤ pause.

Per-backend settings modules: `redis.py` (3 effective topologies plus one
deprecated primary-only compatibility alias), `mongodb.py` (4 modes),
`kafka.py` (3), `rabbitmq.py` (3), `elasticsearch.py` (2), `rocketmq.py` (3),
`pulsar.py` (2), `sqs.py` (2), `memcached.py` (1), `dynamodb.py` (2).

---

## 9. Quality Posture

| Dimension | Status |
|-----------|--------|
| Unit coverage floor | **95%+** (actual **99.42%**, 2026-07-11) |
| `circuit_breaker.py` | **100%** (137/137 stmts, 30/30 branches) — full state machine |
| `monitor/` (base + stats) | **100%** |
| `storage/strategies/` | 99-100% (batched.py 98.36% — 1 empty-flush branch) |
| `connectors.py` (now the `connectors/` package) | ~90% (84.6% CM-only / 90.1% full L2 suite) — missing the `_registry_key` JSON-failure fallback + the `connect()` contract-violation guard (2026-07-10 re-measure; prior "100%" claim was stale) |
| Integration suites | 26/26 green (skip-by-default; two-layer gate `SCRAPY_TEST_INTEGRATION=1` + per-backend URL) |
| Ruff | clean |
| Type hints | full; `py.typed` marker |
| Test count | 2,026 collected / 1,989 passed / 37 skipped (2026-07-11) |

Test architecture: pytest with mocked backends (no real services for unit); real-broker integration in `tests/integration/` (docker-compose bring-up).

---

## 10. Tech Debt & Risk Posture

### Mature / low-risk

- Backend ABCs and the 4-capability model — stable since early rounds
- Ack-capability contract — non-obvious but well-tested
- Circuit breaker — 100% coverage, 31-test suite (2026-07-11; wraps `push`/`pop`/`pop_with_ack`)
- ConnectionManager — hardened by connection-manager-suite-lock-fix (R14-E)
- Lazy import with R14-H dep-vs-bug discrimination

### Architect-deferred (per 2026-07-03 backlog)

- #17 Depth-probe before backpressure gate (MED) — bounded jitter; costs per-pop RPC
- #18 Snapshot versioning + restore diagnostics (MED) — forward-looking
- #19 Lock-free-read invariant doc + test (LOW)
- #20 Staleness doc on queue/depth (LOW)
- #21 Cross-instance Throttle via shared backend counter (LOW)
- #22 RoundRobin cross-worker fairness doc (LOW)

### Recent additions (less battle-tested)

- `monitor/stats.py` — Unit F Tier-2; 100% covered but newer
- `storage/strategies/batched.py` — at-least-once semantics documented; crash-before-flush data loss is a known separate failure mode
- RocketMQ integration suite — flake-tolerant (skips on apache proxy NPE; string-matches broker error text — fragile to broker version bumps)

### Operational cautions

- `monitor/` and `StorageStrategy` are NOT in package `__all__` — internal-only surface (deliberate; separate API-export decision pending)
- RocketMQ `queue_len` permanently `NotImplementedError` (apache 5.x SimpleConsumer has no depth API) — all 3 callers gracefully degrade, but operators reading depth stats need to know
- Batched storage + crash = in-flight batch lost — documented but worth flagging in ops guides
- `/goal` bridge dead in this environment (omc CLI missing) — ultragoal artifacts execute inline

---

## 11. Round History (the codebase carries its evolution)

The code is annotated with `round-N` / initiative markers — this codebase has been through deliberate architectural iterations:

| Round | Theme | Representative markers |
|-------|-------|------------------------|
| 2 | Ack-capability contract | `requires_ack`, `supports_concurrent_ack`, `pop_with_ack` |
| 4 | Backpressure (BP-1) | `backpressure_pause_at` / `_resume_at`, hysteresis |
| 5 | 3rd-party backend registry (R5-1) | `BackendType \| str`, entry-points |
| 9 | Queue hot-path (U4 sampling, U5 OOM cap, D2 size cap) | `queue_depth_sample_every`, `queue_delay_max_held`, `queue_max_item_bytes` |
| 12 | Operability (U2) | `monitor_backpressure_threshold`, `monitor_pop_rate_window_s` |
| 13 | Storage error family | `StorageError` exception |
| 14 | Documentation + hardening (R14-B/C/E/H) | `_validate_backend_type` ConfigurationError, registry lazy-import, victim-disconnect-outside-lock, dep-vs-bug discrimination |

This is a **mature, deliberately-evolved** codebase. Each round left the code more defensive and the contract more explicit. The "diminishing returns" verdict from the 2026-07-03 backlog reflects this — the architectural surface is saturated; remaining work is feature-driven (new backends, new strategies) not surveillance-driven.

---

## 12. Onboarding Map

**Read in this order:**

1. `README.md` (project root) — system overview, capability matrix
2. `src/scrapy_extension/backends/base.py` — the 4 ABCs + ack contract (this is the contract everything else implements)
3. `src/scrapy_extension/exceptions/base.py` — error model + secret redaction
4. `src/scrapy_extension/settings/base.py` — global config (cross-validated)
5. `src/scrapy_extension/backends/connectors/` — `ConnectionManager` (the lifecycle + registry + retry + breaker wiring; `_manager.py`, with `resolve_backend_config` in `_config.py`)
6. Pick ONE backend impl (e.g. `redis.py`) — see how the ABCs are realized
7. The 3 strategy ABCs (`dupefilter/filters/base.py`, `queue/strategies/base.py`, `storage/strategies/base.py`) — see the pluggability shape
8. `schedule/scheduler.py` — see how everything is wired into Scrapy
9. `docs/05-runbooks/runbook.md` — operational settings reference

**Run to verify health:**

```bash
uv sync
uv run pytest -q                    # ~13s, 1989 passed / 37 skipped (2026 collected)
uv run pytest --cov=scrapy_extension --cov-report=term-missing  # 95%+ floor
uv run ruff check src/ tests/       # clean
```

---

## 13. TL;DR

`scrapy-extension` is a **layered, capability-gated, strategy-pluggable** Scrapy distribution layer. Its core insight: model backends as a 4-ABC family (`Backend` + `Queue` + `Set` + `Storage`), let concrete backends declare which they implement, and gate unsupported combinations at config time (`ConfigurationError`). Above that, three strategy ABCs (`MembershipFilter`, `QueueStrategy`, `StorageStrategy`) make dedup / queue semantics / persistence pluggable without touching backends. `ConnectionManager` owns lifecycle (singleton registry, retry, breaker, eviction). The ack-capability contract (round-2) is the most subtle load-bearing design — it's what makes at-least-once correctness uniform across heterogeneous MQ backends.

The codebase is **mature** (high coverage, critical-module focus, ruff + mypy --strict gates, and integration coverage) — but **not yet "saturated"**: the 2026-07-10 14-agent parallel verification (see [`DEEP-INSIGHT-2026-07-10`](https://github.com/CalderKnox/scrapy-extension/blob/53b1f8c910219e93d5f154b28a297475fd05378f/docs/08-archive/insight/DEEP-INSIGHT-2026-07-10-parallel-verified.md)) found (a) the §3.2 ack model had drifted into a stale three-bucket framing whose single-slot bucket is empty for every bundled backend, (b) strategy token propagation needed a defensive override-based gate, and (c) `BackendSpiderMixin` bypasses the `from_settings` safety wiring. These are correctness-doc + integration-path gaps, not architectural debt — future value is feature-driven **and** a targeted cleanup of the integration contract.
