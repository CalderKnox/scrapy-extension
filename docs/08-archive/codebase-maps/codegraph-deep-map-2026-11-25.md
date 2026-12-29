# scrapy-extension — Knowledge Base

**Use this map to trace dependencies at commit `d0b49f1`. Check current architecture tests before relying on an old boundary.**

**Scope**: `scrapy-extension` @ `d0b49f1`, version 0.1.0, `requires-python >=3.11`, 103 source modules, 5,310 unit test functions, 14 integration modules / 49 tests. Built from ten subsystem maps, four cross-cutting analyses with adversarial verdicts, a completeness critique, and gap-fill probes; every non-obvious claim below was re-checked against source in this session with `codegraph` plus direct reads. Items marked **[verified]** were re-read or executed; **[suspected]** are inferred from adjacent code; **[unverified]** rest on input maps alone. Where inputs disagreed, the disagreement is named.

---

## 1. Executive summary

scrapy-extension is a Scrapy plugin that replaces four Scrapy components — `SCHEDULER`, `DUPEFILTER_CLASS`, `ITEM_PIPELINES`, and an optional `Spider` mixin — with versions backed by ten distributed stores: Redis, MongoDB, Elasticsearch, Memcached, DynamoDB (data-store adapters) and Kafka, RabbitMQ, RocketMQ, Pulsar, SQS (message brokers). It implements three narrow interfaces (`QueueBackend`, `SetBackend`, `StorageBackend`, `src/scrapy_extension/backends/base.py:166/412/424`) and layers five semantic tiers on top: a lazy path-only registry, a process-global pooled `ConnectionManager` with refcounted leases, per-backend connection *generations* with publish/lease/drain fences, a strategy layer for queue ordering and storage batching, and a redaction boundary that rebuilds every public exception from static text.

The mental model in one paragraph: **Scrapy's engine is synchronous and single-threaded on the reactor; the extension makes every backend call either an atomic one-round-trip operation or an explicitly offloaded, lifecycle-fenced one, and treats every error crossing a component boundary as untrusted text that must be reconstructed.** A `Request` becomes a size-capped base64 JSON envelope stamped with project/spider identity; the dupefilter is consulted once, on push; MQ deliveries carry an opaque ack token in `request.meta["_backend_ack_token"]` that is settled at `response_received` (not at callback completion); and teardown is a multi-stage, retryable, at-most-once state machine per component.

What makes it unusual: (a) **redaction is a first-class architecture**, not a helper — three nested decorator boundaries `del` their locals before re-raising so tracebacks cannot be walked to recover credentials (`src/scrapy_extension/exceptions/_redaction.py`); (b) **ownership is proved by CPython frame introspection** — four modules scan `sys._current_frames()` for a local variable with a specific name to decide whether a close/finalizer owner is still alive (`schedule/_lifecycle.py:131`, `backends/connectors/_manager.py:550`, `queue/queue.py:136`, `dupefilter/dupefilter.py:206`); (c) **durability is a proof object**, a frozen `_QueuePushReceipt` whose `worker_crash_durable is True` is checked by identity, not truthiness (`backends/base.py:151`, `_manager.py:3005`); (d) the repo ships its own executable contract suite that parses CI YAML, docs and ASTs and even `exec`s the CI coverage heredoc (`tests/test_api_documentation_contract.py:150`).

---

## 2. Layered architecture

| Path | Responsibility | Key symbols (file:line) |
|---|---|---|
| `core/types.py` | Dependency-free leaf: `BackendType`, key grammar, pop-timeout normalization | `validate_key_name` :100, `normalize_pop_timeout` |
| `exceptions/base.py` | 11 exception classes + redaction engine + fragment registry. No package imports | `BackendError` :552, `QueueError` :608, `BackendConnectionError` :580 |
| `exceptions/_redaction.py` | 8 terminal boundary decorators + sanitizers | `queue_operation_error_boundary` :104, `storage_operation_error_boundary` :328, `backend_connection_error_boundary` :703 |
| `settings/_redacted.py` | Single redaction + scalar-grammar boundary for all 11 pydantic models | `RedactedBaseSettings` :703, `_TRUSTED_SETTINGS_CLASSES` :382 |
| `settings/base.py` | Global `Settings` (21 fields, `SCRAPY_` prefix) | `Settings` :30, `_validate_backend_type` :64 |
| `settings/{redis,mongodb,…}.py` | Per-backend pydantic models + security validators | `RedisSettings`, `MongoDBSettings`, … |
| `backends/base.py` | The four ABCs, TTL contract, durability types | `Backend` :91, `QueueBackend` :166, `StorageBackend` :424, `_push_with_durability` :211 |
| `backends/registry.py` | Lazy path-only descriptor registry + entry-point discovery | `BackendDescriptor` :80, `_BUNDLED_DESCRIPTORS` :120, `get_registry` :351 |
| `backends/connectors/_manager.py` | Pooled managers, leases, single-flight construction, retry, retirement | `ConnectionManager` :616, `_get_manager_with_token` :1016, `MAX_MANAGERS` :675 |
| `backends/circuit_breaker.py` | Opt-in dynamic proxies over the three interfaces | `CircuitBreaker` :223, `_QueueBackendProxy` |
| `backends/_generation.py` | Shared publish/lease/drain fence | `GenerationLeaseGate` :48 |
| `backends/{redis,…,sqs}.py` | Ten concrete adapters | `RedisBackend` :311, `KafkaBackend`, …, `SqsBackend` |
| `queue/queue.py` | Envelope serialization, strategy delegation, snapshot persist/restore | `BackendQueue` :156, `_push` :593, `close` :1823 |
| `queue/strategies/*` | 8 ordering strategies + factory | `QueueStrategy`, `build_queue_strategy` |
| `queue/snapshot.py` | Manifest-last chunked checkpoints | `SnapshotRepository` :91, `gc` :974 |
| `dupefilter/dupefilter.py` | Dedup lifecycle + transactional reserve/commit | `BackendDupeFilter` :304, `request_seen_with_reservation` :1835 |
| `dupefilter/filters/*` | set / memory / bloom / cuckoo strategies | `MembershipFilter` :32 |
| `schedule/scheduler.py` | Scrapy `SCHEDULER` | `BackendScheduler` :571, `enqueue_request` :3052, `next_request` :3584 |
| `pipeline/pipeline.py` | Scrapy `ITEM_PIPELINES` | `BackendPipeline` :163, `_close_locked` :1041 |
| `storage/strategies/*` | passthrough / batched | `BatchedStorageStrategy` :82 |
| `spider/spider_mixin.py` | Programmatic front door | `BackendSpiderMixin` :123, `close_backend` :2198 |
| `monitor/*` | 18-hook telemetry seam | `Monitor`, `ScrapyStatsMonitor` |
| `utils/reactor.py` | (operation, bounded) Deferred pair | `defer_to_thread_ordered` :89 |
| `utils/_drain.py` | Deadline-bounded condition drain | `bounded_drain_wait` :27 |

```mermaid
flowchart TD
  ROOT["scrapy_extension/__init__.py<br/>37 eager + 32 lazy (PEP 562)"]
  ROOT --> CORE["core/types.py"]
  ROOT --> EXC["exceptions/*"]
  ROOT --> SET["settings/*"]
  ROOT --> COMP
  subgraph COMP["Scrapy components"]
    SCH["schedule/scheduler.py"]
    DUP["dupefilter/dupefilter.py"]
    PIPE["pipeline/pipeline.py"]
    MIX["spider/spider_mixin.py"]
    QU["queue/queue.py"]
    ST["storage/strategies/*"]
    QS["queue/strategies/*"]
  end
  COMP --> CONN["backends/connectors/*<br/>ConnectionManager + leases"]
  CONN --> REG["backends/registry.py<br/>path-only descriptors"]
  CONN --> BRK["backends/circuit_breaker.py"]
  CONN --> GEN["backends/_generation.py"]
  CONN --> BE["backends/{10 adapters}.py"]
  BE --> GEN
  BE --> EXC
  SET --> EXC
  QS --> QU
  QU --> CONN
  ST --> CONN
  BRK --> EXC
  MIX --> SCH
  MIX --> QS
```

Import order is acyclic: `core.types` → `exceptions` → `settings` → `backends.base` → `registry` → `connectors` → ten adapters → components. `codegraph cycles` reports none. The root `__init__` eagerly imports every component module (~77 `scrapy_extension` modules, ~175 ms) but **zero** optional SDKs **[verified]**.

---

## 3. End-to-end request lifecycle (verified hops)

**Startup.** `ExecutionEngine.open_spider_async` → `BackendScheduler.from_crawler` (`scheduler.py:1315`) → `from_settings` (`:819`): resolves the queue config (`resolve_backend_config`, `connectors/_config.py:97`, capability `{queue}`), applies a registry-only consumer scope for Kafka/RocketMQ (`:919-935`), `ConnectionManager.acquire_lease` (`_manager.py:1002`), builds the strategy, and — only for stateful strategies on a queue-only backend — acquires a *second* storage-capable manager for snapshots (`:1035-1073`). Dupefilter construction acquires a third lease (capability `set`, `dupefilter.py:1137`). Then `scheduler.open` (`:1487`) opens the dupefilter, warms connections, and `_finish_open` (`:1920`) constructs `BackendQueue` **on a worker thread** (its `__init__` does synchronous storage I/O at `queue.py:392` → `_restore_snapshot` `:2205`), binds the strategy before `open()`/restore, wires `response_received`/`spider_error` leases, and publishes `OPEN`.

**Manager connect.** `ConnectionManager.connect` (`_manager.py:1548`) runs `_connect_with_retries` (`:1782`): at most `retry_attempts + 1` attempts (`retry_attempts` ∈ [0,20], `settings/base.py:132`) within a deadline of `reactor_io_timeout` (≤60 s), sleeping `retirement_event.wait(min(remaining, full_jitter(base·2ⁿ, cap 3600)))` (`_retry.py:38`, `_manager.py:1890`). Publish is `self._backend = backend; _connection_generation += 1` under `_lock` (`:2152`); a result arriving after retirement is disconnected and rejected with `"Connection completed after ConnectionManager release"` (`:2150-2174`).

**Push.** `enqueue_request` (`scheduler.py:3052`): restore the user errback → phase `dedup` → `request_seen_with_reservation` (read-only membership probe; `dupefilter.py:2196-2243`) → phase `push` → `_push_queue_with_durability` (identity-checks `push is _scheduler_protocol_push`, `:183-197`) → `BackendQueue._push` (`queue.py:593`): validate `delay`/`priority`/`source`, freeze the strategy route via `_prepare_push`, reject a broker-sourced replacement on a volatile route with `QueueError` (`:692-707`), serialize (stripping ack token/delay/source, `:477-481`), cap bytes, `prepared_push.commit(require_durable=token is not None)`, set the post-commit marker (`:744-746`), *then* consume `delay`/`source` and ack the source token (`:759-790`). Dedup commits **by durability**: `commit_reservation` only when the receipt is literally `True`, else `commit_volatile_reservation` (process-local LRU shadow) or rollback (`scheduler.py:3191-3217`).

**Pop → ack.** `next_request` (`:3584`) is synchronous on the reactor: backpressure depth from `len(self._queue)` (not the stats gauge, `:3601-3610`), `queue.pop(timeout=0)` → `_read_pop` → strategy `pop_with_ack` → `_pop_backend_instance_with_ack` (`strategies/base.py:409`) wrapping the raw token in `_BoundQueueAckToken(backend, physical_queue, raw)`. `_process_pop` (`queue.py:997`): ack token-only tombstones; nack foreign envelopes; **ack** undeserializable poison (so it cannot redeliver forever) then raise `SerializationError`; inject `meta["_backend_ack_token"]`. The engine fires `signals.response_received` inside `_download`'s `finally` (`engine.py:527-533`) — **that is the ack**, before the callback and pipeline run. `_claim_request_settlement` (`scheduler.py:2343-2363`) makes the first of `response_received`/`spider_error` win; the worker runs `defer_to_thread_ordered(queue.ack, …)` off-reactor.

**Item → storage.** `BackendPipeline.process_item` (`pipeline.py:1133`) → `_process_item_unlocked` (`:1284`): skip if storage-incapable, `{prefix}:{spider}:{ISO}:{uuid8}` key, JSON serialize, oversize guard, `_store_item` which **re-resolves** `get_storage_backend()` per item (`:1484`), then classify errors (backpressure/validation re-raised; ordinary failures counted up to `max_storage_errors`, default 10).

**Teardown.** Engine order: slot close → downloader → **pipelines** (`_close_locked` `:1041`: wait active stores, `strategy.close()`, publish closed, release the manager exactly once) → **scheduler** (`_close_locked` `:2682`: fence unsettled open, await `_pending_settlement_barrier`, `queue.close` off-reactor, disconnect signal leases, release dupefilter, release snapshot lease then queue lease) → `spider_closed` → `BackendSpiderMixin.close_backend` (`:2198`). `BackendQueue.close` (`:1823`) stops admission, drains under `reactor_io_timeout`, persists the snapshot (unless lossy), marks `_strategy_cleanup_state='started'` **before** `strategy.close()` so destructive cleanup is at-most-once, and publishes the outcome.

---

## 4. Subsystem deep dives

**4.1 Backend core / registry / manager.** Four ABCs; registry stores dotted-path *strings* only (`registry.py:120`), so `import scrapy_extension` needs no extras; bundled descriptors win over plugins; duplicate third-party names drop **both**; registry misses list only bundled keys. `get_registry` is single-flight and returns a fresh dict copy. Acquire is single-flight per SHA-256 key with an epoch fence: construction happens **outside** `_registry_lock` because it can execute plugin code; a `clear_registry()` mid-construction invalidates the candidate, which is disconnected. Tokens: exactly one per successful acquire, `_users == len(_active_acquires)` always. Retirement is repairable/idempotent, with a `_Retry`-style backlog of failed releases capped at `MAX_PENDING_RELEASES=256` (`_manager.py:668`) drained by later acquires. *Gotchas*: recursive acquire is forbidden even from a constructor callback; `clear_registry` does **not** clear the release backlog **[verified]** (`:2434-2472` clears `_managers`, tokens, epoch, constructions, `_over_cap_warned` only); queue breaker proxies are rebuilt per call while set/storage proxies are cached; `backend_type` keeps the caller's spelling, so monitors see `BackendType.REDIS` but errors see `redis`.

**4.2 Data-store adapters (Redis/Mongo/ES/Memcached/DynamoDB).** Three hand-rolled generation state machines with one shape: build candidate privately → health probe → publish under the lifecycle lock → close outside it → re-raise a captured control exception. *Invariants*: publish after probe is irreversible; a failed write is an error, never a silent sentinel (Redis raises on a `False`/`None` `SET` reply); TTL validated by `base._validate_ttl`. *Gotchas*: ES **has no poison-record quarantine** — a corrupt `_source.item` raises on every pop and the doc is never selected away, stalling the queue permanently (Redis's Lua status 2 and Mongo's `_active_queue_filter` both self-heal); Mongo `queue_len` caps at 100 000; Memcached TTL > 30 days must be converted to an absolute epoch or the item expires at write; Memcached `is_connected` is local-only while the other four probe; DynamoDB serializes every operation under an RLock. None of the five implements `list_storage_keys`.

**4.3 Broker adapters (Kafka/RabbitMQ/RocketMQ/Pulsar/SQS).** `requires_ack=True`, `supports_concurrent_ack=True` on all five. Four use `GenerationLeaseGate`; **SQS hand-rolls** it. Kafka is the only watermark-committer (contiguous run, `kafka.py:2506`); RocketMQ has no nack (10 s invisible-duration floor); Pulsar runs a per-topic receive pump with a four-way identity fence; SQS `clear_queue` holds a 60 s purge barrier and refuses on the reactor thread. *Gotchas*: Kafka re-subscribing to a new topic wipes in-flight/watermark state (why fanout strategies are rejected for kafka/rocketmq at construction, `queue/strategies/_names.py:39`); RabbitMQ reuses `"connection changed during publish."` for ack/nack/queue_len/clear; RabbitMQ **does not declare `_push_is_durable`** even though its override can return a durable receipt **[verified]** (`base.py:208`, no assignment in `rabbitmq.py`).

**4.4 Queue + strategies + snapshots.** Envelope allowlists `_class` against 4 request types at push *and* pop; callbacks must be bound methods of this spider. Strategies: passthrough (default), delay, time-wheel, round-robin, throttle, priority (N physical buckets), work-stealing, ring-buffer. Snapshots: v7 manifest (`version:7`, generation, chunk count, sha256) with **chunks written first, manifest last**; any unreadable checkpoint sets `_snapshot_persistence_fenced`, cleared only by `reset_snapshot()`. *Gotchas*: a fresh `SnapshotRepository` is built per persist/restore so its lease layer is inert; `close()`'s `publication_failure` is declared and never assigned; ring-buffer `block` is rejected at config time for the bundled scheduler.

**4.5 Scheduler.** Five states (NEW→OPENING→OPEN→CLOSING→CLOSED), no reopen. Every caller-facing async call returns `(operation, bounded)`: `operation` is authoritative, `bounded` times out without cancelling. *Gotchas*: transient push failure **raises** `QueueError` rather than returning `False`, so Scrapy cannot emit `request_dropped`; a token-bearing duplicate deliberately falls through to push (replay over loss) **[verified]** (`:3158-3171`); `has_pending_requests` returns `True` on any depth error while `__len__` propagates.

**4.6 Dupefilter.** Three protocols coexist: Scrapy boolean, transactional reserve/commit, and handoff (`consume_reservation`/`settle_reservation`). Non-removable filters (bloom/cuckoo) get a capped retry-allowance ledger that *backpressures* rather than evicts. `DupeFilterLifecycleUnavailable` inherits both `QueueError` and `RuntimeError`. *Gotchas*: the default key is a template substituted only at `open(spider)` — a pre-open call raises `ValueError: Invalid set_name.`; `from_settings(..., owns_connection_manager=False)` still acquires a lease and then never releases it **[reported, reproduced by the risk analysis]**.

**4.7 Pipeline + storage strategies.** Best-effort storage with a 10-failure ceiling; batched strategy is at-least-once for exceptions, at-most-once for crashes; `emits_store_events` decides who emits `on_store`; TTL is applied at flush time for batched, extending the window. *Gotcha*: `_pending_close_error` is written and never read.

**4.8 Spider mixin.** Single-flight `setup_backend`, generation-tokened component construction, and a recursive `close_backend` whose rule is "release the shared manager only when every dependent acknowledged".

**4.9 Settings/validation/redaction.** Two planes exist: the pydantic `Settings` model (validated, redacted, but only `circuit_breaker_*` is read at runtime) and raw Scrapy keys (what components actually read). Fail-fast transport policy: remote + plaintext needs an exact `True` opt-in; loopback is literal-only (no DNS); `RedisSettings.masters` is a deliberate tombstone field.

**4.10 Exceptions/monitor/reactor utils.** 11 exception classes; every one except bare `BackendError` redacts. Monitor hooks are best-effort and isolated at each call site; `bounded_drain_wait` records control exceptions and re-raises them with a scrubbed traceback.

---

## 5. The ten backends

| Backend | Roles | Modes | Transport security | Notable semantics | Caveats |
|---|---|---|---|---|---|
| Redis | queue+set+storage | standalone, master_slave, sentinel, cluster | TLS verify required off-loopback w/ auth; plaintext-auth only for literal-loopback standalone | Lua atomic pop with 4 status codes; `{ns:queue:q}` hash tag keeps 3 keys in one slot; `_push_is_durable=True` | `ttl()` collapses -1/-2 to None; sentinel/data passwords never fall back; `retry(0)` means no replay (and no indeterminate type) |
| MongoDB | queue+set+storage | standalone, replica_set, sharded, atlas | TLS + directConnection pin | capability-domain marker doc per collection; poison records quarantined by filter | `queue_len`/`set_len` capped at 100 000 |
| Elasticsearch | queue+set+storage | standalone, cloud | credentials forbidden over http | second no-replay `mutation_client`; shard accounting validated | **no poison quarantine → permanent queue stall**; refresh-dominated pops |
| Memcached | storage only | standalone | no TLS; remote gated by `allow_remote_plaintext` | per-thread clients; `default_noreply=False` enforced | TTL > 30 d must become absolute epoch; no TTL introspection |
| DynamoDB | storage only | standalone, aws | `UNSIGNED` signing for permitted remote HTTP | per-row revision-fenced conditional delete; strongly consistent scan | full-operation RLock serializes throughput; partial clear is terminal |
| Kafka | queue | standalone, cluster, confluent | `validate_kafka_transport_security` | contiguous watermark commit; `enable_auto_commit` must be False | one subscribed topic per instance; `acks` ∈ {1,'all'} |
| RabbitMQ | queue | standalone, mirrored | remote requires TLS; guest forbidden off-loopback | per-generation durability classification | `prefetch_count` does not bound basic_get; `_delivery_lock` held across AMQP I/O |
| RocketMQ | queue | standalone, cluster, cloud | `validate_rocketmq_connection` | one topic per consumer generation; fenced daemon-thread shutdowns | `queue_len` NotImplementedError; nack floors at 10 s; no token `__repr__` |
| Pulsar | queue | standalone, cluster | `validate_pulsar_connection` | per-topic receive pump + consumer-retirement tombstone | `pop(timeout=0)` still starts a prefetch pump (up to 100 msgs); `queue_len` NotImplementedError |
| SQS | queue | standalone, aws | `validate_aws_endpoint(allow_remote_http=…)` | epoch-invalidated receipts on clear; purge + 60 s barrier | hand-rolled generation; 786 432-byte payload cap; `queue_len` includes in-flight |

---

## 6. Cross-cutting mechanisms

- **Connection manager / leases.** Process-global `OrderedDict` keyed `type:sha256(canonical settings)`, secrets hashed raw so rotation creates a *new* manager; two API generations coexist (`get_manager`/`close` vs `acquire_lease`/`release`), bridged by `_adopt_latest_legacy_lease`.
- **Circuit breaker.** Opt-in, default off; method-level dynamic proxies with `__abstractmethods__` cleared; HALF_OPEN admits one probe with a deadline; late results mutate only in their admission epoch; `ack`/`nack`/`pop_with_ack` are deliberately hot-path so ABC defaults cannot shadow MQ overrides.
- **Generation fences.** Two implementations: the shared `GenerationLeaseGate` (kafka, rabbitmq, rocketmq, pulsar) and five hand-rolled (redis, mongodb, elasticsearch, dynamodb, sqs). The five data-store adapters do **not** share the gate — a fix to one drain does not propagate.
- **Queue strategies.** 8 strategies; fan-out on kafka/rocketmq is a `ConfigurationError` naming `SCRAPY_QUEUE_STRATEGY`.
- **Dedupe filters.** `set` (default, cross-worker), `memory`/`bloom`/`cuckoo` (per-process, warn once per process, `strict=True` upgrades the warning to an error).
- **Storage strategies.** passthrough (default) vs batched (opt-in throughput-over-durability); the threshold is hardcoded at 100 and not exposed as a setting.
- **Settings/redaction.** Allow-list of 283 exact messages + one Redis pattern; a message survives only if the model class is *exactly* in `_TRUSTED_SETTINGS_CLASSES`.
- **Reactor/drain.** `(operation, bounded)` pairs; `reactor_is_running()` must gate every adapter call because timers do not fire on a stopped reactor.
- **Exceptions.** Rebuild, never re-raise; `sanitize_backend_error` preserves a `BackendError` subclass via `__new__` without running its `__init__`.

---

## 7. Contracts and invariants

| Invariant | Enforcement | Test status |
|---|---|---|
| Registry imports no backend module | `registry.py:120` | strong |
| Single-flight registry + same-thread re-entry raises | `registry.py:371-382` | strong |
| Duplicate third-party names drop both | `registry.py:275-283` | strong |
| One acquire token per call; never hand out a retired manager | `_manager.py:1221`, `:2586` | strong |
| Construction epoch-fenced; victim disconnect outside lock | `_manager.py:1155-1206` | strong |
| Retirement repairable/idempotent | `_manager.py:2301-2431` | strong |
| Durability proven by `_QueuePushReceipt is True` | `base.py:227`, `_manager.py:3005` | strong |
| TTL contract (`None` or positive non-bool int) | `base.py:51` | strong |
| Redaction: no raw value survives a boundary | `exceptions/_redaction.py` | strong |
| Fragment registry canonical (3 subsets, spelling pairs) | `exceptions/base.py:54-124` | strong |
| Settings message preservation is allow-list-only | `settings/_redacted.py:370-379` | strong |
| Exact-class trust (subclass = untrusted) | `settings/_redacted.py:382` | **none** |
| Snapshot manifest-last; unreadable checkpoint fences | `queue.py:2084`, `:2247` | strong |
| Poison ACKed, foreign envelope nacked | `queue.py:997-1090` | strong |
| Ack gate: one terminal transition per delivery | `scheduler.py:2343-2363` | strong |
| Transient push raises (never `request_dropped`) | `scheduler.py:3305-3311` | strong |
| Async pipeline close retryable | — | **none — it is not** |
| `clear_registry` clears the release backlog | — | **none — it does not** |
| Queue proxy identity stable | — | none (it is not) |
| Settings model bounds == runtime bounds | — | **none** |
| ES poison-record recovery | — | **none** |
| `_json_codec` compiles without warnings | — | **none** (it does not) |

---

## 8. Risks and complexity hotspots (ranked)

1. **Async pipeline close is not retryable** — **[verified by reading `pipeline.py:867-872` and `:1083-1089`]** A strategy-close failure clears `_close_owner_thread_id` but leaves `_closing=True`, so every later reactor-path `close_spider()` raises `"pipeline close is already in progress"`, `process_item` rejects forever, and the manager is never released. README and the runbook instruct the caller to retry. Sync path retries fine.
2. **Free-text `key=value` redaction leaks** — **[verified]** `exceptions/base.py:407-415` requires the fragment immediately before `=`/`:`, so `secret_key=…`, `aws_secret_access_key=…` and `{'password': 'x'}` survive `BackendConnectionError` text. Logged OPEN as R145-F4 in the repo ledger. Bounded to paths that pass driver text (plugin backends, direct construction).
3. **Four settings diagnostics are unreachable** — **[verified]** `ConfigurationError.__init__` runs the `scheme://` rewrite (`base.py:385-389`) *before* the allow-list exact match, killing exactly the entries whose URL is followed by a non-space character: ES `hosts=[]`, ES `verify_certs=False` over http, ES `ca_certs` over http, Pulsar `allow_insecure_connection`. The other 11 URL-bearing messages survive. One input claimed "all URL-bearing messages can never be delivered" — corrected.
4. **ES poison record permanently stalls a queue** — corrupt `_source.item` raises before the conditional delete, so the same document is re-found forever.
5. **Dupefilter lease leak** with `owns_connection_manager=False` plus a factory-acquired lease.
6. **Kafka topic switch invalidates outstanding tokens silently** (mitigated by the config-time fanout rejection only).
7. **`clear_registry` does not reset the failed-release backlog** **[verified]** — cross-test pollution of release-failure records.
8. **Any malformed `SCRAPY_*` env var breaks the breaker fallback** (`Settings()` scans the whole environment).
9. **Two configuration planes disagree** — 18 of 21 `Settings` fields are read by nothing at runtime; components use raw keys with independently written bounds.
10. **No distributed-crawl termination guard** — **[verified]** `grep` for `spider_idle`/`DontCloseSpider` in `src/`, `tests/`, `examples/` returns nothing (rc=1); Scrapy 2.19 closes a worker the moment `has_pending_requests()` is False, which `scheduler.py:3662` computes as a bare `len() > 0`. Worse, Pulsar/RocketMQ raise `NotImplementedError` from `queue_len`, so `has_pending_requests` is permanently **True** and those workers never self-terminate.

Suspected-only: Pulsar tombstone blocking a replacement subscription; SQS visibility < processing time causing duplicate delivery; MongoDB `queue_len` saturation misreading as backpressure.

---

## 9. Documentation drift (substantive only)

- `docs/07-reference/configuration.md:26` documents `SCRAPY_QUEUE_STRATEGY` default as **`immediate`** **[verified]**; the code default is `passthrough` and `immediate` is not a `QueueStrategyType` member — copying the table raises `ConfigurationError`.
- README + runbook instruct the caller to "retry close" — impossible on the reactor path (risk 1).
- README says Memcached operations are "serialized on one socket"; the code uses per-thread clients with an in-source comment saying transactions run concurrently (`memcached.py:281-291`).
- `docs/03-api/backend-interfaces.md:34` and `base.py:106` say `connect()` raises `ConnectionError`; `BackendConnectionError` is **not** a `ConnectionError` subclass **[verified by MRO]**.
- README/runbook promise `setting_name` triage, but the manager allowlist (`connectors/_constants.py:89-102`) collapses bundled field errors to `setting_name='configuration'`.
- README promises typo suggestions; `_SAFE_BACKEND_SETTING_HINTS` has exactly two entries.
- README's exception tree omits `BackendOperationTimeout` and the three `*OutcomeIndeterminateError` types.
- README cites `backends.base._validate_key_name` **[verified dead — moved to `core/types.py`]** and a `backends/connectors.py` path that is now a package.
- README/runbook say the SDK error "remains available as `__cause__`"; terminal boundaries rebuild and leave cause/context `None`.
- `docs/02-design/.../current-architecture.md:53` omits `round_robin` from the snapshot-persisting strategy list.
- `docs/07-reference/backend-matrix.md:21` lists only `standalone` for RocketMQ; the enum has three modes.
- Runbook says `max_message_size=0` is accepted; the field is `gt=0`.

---

## 10. Extension guide

**New backend.** Implement `Backend` + the capability ABCs in `backends/<name>.py`; add `settings/<name>.py` (subclass `RedactedBaseSettings`, own `env_prefix`, `extra='forbid'`); add a `_BUNDLED_DESCRIPTORS` row with the capability frozenset; add `BackendType` member; register in `__init__.py` `_OPTIONAL_IMPORTS`, `_BACKEND_EXTRAS`, `_OPTIONAL_DEP_MODULES` **and** the duplicate tables in `backends/__init__.py`; add a pyproject extra. Then add the model to `_TRUSTED_SETTINGS_CLASSES`, `_LAZY_EXPORTS`, `_SETTINGS_SUBMODULES`. Third-party: register entry point group `scrapy_extension.backends` → zero-arg callable returning a `BackendDescriptor` whose paths are **strings**. Never import the class at discovery time.

**New queue strategy.** Subclass `QueueStrategy` (`queue/strategies/base.py:205`) — `push`/`pop`/`queue_len`/`clear`, plus `_prepare_push` returning `_PreparedQueuePush` (use `_prepare_backend_push` for durable routes, `.local()` for process-local) and `pop_with_ack` via `_pop_backend_with_ack` if the backend requires ack. Override `bind` with `_bind_single_queue` if it holds in-process state, add `snapshot`/`restore` raising `QueueStrategyRestoreError` on rejection, add a `QueueStrategyType` member and a `build_queue_strategy` branch, and add a `constructor_setting` mapping entry in `scheduler.py:1000`.

**New dedupe filter.** Implement `MembershipFilter` (`add`/`__contains__`/`__len__`/`clear`; `remove` defaults to `NotImplementedError`, which routes to the retry-allowance ledger). Do not raise false negatives — Bloom and Cuckoo share the exact `_indices` generator between add and contains for this reason. Add a `DedupeStrategy` member and a `build_membership_filter` branch; add the name to `_PER_PROCESS_STRATEGIES` if it is not cross-worker.

---

## 11. Glossary

- **Generation** — one immutable publish of a live SDK handle graph plus its frozen settings snapshot; bumped on reconnect so a late result cannot mutate the replacement.
- **Lease** — one acquired reference to a pooled manager (or, in adapters, to a generation) that must be released exactly once.
- **Ack gate** — the scheduler's claim set making exactly one of `response_received`/`spider_error` perform the terminal broker transition.
- **Envelope** — the serialized `Request` (base64 body + `_class` allowlist + project/spider stamps + stripped meta).
- **Bound token** — `_BoundQueueAckToken`, a raw broker token pinned to the issuing backend object and physical queue.
- **Fence** — (a) an epoch/generation counter that invalidates stale work; (b) `_snapshot_persistence_fenced`, the flag that blocks snapshot writes until `reset_snapshot()`.
- **Receipt** — `_QueuePushReceipt`, the proof object carrying `worker_crash_durable`.
- **Volatile route** — a strategy that only writes process-local state, so a push cannot be treated as durable.
- **Bounded view / operation** — the timeout-visible Deferred vs the authoritative worker Deferred.
- **Tombstone** — a token-only delivery (ack it), a retired legacy snapshot key, or a `RedisSettings.masters` placeholder field.
- **Capability domain** — the queue/set/storage partition, enforced physically (Redis key prefixes, Mongo marker docs, distinct ES indices).

---

## 12. Verification notes

**Claims the adversarial pass corrected**

- "`commit_reservation` is the only writer of a dedupe marker" → there are **two** `self._filter.add` sites: `dupefilter.py:2095` (legacy `request_seen`, pre-push, compensated by `forget`) and `:2259` (transactional commit). The deferral holds only for the atomic protocol.
- "URL-bearing settings messages can never be delivered" → only **4 of 15** are killed; the regex requires a non-space character after `://`, so bare `pulsar://`, `https:// …` survive.
- "The async close guard is untested" → the guard **is** tested (`test_iteration5_deferred_ownership.py:383-396`); what is untested is retry **after** a strategy-close failure.
- "`GenerationLeaseGate` is used by Kafka and RabbitMQ only" → it is used by **four** (kafka, rabbitmq, rocketmq, pulsar); SQS hand-rolls a fifth variant.
- "Twisted threadpool default is 5/20" → the reactor pool is `ThreadPool(0, 10)`; 5/20 applies only to direct construction.
- "`_stats_safe` preserves the hook return value" → it discards it (harmless today; all hooks return `None`).

**Open questions worth resolving before modification**

1. Is the model/runtime split intentional, or should component factories re-point at `Settings`? Today tightening a model bound changes nothing at runtime.
2. Should `_safe_manager_connection_message` allow `"ConnectionManager was released while reconnecting"` (`_manager.py:1770`)? Today that cause is indistinguishable from a generic connect failure.
3. Should RabbitMQ declare `_push_is_durable`, or should the base docstring say the class flag is advisory for overriders?
4. Is `_json_codec.py` intentionally committed truncated at line 427 with an invalid escape on line 15? **[verified — the file ends mid-comment and `compile` warns]** It is recorded OPEN as R145-F12.
5. Should `clear_registry()` also reset `_pending_release_*`, given the autouse test fixture depends on it?
6. Does any consumer rely on the enum spelling (`BackendType.REDIS`) in monitor payloads, or can all monitor sites normalize to `redis`?
7. Should the queue proxy be cached like set/storage, or is per-call breaker bookkeeping intentional? No test asserts queue-proxy identity either way.
8. Should snapshot `gc()` be reachable at all, given no bundled backend implements `list_storage_keys` and each clean close mints a fresh `uuid4` generation of chunks that is never deleted (`snapshot.py:1131`)?
