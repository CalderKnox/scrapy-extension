# Operations Runbook

- **Status:** active
- **Owner:** scrapy-extension maintainers
- **Last reviewed:** 2026-12-26
- **Severity or scope:** production deployments of any bundled backend
- **Related:** [playbook](../04-playbooks/playbook.md), [migration guide](../06-guides/user-guides/migration-guide.md), [configuration reference](../07-reference/configuration.md)

**Protect queued work before restoring throughput.** Capture the broker’s
delivery records and check storage before replaying requests. A timed-out
write may have succeeded, and a downloader ACK can precede an item write.

## Decision at a glance

For an active incident, start with triage. For a planned change to a persistent
deployment, check [migration requirements](../06-guides/user-guides/migration-guide.md)
before replacing any worker.

| Situation | Start here | Supporting procedures |
|---|---|---|
| Active incident or stuck crawl | [Operator quickstart (five-minute triage)](#operator-quickstart-five-minute-triage) | [Recovery checks](#recovery-checks), [Diagnose a stuck crawl (page on last-pop age)](#diagnose-a-stuck-crawl-page-on-last-pop-age), [Diagnose a `ConfigurationError` at startup](#diagnose-a-configurationerror-at-startup) |
| New deployment, backend change, or rolling upgrade | [Deployment and maintenance preflight](#deployment-and-maintenance-preflight) | [Timeout ownership](#timeout-ownership), [migration guide](../06-guides/user-guides/migration-guide.md) |
| Choosing dedup, queue, or storage behavior | [Switch dedup strategy](#switch-dedup-strategy) | [Switch queue semantics](#switch-queue-semantics), [Switch storage strategy](#switch-storage-strategy), [Multi-backend coexistence](#multi-backend-coexistence) |
| Clearing data or rolling out names | [Safe clearing](#safe-clearing) | [Queue and dupefilter identity rollout](#queue-and-dupefilter-identity-rollout), [Redis namespace rollout](#redis-namespace-rollout), [Ack and durability matrix](#ack-and-durability-matrix) |
| Diagnosing queue depth, latency, or capacity | [Diagnose a stuck crawl (page on last-pop age)](#diagnose-a-stuck-crawl-page-on-last-pop-age) | [The depth-sampling knob](#the-depth-sampling-knob), [The memory-cap knobs](#the-memory-cap-knobs), [The operability-monitor knobs](#the-operability-monitor-knobs) |
| Handling malformed or secret-bearing payloads | [Poison payload handling](#poison-payload-handling) | [Secret-bearing payloads](#secret-bearing-payloads) |
| Cutting or verifying a release | [Cutting a release](#cutting-a-release) | [Verify an artifact's provenance](#verify-an-artifacts-provenance) |

## Operator quickstart (five-minute triage)

Use this sequence before changing settings or restarting workers. It keeps an
incident observable and avoids turning an ambiguous broker outcome into a
duplicate or loss:

1. Capture the deployment version, selected queue/dedup/storage backend types,
   strategy names, worker IDs, and the last 15 minutes of Scrapy stats/logs.
2. Check `queue/last_pop_epoch`, `errors/pop`, `scheduler/ack_error`, and
   `scheduler/nack_error` together. A stale last-pop age with a non-zero depth
   points to admission/connectivity; a fresh age with rising ack errors points
   to settlement, not an empty queue.
3. Check the broker's native consumer/group/lease view. Do not infer health
   from `queue/depth` when using Pulsar or RocketMQ (`queue_len()` is not
   available), and do not infer successful processing from a downloader ACK.
4. Freeze changes and quiesce producers before clear, namespace migration,
   snapshot garbage collection, or credential rotation. Record the exact
   namespace and logical queue names so a rollback cannot target a different
   deployment.
5. If an operation reports an outcome-indeterminate error, reconcile the
   backend record/domain identity first. Never blindly repeat a push, delete,
   or pop merely because the client did not receive a response.

The minimum incident bundle is safe to attach to a ticket: sanitized settings
names (not values), version, worker identity, stat names/values, exception
class and public message, broker-side correlation IDs, and timestamps. Do not
attach settings reprs, DSNs, request bodies, queue payloads, or raw tracebacks.

## Deployment and maintenance preflight

Run this checklist for a new environment, a backend change, or a rolling
upgrade:

- Confirm every worker has the same queue/dedup/storage backend selection,
  namespace, strategy generation, and serializer settings. Give each worker a
  stable `SCRAPY_QUEUE_WORKER_ID` when snapshots or work stealing are enabled.
- Set backend-native socket/RPC timeouts in addition to
  `SCRAPY_REACTOR_IO_TIMEOUT`; the latter cannot interrupt a blocking SDK call.
- Verify TLS hostname/CA validation and credential scope. For RabbitMQ and
  RocketMQ, remote plaintext is not an acceptable production configuration.
- Size broker visibility/invisibility/lease durations above the worst-case
  download-to-response time. ACK occurs at the downloader boundary, not after
  item-pipeline completion.
- For `batched` storage, size `SCRAPY_STORAGE_BUFFER_MAX_PENDING` for the
  crash-loss budget and ensure one lifecycle owner drains it during shutdown.
- Exercise one push/pop/settle and one storage store/retrieve against the
  selected backend before admitting production traffic. Keep the integration
  test's loopback allow-list explicit.
- Save a rollback point: package version, lockfile hash, settings diff, and a
  tested stop/drain command. Never mix v1 and v2 fan-out queue generations.

During maintenance, stop writers first, let admitted operations settle, then
disconnect workers and verify broker consumers are gone. A successful process
exit is not proof that snapshots, buffered storage, or broker tokens drained.

For Redis Sentinel deployments with TLS enabled, verify both the Sentinel
ports and the discovered Redis master accept TLS using the configured CA.
`ssl_certfile` and `ssl_keyfile` are an inseparable mTLS pair, and hostname
verification is enabled by default. The backend never downgrades Sentinel
discovery to plaintext when the Redis data-plane TLS flag is set.

## Recovery checks

- **Depth probe fails:** On a connection error, circuit breaker, or other
  `BackendError`, `next_request()` still attempts a pop, even if backpressure
  was paused. The pause flag stays unchanged. Check connectivity and broker
  backlog; unknown depth is not zero.
- **Synchronous pipeline close interrupted while waiting for stores:** New items remain
  blocked, and `open_spider()` is rejected. Let active stores and any item
  admissions accepted before close finish, then retry `close_spider()` on the
  same pipeline. Do not release its manager manually. A pipeline in the
  retry-only closing state accepts only another close attempt. An async close
  continues teardown even when spider resolution fails, and an unobservable
  async close-wait operation fails the fence so close state is released for
  retry rather than tearing down under a live construction.
- **Duplicate pipeline open:** `open_spider()` for the same already-open spider
  is idempotent; a different spider raises `RuntimeError`. A duplicate
  concurrent async open returns a settled Deferred without starting a second
  lifecycle attempt; a concurrent synchronous open while another open is still
  in progress is rejected, and `spider_opened` does not connect while close owns
  the manager. In synchronous mode a close waiting on an in-progress open
  receives the single teardown transaction; if that open fails, rollback keeps
  the opening fence until its close completes before waking the waiter.
- **Spider signal or orphan cleanup retry:** After a partial signal-registration
  failure, call `setup_backend()` again on the same spider; it reconnects only
  the missing handler while retaining the exact lease. Connecting exact signal
  leases disconnects a stale aggregate manager, and close disconnects both exact
  leases and any legacy aggregate manager. If orphan cleanup cannot
  attach an observer to a lease-release operation, it still proceeds to the
  manager candidate and retains the failed lease for retry; an immediate
  candidate success releases its captured lease. A factory cleanup attachment
  failure releases the construction reservation or keeps the unpublished
  scheduler candidate reachable for retry.
- **Provider Deferred rejects observers:** Lifecycle and replacement-settlement
  code retries one rejected observer registration. If both registrations fail,
  the public operation or close fails, or the source delivery is conservatively
  nacked for redelivery, and the settlement group retires without a second
  broker transition. A rejected fallback errback consumer on queue close or
  warm-up keeps the lifecycle retryable. Tracked settled workers whose
  completion observer was rejected are reclaimed on the next tracking call or
  close barrier; a paused operation remains retained until resumed. The close
  barrier also re-drains any authoritative settlement accepted during an
  off-reactor queue close before releasing the dupefilter or manager. A public
  timeout, timer-submission failure, cancellation, or other public-view failure
  (including a backend error) never erases an authoritative confirmed
  settlement; the claim and token are released only when the worker actually
  settles or fails.
- **DupeFilter forget racing clear:** A `forget()` arriving while `clear()` is in
  progress waits for the clear boundary instead of dropping its receipt. If
  clear fails, the delayed forget removes the retained marker; if clear
  succeeds, the old-generation forget is a stale no-op and cannot delete a
  marker in the new generation. An interrupted forget admission releases its
  settling receipt for retry, and an interrupted clear cleanup restores the
  `open` lifecycle so `clear()` can be retried. If a close is waiting behind a
  failed clear, the filter stays `closing` rather than reopening admission, and
  a retried close preserves its close request over a concurrent clear.
- **Invalid default queue identity:** Correct the spider name or retry
  `get_queue()` on the same spider with the intended literal queue name.
  Verify the destination before sending traffic.
- **RocketMQ receive pump teardown:** A pump that exits before disconnect joins
  it clears only its own captured stop event; a stale shutdown never clears a
  replacement generation's stop event. If thread start raised ambiguously, the
  pump remains owned so disconnect can still join it.
- **RocketMQ mutable settings or long pop timeout:** `connect()` revalidates
  `consumer_group`, `max_message_size`, and `invisible_duration` before
  constructing SDK clients and raises `ConfigurationError` naming the field;
  repair the settings and retry connect. Large finite `pop()` timeouts are
  sliced across receive-condition waits rather than overflowing the platform
  wait primitive.
- **Queue identity errors:** If `scheduler/queue/foreign_envelope` rises, check
  which workers share the physical queue. If `scheduler/queue/poison_dropped`
  rises, check the producer's [wire fields](#poison-payload-handling) before
  replaying any work. An explicit `null` is not an omitted field.
- **Unconfirmed snapshot cleanup:** Snapshot retirement treats a delete as
  complete only after one read-back confirms the key is absent, even when the
  driver reports a truthy delete result. An unreadable read-back or still-present
  key leaves the legacy checkpoint and tombstone fence authoritative and close
  retryable; repair storage and retry close rather than deleting keys manually.
  Oversized or truncated manifest-shaped values are fenced as invalid manifests
  (including a truncated `"schema` key). If startup could not read an eligible
  legacy checkpoint and no replacement state exists, close removes only the
  empty-state tombstone so the legacy value stays reachable; an unconfirmed
  tombstone delete or unavailable storage keeps close retryable without
  destructive strategy cleanup. A retried close reclaims an interrupted attempt
  and releases its waiters with that attempt's outcome; a same-thread reentrant
  close from inside a strategy cleanup hook fails without downgrading the outer
  cleanup result.
- **Ring buffer restore:** The recovery log runs after the buffer lock is
  released. Treat its count as items restored, not current depth; consumers
  may already have popped work.
- **Rejected queue input:** `push()` rejects dunder callback/errback names and
  invalid finite-non-boolean priority before I/O; `pop()` rejects non-finite,
  negative, boolean, or overflowing timeouts with static `ValueError` text.
  Serialized `_backend_ack_token` metadata is stripped on deserialization and
  only the backend-issued token is installed. Fix the request or caller rather
  than retrying the same value.
- **Memcached shutdown interruption:** New admission is fenced as soon as
  disconnect starts, but the generation snapshot and per-thread client map stay
  readable until admitted transactions (including an admitted `clear_storage`)
  drain. A control-flow interruption during that drain is re-raised after every
  distinct client closes; retry disconnect only if a provider error surfaced.
- **Manager retirement or release backlog interrupted:** `retry_pending_releases()` always releases its per-thread retry claim after an interrupted backlog snapshot, and a direct manager close interrupted while releasing the registry lock records the manager in the repair backlog. Call `retry_pending_releases()` to drain those repaired releases; `clear_registry()` also drains captured pending-release records and resets one-shot warnings. Retirement and reconnect release cached breaker-wrapped set/storage proxies under the same repair accounting.

## Timeout ownership

**Set the backend's socket or RPC timeout as well as the caller's wait
budget.** `SCRAPY_REACTOR_IO_TIMEOUT` cannot stop a synchronous Python thread
or cancel an SDK call already in progress.

| Where time is spent | Check first |
|---|---|
| One backend request | The driver's native timeout and retry settings. |
| Throttled pops | Check [the interval since the last delivery](#diagnose-throttled-pops) separately from the time spent waiting for another caller or the backend. |
| Work stealing | Compare the [total pop budget](#diagnose-work-stealing) with backend setup, the local probe and the per-peer wait limit. |
| Priority queue pops | Backend acquisition and the cost of [scanning each bucket](#diagnose-priority-queue-latency), even with `timeout=0`. |
| Delayed queue pops | The strategy's `timeout`, local release time and publication latency. See [Diagnose delayed requests](#diagnose-delayed-requests). |
| Repeated connection attempts | The [connection retry controls](#connection-retry-controls). Each backoff uses only the time left before one shared deadline, measured from the initial attempt. |
| Spider-mixin lifecycle waits | `SCRAPY_REACTOR_IO_TIMEOUT` when a crawler is attached; otherwise the 5-second default applies. |
| MongoDB pops | [Check the query and driver latency](#diagnose-mongodb-pops). A positive `timeout` does not wait for new work. |
| Redis polling | [Separate waiting for work from waiting for Redis](#diagnose-redis-pops). A short poll cannot cancel a socket operation. |
| RabbitMQ polling | [Check channel contention and the first get](#diagnose-rabbitmq-polls). Even `timeout=0` can wait behind a purge. |
| SQS receives and redelivery | [Distinguish receive waits from visibility leases](#diagnose-sqs-receives). A busy queue lookup or purge can exhaust a pop budget before a receive is sent. |
| Long Pulsar or RocketMQ receives | The `pop()` timeout. These backends split long finite condition waits to avoid platform `OverflowError`. |

**Treat `deadline-truncated` as a warning about expected backoff, not a latency
limit.** The manager warns once if half the sum of the configured backoff caps
exceeds the budget. This estimate excludes time in the driver.

With the defaults, the three retry sleeps have caps of 1, 2 and 4 seconds.
Before the deadline shortens any waits, their combined mean is 3.5 seconds.
Slow attempts also consume the 5-second budget, so later retries can be
skipped even without a warning. Check the actual attempt count in the
connection error before increasing the budget or reducing the retry count or
base delay.

Lifecycle drains that wait on a condition record a process-control exception
(`KeyboardInterrupt`/`SystemExit`/`GeneratorExit`), continue draining admitted
work, and re-raise the first recorded exception with a scrubbed library
traceback once the drain completes. If the drain deadline expires while a
signal is pending, the signal still wins and carries a static note that the
deadline expired; ordinary exceptions propagate unchanged instead of being
misreported as a backend timeout.

### Diagnose Redis pops

**Check the result before issuing another pop.** A confirmed `None` allows
another probe. A lost reply does not tell you whether Redis removed an item.

| Direct backend result | What to do |
|---|---|
| Bytes, including `b""` | Process the item. It is already off the queue, even if the deadline passed or shutdown began during the command. There is no acknowledgement token. |
| `None` (or `(None, None)`) | No item was available at the last probe. Continue normal polling. Check the namespace if another worker sees a backlog. |
| `QueueError` reports the orphan cleanup limit | The script removed 16 stale entries and stopped before inspecting the next member. Check the queue keys as described below. Do not mark the queue drained. |
| `QueueError` reports disconnect while waiting | Let [teardown finish](#redis-reconnect-and-shutdown-boundary). Start a new operation only if the worker should still be running. |
| Lost or malformed response | Stop automatic retries. Reconcile request identities with application state. A second pop cannot recover a lost payload and may consume another item. |

**If cleanup hits the limit**, pause writers and consumers and take a backup.
Compare the sorted-set members with the corresponding fields in the payload
hash. Check for an incomplete restore or migration: the [three queue keys](../06-guides/user-guides/migration-guide.md#redis-physical-key-layout)
belong together. Recover missing work from a consistent backup or the source
of record before resuming. Do not clear the queue to remove the error.

**If polling is slow**, check `SCRAPY_REDIS_SOCKET_CONNECT_TIMEOUT` and
`SCRAPY_REDIS_SOCKET_TIMEOUT` separately. `timeout=0` still makes one
synchronous Lua probe. A positive timeout includes lazy setup and earlier
probes. If they use 80 ms of a 100 ms budget, the next wait gets at most
20 ms. Each wait is capped at 50 ms and followed by a probe unless the
client is retiring. The deadline does not cancel an in-flight command.

### Diagnose MongoDB pops

**Inspect the queue before clearing it.** `queue_len()` counts eligible work,
not every document in `SCRAPY_MONGO_QUEUE_COLLECTION`. An empty pop can leave
records for inspection. `clear_queue()` deletes even those records if their
`queue_name` is the exact string you supply.

| Symptom | What to check |
|---|---|
| `None` but documents remain | Check the database, collection and exact queue name. `jobs` and `Jobs` are separate. Other queues and the collection ownership marker are not work for this queue. |
| A record never pops | Check the four fields below. An array can match an ordinary MongoDB equality or type query even though it is not a valid queue field. |
| Slow pop even at `timeout=0` | Check driver latency and the query plan. The backend does not wait for new arrivals. If the collection uses a custom collation, verify that the queue index supports `simple` string comparisons. |
| Depth stays at 100,000 | The count is capped. Check delivery rates before concluding consumers have stalled. |
| `QueueError` after a lost reply | The server may already have removed an item. Reconcile request IDs with application state before retrying. A second pop may take different work. |
| Older consumers failed on UUID-tagged binary data | Pause consumers that use `uuidRepresentation=standard` or a legacy UUID mode. [Upgrade them together](../06-guides/user-guides/migration-guide.md#mongodb-rollout) before resuming. |

**If an earlier pop failed during UUID decoding**, compare producer records
with completed work before replaying anything. MongoDB may have deleted the
item before the client rejected the decoded UUID. Restore only missing work
from a trusted source. A failed `retrieve()` does not consume the stored value;
retry the read after upgrading if the value has not expired.

**To investigate skipped records**, pause producers and consumers and take a
backup before making repairs. Inspect field types without exporting payloads:

- `queue_name` must be a single string matching the requested name exactly.
- `item` must be BSON binary data, including zero-length data.
- `priority` must be one finite BSON number. The backend stores the negative
  of the caller's priority.
- `created_at` must be a BSON date in Python's UTC year range (1–9999).

If ownership is unclear, especially for an array of names, identify the
producer before restoring work from a trusted source. A queue clear will not
remove an array-valued name. Keep the collection's ownership marker intact.

### Diagnose RabbitMQ polls

**Separate the first probe from retries.** Both `pop()` and `pop_with_ack()`
make one synchronous `basic_get` on an available connection. `timeout=0`
skips waiting for new work, not waiting for the channel or the broker reply.

| Symptom | What to do |
|---|---|
| A zero-timeout pop is slow | Check for a [purge](#clear-a-rabbitmq-queue), another operation on the same channel, or a slow queue declaration. Raising the pop timeout will not speed up the first probe. |
| A timed poll stops after one empty get | Check how much time setup and the first get took. Reacquiring the channel for a retry uses the same budget. An empty result does not establish that the queue is drained. |
| `QueueError` reports a connection change | Retry the **pop** through the normal queue loop. Do not repeat a tokenless ack or nack: the new channel can reuse the old tag for different work. |

For example, if setup and the first get take 65 ms of a 100 ms budget and
reacquiring the channel takes another 20 ms, the next event wait gets at most
15 ms, not a fresh 50 ms. Each event wait is capped at 50 ms and followed by
one probe. Keep any delivery from that probe even if the deadline has passed.

### Diagnose SQS receives

**An empty pop means no delivery, not necessarily an empty queue.** Check
whether the backend could reach `ReceiveMessage` before changing settings.

| Symptom | Check first |
|---|---|
| Empty result without a receive | Another caller may be resolving the queue URL, or a [clear](#clear-an-sqs-queue) may be pending. `timeout=0` skips either wait. A timed call returns empty if it cannot enter in time. Neither case creates a receipt. |
| Receive lasts longer than requested | A positive remainder rounds **up** to whole seconds, capped at 20. Check native SDK timeouts and retries separately. Even a short poll can perform network I/O. |
| Work reappears during a download | Set `SCRAPY_SQS_VISIBILITY_TIMEOUT` above the slowest expected pop-to-response time. This lease starts on delivery and is not renewed automatically. |

For example, if queue lookup and ownership verification take 2.25 seconds
of a 3-second `pop()` or `pop_with_ack()`, SQS gets `WaitTimeSeconds=1`.
If setup uses all 3 seconds and the queue is available, the backend still
tries once with `WaitTimeSeconds=0`. Neither path changes `VisibilityTimeout`.

## Operate Pulsar receive pumps

Pulsar polling owns one background receive pump and a buffer of at most 100
unreturned deliveries per active topic. A first zero-time poll only starts the
pump; continued empty results while the worker is subscribing are expected.
Use broker consumer/subscription metrics together with application poll and
settlement metrics rather than treating that first result as broker emptiness.

On a receive or subscription failure, one poll reports the failure and a later
poll recycles the pump. A poll already waiting on that terminal pump observes
the same failure rather than a false empty queue. Exclusive and Failover
consumers deliberately delay the replacement subscribe until the failed
consumer close exits. If the SDK close blocks, teardown returns after its
bounded wait and logs
`Pulsar SDK handle close did not finish within the shutdown timeout.` (once per
teardown); the daemon retirement and its per-topic replacement fence remain
active across disconnect and reconnect. Do not repeatedly restart workers to
bypass that fence. Diagnose the broker/client close, then verify the old
consumer disappears and normal polling creates exactly one replacement.

Disconnect (and failed-connect rollback) fences the old client generation, waits
admitted SDK leases, claims any pending consumer-close retirement (including a
terminal failed pump already detached from the pump map), and waits for those
consumer closes before closing the client. When a stuck consumer close outlives
the bounded teardown wait, client close is deferred until that retirement exits
so the driver never closes beneath an active consumer close. A stale
failed-connect rollback closes only its private candidate or the client its own
generation still owns, never a replacement generation's client, and a stale
waiter woken from a retired pump cannot remove a replacement pump. It also
bounds receive-worker joins
and discards unreturned local records without acknowledging them. Expect those
records to be redelivered.
Retiring a pump clears its legacy tokenless delivery slot, while an in-flight
legacy settlement clears only its own slot and never a replacement generation's.
Large finite `pop()` timeouts are sliced across condition waits so platform wait
limits cannot overflow, and a consumer retirement started through a low-level
fallback thread owns its close so pump shutdown does not close it a second time.
Before planned maintenance, pause producers, allow in-flight requests to settle,
disconnect workers, and confirm broker consumers have closed before declaring
the drain complete.

## Switch dedup strategy

Select a `MembershipFilter` via `SCRAPY_DEDUP_STRATEGY` — no code change
required.

| Strategy | When to use | Setting knobs |
|---|---|---|
| `set` (default) | Exact cross-worker stored membership; crash-safe at-least-once enqueue. | — |
| `memory` | Single-worker, in-process, optional LRU cap. | `SCRAPY_DEDUP_MEMORY_MAXSIZE` (default 1,000,000) |
| `bloom` | Single-worker, large cardinality, tolerates false positives. Never false-negatives. | `SCRAPY_DEDUP_BLOOM_CAPACITY`, `SCRAPY_DEDUP_BLOOM_ERROR_RATE` |
| `cuckoo` | Single-worker, large cardinality, tolerates false positives; whole-filter clear only. Never false-negatives. | `SCRAPY_DEDUP_CUCKOO_CAPACITY`, `SCRAPY_DEDUP_CUCKOO_ERROR_RATE` |

If item-level removal is required, choose the exact `memory` or `set` strategy.
Cuckoo supports only `clear()` for a whole-filter reset.

```python
# settings.py
SCRAPY_DEDUP_STRATEGY = "cuckoo"
SCRAPY_DEDUP_CUCKOO_CAPACITY = 10_000_000
SCRAPY_DEDUP_CUCKOO_ERROR_RATE = 0.001
```

**Caveat (see [Guarantees](../../README.md#guarantees)):** `memory`, `bloom`,
and `cuckoo` are per-process. For exact cross-worker stored membership, use
`set`. The bundled scheduler deliberately uses membership read → durable queue
push → marker publication; two workers racing on a fresh fingerprint may both
enqueue, but a failed/crashed push cannot strand a marker with no queue copy.

When Cuckoo hits capacity it raises `FilterFull`, which `BackendDupeFilter`
catches, warn-once's, and degrades to passthrough for that fingerprint; the
`dupefilter/filter_full` stat increments on each occurrence.

## Switch queue semantics

Select a `QueueStrategy` via `SCRAPY_QUEUE_STRATEGY` — no code change
required.

| Strategy | When to use | Setting knobs |
|---|---|---|
| `passthrough` (default) | Backend queue semantics unchanged; distributed-exact. | — |
| `delay` | Per-request polite delay (e.g. rate-limit per domain). In-process; lost on crash. | `SCRAPY_QUEUE_DELAY_DEFAULT` |
| `composite` | Combine local delays, rate limits, source fairness and per-source order. | `SCRAPY_QUEUE_COMPOSITE_GROUP`, `SCRAPY_QUEUE_COMPOSITE_ORDER`, `SCRAPY_QUEUE_COMPOSITE_WEIGHTS`, `SCRAPY_QUEUE_COMPOSITE_AGING_SECONDS` |
| `round_robin` | Fair dispatch across `request.meta['source']`; no starvation. In-process. | — |
| `throttle` | Space successful deliveries on one strategy instance. [Check the scope](#diagnose-throttled-pops) before adding workers. | `SCRAPY_QUEUE_THROTTLE_MIN_INTERVAL` |
| `priority` | Strategy-layer priority buckets for backends without native priority. Not supported with Kafka or RocketMQ. | `SCRAPY_QUEUE_PRIORITY_LEVELS` |
| `time_wheel` | Hashed timing wheel for many short delays. In-process. | `SCRAPY_QUEUE_DELAY_DEFAULT`, `SCRAPY_QUEUE_TIME_WHEEL_SIZE`, `SCRAPY_QUEUE_TIME_WHEEL_TICKS_PER_SECOND` |
| `work_stealing` | Own queue first, then peer queues when idle. Not supported with Kafka or RocketMQ. | `SCRAPY_QUEUE_WORKER_ID`, `SCRAPY_QUEUE_PEER_IDS`, `SCRAPY_QUEUE_STEAL_TIMEOUT` |
| `ring_buffer` | Bounded circular buffer with explicit overflow behavior. | `SCRAPY_QUEUE_RING_BUFFER_CAPACITY`, `SCRAPY_QUEUE_RING_BUFFER_FULL_POLICY` |

```python
# settings.py
SCRAPY_QUEUE_STRATEGY = "delay"
SCRAPY_QUEUE_DELAY_DEFAULT = 2.0  # seconds
```

For [composite scheduling](../../README.md#composable-local-scheduling), check
`meta["source"]` first if shares look uneven. Missing sources share `default`.
Compare counts while all sources have ready work. When depth is positive but
pops return empty, check release delays and the shared interval. The held-depth
limit warns once; use backpressure to control total memory.

Keep the snapshot owner, group, weights, ordering, aging interval, default delay
and throttle interval stable across restarts. Clean-close snapshots preserve
remaining waits, accrued ready age and the next source turn. Downtime pauses
these clocks. Drain before changing policies: incompatible snapshots cannot
be restored. A hard crash can lose every pending request on this worker.

**Check where requests live before switching strategies.** `delay`,
`composite`, `round_robin`, `throttle`, `time_wheel`, and `ring_buffer`
keep scheduling or buffering state in-process. `priority` stores its bucket state
backend-side; `work_stealing` stores payloads backend-side but keeps a local
fairness cursor. Treat the in-process strategies as performance/fairness tools
rather than durable scheduling logs; `priority` and `work_stealing` still require
their documented topology/name limits.

When a strategy accepts only into process-local state, the bundled duplicate
filter records a lifecycle-local shadow instead of a persistent marker. The
shadow is capped at 65,536 fingerprints; oldest-first eviction can increase
safe replay but cannot hide lost work after a crash. A replacement that still
owns a broker ACK token is rejected before volatile strategy mutation.

A custom `QueueStrategy` is volatile by default. The legacy
`is_push_durable(*, delay, source)` hook is no longer permission to publish a
persistent marker: a claim made before serialization cannot prove which route
or backend generation actually accepted the item. Older and claim-only
strategies remain usable for ordinary requests with the local-shadow behavior;
source-token transfers fail closed before local mutation. Use a bundled
backend-delegating strategy when the transfer must acknowledge a broker source.

The bundled path freezes the strategy route before serialization and executes
one operation-bound backend push. Unknown/third-party backends default to a
volatile receipt. RabbitMQ is durable only when the connected generation has a
durable, non-auto-delete, non-exclusive queue and persistent delivery mode 2;
publisher confirmation alone is not sufficient. A rejected durability policy
does not count as a circuit-breaker failure and leaves the source token and
routing metadata available for replay.

`priority` and `work_stealing` create multiple physical queues. Their factories
raise `ConfigurationError` with Kafka and RocketMQ because those backends use a
single consumer that cannot isolate a pop to the requested strategy topic.
`composite`, `round_robin` and `ring_buffer` are fully local: pairing them with an MQ backend
intentionally bypasses broker durability. Other bundled backend-delegating
strategies preserve per-message ack tokens.

Fan-out destinations use versioned `v2` names derived from the complete
strategy namespace, logical queue, and bucket/worker identity. This prevents a
priority or work-stealing destination from aliasing a literal `passthrough`
queue such as `jobs:p0`. Old colon-delimited destinations are not dual-read.
For a one-time migration, stop writers, drain with an explicit
`name_generation="legacy_v1"` strategy (or the previous release), stop the
legacy drainers, and then switch all workers to v2. Never mix generations.

`ring_buffer` with `full_policy=drop_oldest` is intentionally lossy. The
overwritten request remains suppressed by the lifecycle-local dedup shadow
until the 65,536-entry shadow evicts it or the queue lifecycle ends. Choose
`reject` or a durable strategy if eviction must leave the request retryable.
`full_policy="block"` is rejected by `BackendScheduler`; direct pushes on the
reactor thread degrade to rejection, while worker threads retain true blocking
semantics.

### Diagnose throttled pops

**Count strategy instances, not processes.** With a two-second minimum
interval, one instance can deliver at most once every two seconds. Two
instances in the same process can each deliver immediately, even if they
share a backend. Use a shared limiter upstream for a deployment-wide cap.

| Symptom | What to check |
|---|---|
| The queue has work but a pop returns empty | `SCRAPY_QUEUE_THROTTLE_MIN_INTERVAL` starts when a delivery completes. During the interval, the strategy returns empty rather than sleeping. Zero disables throttling. |
| A different queue appears throttled | `pop` and `pop_with_ack` share one delivery history across all names served by the instance. A token without a payload counts as a delivery; an empty poll does not. |
| The backend gets less time than requested | With throttling enabled, waiting for another caller and acquiring the backend consume the same timeout. An eligible caller that holds the gate can still probe once with no wait. A zero-timeout caller skips a busy gate. |

### Diagnose work stealing

**An empty pop does not mean every peer was empty.** Check how much time
remains after acquiring the backend and probing the local queue. With a
one-second timeout, 750 ms of setup leaves at most 250 ms for all remaining
waits, including contention with another thread scanning the same peers.

| Observation | What happens next |
|---|---|
| One empty peer consumes the entire 20 ms budget | The next scan starts at the first unprobed peer. `SCRAPY_QUEUE_STEAL_TIMEOUT` (default 50 ms) limits each peer wait, not the total. |
| The peer scan finds nothing and time remains | The worker spends at most the remainder waiting on its own queue. An empty wait triggers one more local and peer scan without waiting, even if the driver returned early. |
| Another thread holds the peer lock | Both a `timeout=0` call and the final rescan check the local queue but skip the entire peer scan rather than waiting for the lock. |
| A peer delivers work | The next scan starts after that peer, including on a rescan. `pop_with_ack` keeps the token bound to the issuing backend and physical queue, even for a token-only delivery. |

### Diagnose priority queue latency

**Measure the first scan before raising the timeout.** An empty scan makes
one backend probe per configured bucket (`SCRAPY_QUEUE_PRIORITY_LEVELS`).
Even a zero-wait probe takes a round trip. With `timeout=2.5`, two 750 ms probes leave
at most one second to wait on the highest-priority bucket (`p0`).

| Symptom | What to check |
|---|---|
| A pop takes longer than its timeout | Check [driver timeouts](#timeout-ownership) and backend acquisition. `pop` and `pop_with_ack` finish the first scan even if the budget expires, so a slow probe cannot hide a ready request in a later bucket. |
| The worker never blocks | If acquisition and the first scan use up the timeout, the worker skips the wait. `timeout=0` always means one scan. |
| Work arrives in a lower bucket during the wait | Only `p0` can wake that wait. An empty wait triggers one more scan from `p0` without waiting. A payload or an acknowledgement token ends the scan. |

**Drain before reducing the bucket count.** Stop producers and drain with the
old configuration first. Workers configured for fewer levels never visit the
removed buckets. Keep producers and consumers on the same count: priority
zero maps to index `levels // 2`, so changing the count can move the middle
bucket. With three levels, integer priorities `1`, `0` and `-1` map to `p0`,
`p1` and `p2`. Larger magnitudes stay at the ends. Direct strategy callers
can also pass fractions: ties round toward the lower priority, so `0.5`
goes to `p1` and `-0.5` goes to `p2`.

### Diagnose delayed requests

**Check when the request becomes eligible, then when its worker polls.**
Neither `delay` nor `time_wheel` publishes held requests in the background.
Once published, another consumer of the live queue can claim the request.

| Where the request is held | Earliest eligible time |
|---|---|
| `delay`, or a `time_wheel` delay longer than one rotation | The request's deadline, without tick rounding. |
| `time_wheel` slot | The first tick at or after the deadline. One rotation lasts `wheel_size / ticks_per_second` seconds. |

At 100 ticks per second, a deadline of 0.29 seconds falls on tick 29. A
slightly later deadline waits for tick 30. At one tick per second, a request
due at 4.25 waits until 5, even if the worker scans every slot at 4.5 while
catching up.

**If the pop itself runs long, measure publication separately.** The strategy's
`pop` and `pop_with_ack` share a single budget per call. With `timeout=0.1`,
75 ms spent acquiring the local lock and publishing ready requests leaves at
most 25 ms of requested backend wait. A synchronous publish can run longer
than the budget; check the [backend timeout](#timeout-ownership) in that case.

- With `timeout=0`, the worker publishes due requests and checks the live
  queue once without requesting a wait.
- If work becomes eligible by the deadline during publication or an empty
  wait, the worker can still publish it and make one final zero-wait check.
  A returned acknowledgement token ends polling even without a payload.

For `delay`, watch `queue/delay_depth` on push, drain and restore. Clear and
close reset it when they discard held items. Monitor failures do not change
queue state. For `time_wheel`, a drain scans slots linearly and recomputes
each touched slot's minimum deadline once per batch, even on failure.

### Snapshot ownership

**If a snapshot fails, preserve the last committed manifest.** Check the
failure before retrying close:

| Symptom | What to check first |
|---|---|
| Logical key exceeds the backend limit | Count the [full key](../06-guides/user-guides/migration-guide.md#check-storage-and-identity), including the prefix and length fields. Changing chunk size won't help. Stop workers and account for existing state before changing identity. |
| Mutable or noncontiguous storage reply | Have the plugin return immutable `bytes`. A read-only view over a `bytearray` still aliases mutable data. |
| Persistence fenced after startup | Verify the stored checkpoint and the in-memory replacement separately. Restoring connectivity alone does not lift the fence. |

#### Configure each worker

`delay`, `composite`, `round_robin`, `time_wheel`, and `ring_buffer` snapshot local state on
a clean close. The checkpoint is a teardown transaction gate: failure is
surfaced and a later close retries while strategy state and managers remain live.
A Redis, MongoDB, or Elasticsearch queue
uses its own storage capability. For Kafka, RabbitMQ, RocketMQ, Pulsar, or SQS,
configure `SCRAPY_STORAGE_BACKEND_TYPE` and its storage settings; the scheduler
acquires that storage component specifically for strategy snapshots, even when
the item pipeline is disabled. A legacy queue-only global configuration without
a storage component can still start, but closing nonempty state fails rather
than silently discarding it. `BackendQueue.close(lossy=True)` (or
`BackendScheduler.abort(reason)`) is the explicit operator-selected discard path.

For multiple workers running the same spider, set a stable unique identity:

```python
SCRAPY_QUEUE_WORKER_ID = "worker-a"
# Optional explicit override; otherwise WORKER_ID is used.
SCRAPY_QUEUE_SNAPSHOT_OWNER = "worker-a"
```

An owner selects a length-prefixed v2 storage key and prevents workers from
overwriting one another. Without an owner, the v3 spider+queue key is still
injective, while only the explicitly documented unscoped raw legacy key is
considered for migration. A restored checkpoint remains stored until the next
clean close publishes the current state or a clean checkpoint.

#### Recover without overwriting held work

During a legacy-to-v7 empty migration, a separate tombstone is written
before the empty manifest and retained until legacy cleanup completes, so a
stale legacy value is never replayed. Legacy cleanup is delete-confirmed: every
delete is verified by one read-back confirming the key is absent, even when the
driver reports a truthy delete; an unconfirmed deletion (or unreadable read-back)
keeps the tombstone/legacy fence and leaves close retryable instead of reporting
successful retirement. A crash
after restore can therefore replay already-processed entries,
but cannot lose the only copy of entries not yet processed. Hard crashes can
still lose changes since the last clean checkpoint. If a current-format
manifest or chunk cannot be read, persistence is fenced rather than replacing
the authoritative checkpoint with a clean-start snapshot. Oversized or truncated
manifest-shaped values are also fenced as invalid manifests rather than
restored as legacy raw state. If startup could not read an eligible legacy
checkpoint and no replacement state exists, close removes only the empty-state
tombstone so the legacy value stays reachable; an unconfirmed tombstone delete
or unavailable storage keeps close retryable without strategy cleanup.

Retry ordinary write or cleanup failures after repairing storage. If startup
fenced persistence, a retry alone cannot authorize replacement. Call
`BackendQueue.reset_snapshot()` only after confirming that the in-memory
state should replace the unreadable checkpoint on the next close. Use the
lossy abort path only when discarding held state is acceptable.
`BackendSpiderMixin.close_backend()`
uses the same retryable ownership rule: it retains a failed component, snapshot
lease, or manager and raises the failure; call `close_backend()` again after the
provider is healthy. The mixin itself does not add a lossy abort API.

#### Verify which generation committed

Snapshots use a v7 manifest-last repository. Each generation is written as
immutable chunks (256 KiB by default) under bounded
`queue:snapshot-chunk:v2:<logical-sha256>:<generation>:<index>` keys. Chunk keys
must use the canonical 32-hex generation and a decimal index without leading
zeroes. The checksum/length/schema manifest is then stored at the logical
snapshot key as the commit point. A chunk failure cannot replace the logical
manifest. A manifest write confirmed not to have taken effect leaves the
previous manifest authoritative; an effect-then-error response is verified by
one exact readback when possible, but an unavailable readback remains ambiguous
and a later successful retry establishes the authority callers should rely on.
Its strict `state` discriminator separates an authoritative clean checkpoint
(`none`) from a present bytes payload (`bytes`), including `b""`; only the
clean checkpoint skips strategy restore. Legacy v6 manifests retain that
distinction, v5/v4 keep their old zero-length-is-clean meaning, and raw
payloads at v3/v2 keys and the safely attributable pre-v3 raw key remain
readable. Manifest-marker classification handles leading whitespace and
escaped strings; oversized schema-only objects are rejected as invalid
manifests rather than restored. The next successful close rewrites an old
format as v7.

#### Inspect orphan chunks

**No bundled backend currently implements bounded `list_storage_keys()`.**
Without that capability, collection can report maintenance unavailable. Never
clear a namespace or guess keys to work around it.

1. Stop every writer sharing the storage namespace and verify the current
   manifest. The repository's local lease cannot stop another process.
2. With a plugin that supports bounded listing, call
   `SnapshotRepository.gc(..., quiescent=True)`. The flag confirms that you
   stopped writers. Collection skips the current generation, malformed entries
   and legacy v6/v5/v4 chunk namespaces.
3. Check deletion results. The repository reads each key back once, even
   after a truthy delete reply. A remaining value means deletion was not
   confirmed; a failed read makes the outcome indeterminate. Neither counts
   as a deletion. A `False` reply confirmed as already absent also adds zero.

#### Size checkpoints for restore

The logical cap is **128 MiB** by default and is enforced symmetrically before
any write and before restore allocation. Configure
`SCRAPY_QUEUE_SNAPSHOT_MAX_BYTES` and `SCRAPY_QUEUE_SNAPSHOT_CHUNK_BYTES`; the
chunk value must not exceed the logical cap or the universal backend-safe
**256 KiB** ceiling. Every chunk length and the assembled SHA-256 digest are
validated before strategy restore. Size the logical cap for
the worst expected held state (a completely full default delay heap can exceed
128 MiB), rather than relying on a checkpoint that the next process cannot read.

## Switch storage strategy

Select a `StorageStrategy` via `SCRAPY_STORAGE_STRATEGY` — no code change
required. Names are case-sensitive: use lowercase `passthrough` or `batched`.

| Strategy | When to use | Durability boundary |
|---|---|---|
| `passthrough` (default) | Item loss is unacceptable; backend round trips are acceptable. | Each item is written directly to the selected `StorageBackend`. |
| `batched` | Higher throughput is more important than immediate persistence. | Backend-bound items sit in a global FIFO until the threshold, configured age, or spider close triggers a flush. Each item drains through the exact backend supplied with it; hard crash before or during flush loses buffered or in-flight work, while an ordinary store exception re-enqueues the backend-bound failing item and unwritten tail. Accepted work is bounded across the buffer and in-flight flush snapshot. One strategy has one lifecycle owner; a distinct second pipeline attachment is rejected. |

```python
# settings.py
SCRAPY_STORAGE_STRATEGY = "batched"
# Default is 2 × the fixed 100-item batch threshold, i.e. 200; no setting
# exposes the threshold. Must be an integer no smaller than 100.
SCRAPY_STORAGE_BUFFER_MAX_PENDING = 200
# Optional positive seconds; None (the default) disables age-based flushing.
SCRAPY_STORAGE_BUFFER_MAX_AGE_S = 60.0
```

A threshold-triggered flush runs in the caller that accepts the threshold item.
At the strategy API its backend exception is raised from that `store()` call;
when invoked through `BackendPipeline.process_item`, an ordinary strategy
exception is instead counted as `pipeline/storage_errors` and monitor
`errors/store`, then the item is returned. The pipeline raises `BackendError`
only after consecutive failures exceed `SCRAPY_PIPELINE_MAX_STORAGE_ERRORS`
(default `10`, so the eleventh consecutive failure); it resets the count after
a successful strategy call. An age-triggered flush runs in a daemon thread: it
re-enqueues its failing item and tail, preserves the oldest timestamp of any
concurrent buffer entries so the age bound is not extended, increments the
monitor's `errors/store` counter, logs the failure, and retries on the next age
interval rather than raising into a pipeline call. A failing monitor hook is
isolated even on recovery, where the post-recovery buffer depth is still
published. Direct explicit `flush()` and `close()` calls are
synchronous: ordinary storage errors propagate after the unwritten tail is
restored. `flush()` also raises `StorageError` when its bounded drain-lock wait
expires; a normal return therefore never means that a contending flush was
silently skipped. A hard process crash is different from an exception: it can
still lose both the buffer and a detached in-flight snapshot.

The same default is used by `settings/base.py`, `BackendPipeline.from_settings`,
and direct `BackendPipeline` construction. Set the setting or constructor
argument explicitly to `None` only to opt into best-effort loss (swallow and
count storage errors); an unset setting never selects that mode.

Each `BatchedStorageStrategy` has one lifecycle owner. Attaching the same
pipeline owner again is idempotent; attaching a distinct second pipeline raises
before it can share the buffer, age flusher, or close boundary.

Treat every failed batched close as an incomplete shutdown. The pipeline fences
that lifecycle in a retry-only closing state: it rejects `process_item()` and
`open_spider()`, retains manager ownership, and accepts only another
`close_spider()` attempt. Items admitted before close are allowed to finish
their ordered stores, and close waits for active stores and pending async item
admissions before releasing the manager. Retry close until it returns normally;
do not discard the pipeline or release its manager manually, because the
buffered tail still belongs to that exact backend generation. A manager-release
exception after a successful drain is different: release outcome is ambiguous
and the pipeline is terminal, so do not call close again (which could
double-decrement ownership).

Use `passthrough` for the strongest persistence semantics. Use `batched` only with idempotent downstream consumers and an explicit crash-before-flush tolerance. When a blocked backend keeps the cap full, the next item is rejected immediately with `StorageBackpressureError`; treat that as an admission failure and let the crawler's retry/failure policy decide what to do, rather than assuming the item was persisted.

## Download-level ACK boundary

For deferred-ack queue backends, ACK/NACK remains tied to Scrapy's downloader
signals: `response_received` or `spider_error`. It is not delayed until the
spider callback or item pipeline completes, so queue ACK semantics do not
promise item-pipeline at-least-once delivery. Use idempotent item processing and
`passthrough` (or another durable storage topology) when persistence must
precede downstream acknowledgement.

## Queue and dupefilter identity rollout

Default Scrapy component keys are isolated as
`scheduler-queue:{project}:{spider}` and `dupefilter:{project}:{spider}`.
`project` is `BOT_NAME` (falling back to `default`) and `spider` is the validated
spider name. Current queue envelopes carry both identities. A consumer that
sees another identity nacks the delivery (or re-publishes it after an atomic
pop) and leaves it for the owning consumer; pre-identity envelopes remain
readable for rolling upgrades.

For compatibility, explicitly set literal `SCRAPY_QUEUE_KEY` and
`SCRAPY_DUPEFILTER_KEY` values while draining a legacy shared deployment. Set
`SCRAPY_QUEUE_ALLOW_CROSS_SPIDER=True` only when cross-spider consumption is
intentional and externally routed. The preferred migration is to drain and
re-enqueue into the new namespaced keys rather than continue sharing them.

## Redis namespace rollout

Set `SCRAPY_REDIS_NAMESPACE` to a stable value unique to the application and
environment. The default is `scrapy-extension`, which separates queue/set/
storage domains but does not distinguish two unrelated deployments sharing the
same Redis database.

Current keys do not fall back to the legacy raw layout. During an upgrade:

1. Stop old writers and take a backup.
2. Prefer draining the legacy request queue with the old version.
3. Explicitly migrate retained set/storage keys into the selected namespace,
   using the physical mapping in the [migration guide](../06-guides/user-guides/migration-guide.md#redis-physical-key-layout).
4. Start all new workers with the same namespace. Do not run old and new writers
   against one logical backlog: they address different physical keys.

`clear_storage(None)` scans only the selected namespace's storage domain and
never flushes the Redis database.

### Redis reconnect and shutdown boundary

**Call `disconnect()` and then `connect()` after a failed `ping()` or to
apply endpoint, credential, TLS, mode or namespace changes.** Repeated
`connect()` calls on a published client neither replace it nor check health.

Every operation keeps its original client and namespace until it finishes.
Disconnect stops new admission and wakes [timed polls](#diagnose-redis-pops).
A waiting poll raises `QueueError`; if an in-flight command returns a payload,
the backend passes it to the caller. Only a new operation after teardown can
connect lazily to a replacement. Each operation releases its own lease with
bounded cleanup retries.

Budget shutdown for the longest admitted Redis RPC and for a complete
`clear_storage()` SCAN/DELETE sequence. Quiesce writers before a maintenance
clear: SCAN is not a transactional snapshot, and a failure after earlier
deletes is explicitly reported as possibly partial. Repair connectivity and
rerun the clear while writers remain stopped. Do not invoke `disconnect()`
re-entrantly from code executing inside a backend operation; the backend fails
that call fast. Sentinel teardown closes both the discovered master and the
discovery clients. The public raw `client` property is not leased after it
returns; never retain it across reconnect or use it for maintenance sequences
that must stay on one generation.

Redis data clients never automatically replay a command after an
outcome-ambiguous connection, write, or response failure. Treat the resulting
typed backend error as outcome-ambiguous: the server may have committed the
command. In particular, blindly repeating push can enqueue twice, while a pop
response loss can hide one already-consumed item; zero replay only prevents
consuming a second item inside the same SDK call. Server-confirmed
non-execution paths such as NOSCRIPT and Cluster MOVED/ASK/TRYAGAIN may still
continue within the SDK. ClusterDown and SlotNotCovered fail fast because
redis-py couples them to the same outer count as transport retries. An
uncovered slot found during initial routing may not refresh on another ordinary
call; explicitly `disconnect()` / `connect()` to construct a fresh Cluster
topology. Reconcile through application identities or domain state before
retrying mutations. Remove the
deprecated `SCRAPY_REDIS_RETRY_ON_TIMEOUT` input; both values are retained only
for config compatibility and have no data-plane effect. The similarly named
Sentinel setting is separate and permits at most one immediate retry per
read-only control request after a timeout. This Retry policy does not retry
authentication failures, although Sentinel may continue to another configured
endpoint; it does not replace manager-level connection attempts.

Redis mode diagnostics:

- Cluster runs only database zero. If direct settings validation reports
  `ConfigurationError.setting_name == "db"` (component startup may redact the
  attribute to `"configuration"`), set `SCRAPY_REDIS_DB=0` and use a unique
  namespace or separate Cluster for isolation; the old backend already
  discarded non-zero DB values.
- `master_slave` is a deprecated primary-only alias. Remove `REPLICAS` and
  `READ_FROM_REPLICAS`, then select `standalone` for the same behavior or
  Sentinel for discovery/failover.
- `cluster_max_redirects` is a 0–100 per-command protocol continuation budget,
  separate from transport retry. Repeated MOVED/ASK/TRYAGAIN exhausting it
  surfaces a typed backend error; do not increase it to mask a persistently
  inconsistent topology.
- Redis addresses are bare hosts plus separate ports, or list entries in
  `host:port` / `[IPv6]:port` form. Split URI userinfo into the dedicated
  username/password fields. Configuration errors intentionally omit the raw
  endpoint.
- `masters` is a rejected historical tombstone. Replace it with
  `cluster_startup_nodes` and select Cluster mode. Topology nodes and
  non-default controls for a different selected mode are rejected rather than
  ignored.
- A CA/certificate/key with TLS disabled is an intent conflict. Enable TLS or
  remove the material; do not rely on automatic protocol selection.
- TLS path values are non-blank; blank `ssl_cafile`/`ssl_certfile`/`ssl_keyfile`
  text is rejected rather than silently disappearing. Credential validators
  inspect only exact built-in `SecretStr`/`str` values and treat custom wrappers
  as authentication intent fail-closed without invoking overridden methods.
- Sentinel control and data credentials do not fall back to one another. With
  S Sentinel addresses, capacity for `max_connections=N` is up to S control
  pools plus one data pool, each capped at N. An unset limit is normalized to
  the effectively-unbounded value `2**31` on every pool.

## Storage TTL semantics (expired = absent)

All five storage-capable backends (Redis, MongoDB, ElasticSearch, Memcached,
DynamoDB) uniformly enforce **an expired key is absent** — `retrieve` and
`exists` never surface a key whose TTL has elapsed. The mechanism differs by
backend family; the operator-visible contract does not.

| Backend family | TTL mechanism | `ttl()` return |
|---|---|---|
| Redis | Native server-side expiry (`SET ... EX`). | Non-negative seconds remaining, or `None` for a missing, permanent, or expired key. Redis `-1`/`-2` sentinels are normalized away. |
| Memcached | Native server-side expiry (`client.set(..., expire=)`). | Always `None`; Memcached does not expose remaining TTL, even for a live expiring key. |
| MongoDB | Native TTL index on the `expireAt` field plus read-time expiry enforcement. | Non-negative seconds remaining, or `None` for missing, permanent, or expired. |
| ElasticSearch, DynamoDB | App-level expiry field. `retrieve` / `exists` / `ttl` lazily reap an expired document and report it absent. | Non-negative seconds remaining, or `None` for missing, permanent, or expired. |

This closes a stale-data gap where a read could surface an already-expired
document before the (infrequent) server reaper reached it. No setting change;
the expired-is-absent contract is now uniform across all five storage backends.

The direct `StorageBackend.store(..., ttl=...)` contract accepts `None`
(permanent) or a positive integer number of seconds. Zero, negatives, floats,
and booleans raise `ValueError` so all backends behave consistently. TTL values
too large for the backend's time representation (or for Redis/PyMongo argument
encoding) are reported as a redacted `StorageError(operation="store")` rather
than leaking `OverflowError`/`ValueError`. For Memcached, relative TTLs above
30 days convert to an absolute Unix expiry and that expiry must fit the
unsigned 32-bit `exptime` field (`2**32 - 1`); larger values are rejected before
I/O as a redacted `StorageError(operation="store")`. The Scrapy
pipeline keeps its setting-level compatibility rule:
`SCRAPY_PIPELINE_TTL = 0` is normalized to `None` before storage. Malformed
Redis queue/set length or storage TTL replies raise typed
`QueueError`/`BackendConnectionError`/`StorageError` instead of being coerced,
and corrupt MongoDB storage expiry/data documents raise typed `StorageError`.

Memcached clients run with `default_noreply=False`; a successful mutation has
parsed the server's response rather than merely written a command to the socket.
An exception is still an ambiguous transport outcome, so retry callers should
use idempotent values/keys. Each operating thread owns a separate pymemcache
client built from the validated connection snapshot, so concurrent callers use
independent protocol sockets and cannot consume one another's replies. Teardown
drains in-flight transactions and closes every distinct client once.
Disconnect keeps the snapshot and thread registry visible until admitted
transactions drain, deduplicates clients by identity rather than driver
equality, and re-raises a process-control interruption only after every
distinct client has been attempted.

The supported `pymemcache>=4,<5` range currently resolves to the unmaintained
4.0.0 release. Treat this as a supply-chain caveat when approving Memcached;
prefer a maintained storage backend when that dependency posture is unacceptable.

## Diagnose MongoDB write conflicts

**Check ownership before clearing or retrying.** A read for `items:abc` can
return `None` while a write to that key fails. For example, `items:ABC` is a
different key to the backend, but a case-insensitive unique index can prevent
both spellings from coexisting. An array containing the key can also occupy
its index entry. Neither record is a safe replacement target.

| Symptom | What to check |
|---|---|
| `add()` returns `False` | The primary confirmed the exact set name and fingerprint. This is a duplicate, not a write failure. |
| `MongoDB set add failed.` or rising `errors/dedup` | Check primary availability, BSON size and unique indexes. A member removed before confirmation also leaves the conflict unresolved. The duplicate filter allows the request through. |
| `store()` raises `StorageError` | Check the key index, other unique constraints, write acknowledgement and TTL range. A conflict alone does not authorize replacing a different key. |
| Reads fail or miss a physical record | Check case and field types. Missing or null `expireAt` means permanent. An invalid date raises `StorageError`; an expired date means absent. |

Inspect the collection default and the indexes on `(set_name, item_hash)`
and `key`. The backend uses `simple` collation for lookups but does not
replace indexes. Check query plans if a custom collation slows reads. Before
repairing records, pause writers, back up the collection and inspect field
types without exporting request fingerprints or stored payloads. Preserve the
capability-domain marker. See the [migration guide](../06-guides/user-guides/migration-guide.md#mongodb-rollout).

## Safe clearing

**Stop writers, confirm the target and back up anything you need to keep.**
Check what the backend can delete before calling a clear method. If the call
fails, verify what remains before trying again.

- [Redis](#clear-redis-data) scans only for storage clears. Queue and set
  clears target named keys directly. The backend never issues `FLUSHDB` or
  `FLUSHALL`.
- [MongoDB](#verify-mongodb-deletions) clears can remove records that normal
  reads skip. The 100,000-document limit on length queries does not limit
  what a clear can delete.
- ElasticSearch and DynamoDB honor a validated logical prefix.
- Memcached cannot enumerate or prefix-delete keys. Any non-`None` prefix raises
  `NotImplementedError`; `clear_storage(None)` also raises unless
  `SCRAPY_MEMCACHED_ALLOW_FLUSH_ALL=True`. Enabling it issues server-wide
  `flush_all`, so use it only on a dedicated instance. Permission comes from
  the immutable connected-generation snapshot, and the server must reply with
  success; changing the settings object after connect cannot authorize it.
- Kafka queue clear is deliberately unsupported. Do not automate topic
  delete/recreate through the crawler: stop all producers/consumers, use Kafka
  operator tooling, wait for metadata convergence, and explicitly reset or
  replace the consumer group before resuming.
- Pulsar and RocketMQ also cannot purge queues through their bundled clients;
  `clear_queue()` raises `QueueError` (RocketMQ also raises it while
  disconnected). Use broker-native administration or drain the backlog before
  stopping traffic.
- RabbitMQ purge removes only ready messages. [Settle outstanding deliveries
  first](#clear-a-rabbitmq-queue) so old work cannot return after clearing.
- Amazon SQS purge includes in-flight messages. [Stop all producers and allow
  for the post-request window](#clear-an-sqs-queue) before resuming writes.
- Elasticsearch queue/set/storage clear uses delete-by-query with a
  no-replay client view. A timed-out, malformed, or partially failed response
  raises the corresponding `*OutcomeIndeterminateError`; reconcile counts or
  documents before retrying, because a clear may have committed partially.

### Verify MongoDB deletions

**A failed delete may have taken effect.** Keep writers paused and inspect
matching documents on the primary before retrying. An acknowledged zero is
normal when nothing matched. An absent or invalid count tells you nothing
about how many documents remain.

| Operation | What to check on the primary |
|---|---|
| `remove()` or `delete()` | The exact set name and member hash, or the exact storage key. Check for a replacement before deleting again. |
| `clear_queue()` or `clear_set()` | All records with that exact scalar name, including malformed records. Array-valued names do not match. |
| `clear_storage(prefix)` | Scalar string keys with that literal, case-sensitive prefix. Array keys do not match. |
| `clear_storage(None)` | Only the capability-domain marker should remain. This operation also deletes malformed records, including array keys. |

Do not use `queue_len()` or `set_len()` alone to verify a clear. In addition
to the count cap, their filters can exclude records the clear would remove.
If the only symptom is `Failed to reap expired MongoDB storage key`, the
expired value is already logically absent. Check TTL cleanup rather than
issuing an unconditional delete that could remove a fresh value.

### Clear Redis data

**Check the namespace on the active connection.** Editing settings does not
retarget a connected client. Confirm the [physical keys](../06-guides/user-guides/migration-guide.md#redis-physical-key-layout)
before choosing a method.

| Method | What Redis can delete | Error on an invalid `DEL` reply |
|---|---|---|
| `clear_queue(name)` | The queue's sorted set, payload hash and FIFO counter in one `DEL` | `QueueError` |
| `clear_set(name)` | The named set only | `BackendConnectionError` |
| `clear_storage(prefix)` | Matching keys under `<namespace>:storage:`, one at a time | `StorageError` |

For storage, prefer a narrow literal prefix such as `items:`. `items` also
matches `items-old`; `None` selects the whole storage domain. Keep writers
paused through verification because `SCAN` is not a snapshot.

- **Unexpected scan result:** the backend stops before deleting that key.
  Check the namespace, prefix and logical names with read-only Redis tooling.
  Confirm ownership before moving or repairing an unexpected key.
- **Missing or invalid reply:** the last deletion may have succeeded. Check
  the target keys, including all three for a queue. A zero count is valid:
  the requested keys may already be absent or have expired.

Earlier deletions stand. Resolve the cause and verify the remaining keys
before repeating the same scoped operation. Do not widen the prefix to
work around a failure.

### Clear a RabbitMQ queue

**Pause producers and consumers across workers before purging.** RabbitMQ
does not purge unacknowledged deliveries. A later nack or channel close can
put those messages back. The backend checks only its own outstanding work.

1. **Finish work you need to keep.** For overlapping deliveries, retain each
   `pop_with_ack()` token and pass it back to the issuing backend. Ack finished
   work. Nack requeues a message, so a subsequent purge can discard it.
2. **Resolve any outstanding deliveries.** If a worker lost its tokens, stop
   it or disconnect, allow the broker to requeue its deliveries, then reconnect.
   Do not use a tokenless ack to recover a lost token. It applies only to the
   last legacy `pop()` on that backend, even across queue names.
3. **Call `clear_queue()` outside callbacks.** Check the result before resuming
   traffic. A replacement channel can reuse tag numbers. If the connection
   changed, verify the target queue and outstanding work before trying again.

| Symptom | What to do |
|---|---|
| `QueueError` mentions in-flight deliveries | Check unsettled work on the target queue, including failed settlements. The diagnostic token set is capped; its size is not a count of outstanding deliveries. |
| `QueueError` mentions re-entry | Let the callback return. Do not purge during a get or start another get or purge on the same queue inside a purge. |
| Another queue seems to delay the clear | An unsettled delivery on that queue does not block the purge. A synchronous operation using the same channel can still delay it. |

### Clear an SQS queue

**Use purge only to discard work.** Amazon SQS
[`PurgeQueue`](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_PurgeQueue.html)
deletes in-flight messages as well as visible ones. It cannot stop code already
processing a delivery. A visibility lease does not protect work from purge.

1. **Pause writers across all clients.** Drain and settle any work to keep,
   then stop consumers. The local barrier cannot stop another process from
   sending messages that SQS may delete during the purge.
2. **Call `clear_queue()` off the reactor thread.** Budget for ongoing calls
   to finish, the purge RPC, and **at least 60 seconds after the RPC**. Same-queue
   sends, depth checks and settlement on this backend wait. [Receives](#diagnose-sqs-receives)
   can time out. Other queues stay available.
3. **Check the outcome before restarting.** A lost response does not prove the
   purge failed. Keep writers paused and reconcile the queue before retrying;
   another purge could discard fresh work. Pre-purge local receipts are retired
   and cannot be reused to settle messages.

| Interruption or error | What happens |
|---|---|
| A clear is still waiting for admitted operations to finish | An interrupt cancels the reservation. No purge was sent and the queue epoch is unchanged. |
| A callback tries to wait for a clear that is waiting for that callback | The nested operation raises `QueueError` instead of deadlocking. Move it outside the callback. |
| The purge request or safety wait raises `KeyboardInterrupt` or `SystemExit` | The backend completes the remaining window, then re-raises the first signal. It does not repeat the purge. A forced process exit cannot preserve a local barrier. |

## Ack and durability matrix

The canonical per-surface ack, crash, and recovery contract is the
[README ack and durability matrix](../../README.md#ack-and-durability-matrix).
Operational essentials:

- **Downloader-level ACK.** Deferred-ack tokens settle on Scrapy
  `response_received` or `spider_error`, not callback or pipeline completion;
  size broker visibility/invisibility leases above worst-case pop-to-response
  time. SQS nack is immediate, RocketMQ nack uses its 10-second floor, and
  neither backend renews leases automatically.
- **Atomic-pop backends** (Redis, MongoDB, Elasticsearch) remove an item once
  popped. Reconcile outcome-ambiguous failures before retrying; Elasticsearch
  outcome-indeterminate responses may have committed partial clears.
- **Concurrent ack.** All five bundled deferred-ack backends support
  `CONCURRENT_REQUESTS > 1`. A plugin declaring `supports_concurrent_ack=False`
  is rejected at startup under concurrency unless
  `SCRAPY_ACK_UNSAFE_CONCURRENT_REQUESTS=True`.
- **Stateful strategies and `batched` storage** keep in-process state that a
  hard crash can lose. Maintain one pipeline owner per `BatchedStorageStrategy`
  and keep every caller-provided backend alive until drain; prefer
  `passthrough` when persistence must precede item acknowledgement.

For TimeWheel specifically, a failed live-backend publication leaves the
failing slot entry and its untouched tail in original order; entries whose push
already returned are not restored. Touched-slot minimum deadlines are recomputed
once after the drain batch, including failure paths, so the surviving tail's
deadline stays observable. An accept-then-process-control interruption before
local removal is outcome-ambiguous and may replay the current entry, so
downstream handling must be idempotent.

The `DelayQueueStrategy` `queue/delay_depth` gauge is refreshed on push, drain,
and snapshot restore, and cleared when explicit clear or close discards held
items. A failing monitor hook is isolated from queue state and never turns a
completed transition into a failed push, restore, drain, or close.

All five bundled deferred-ack backends use per-message tokens and support
`CONCURRENT_REQUESTS > 1`. For direct Kafka calls, pass the original token
back to the same `KafkaBackend` instance. A different instance ignores the
ack or nack even if it is processing the same topic, partition and offset.
The unsafe-concurrency gate remains for third-party plugins that explicitly
declare `supports_concurrent_ack=False`.

## Multi-backend coexistence

Bind each component (queue / dedup / storage) to a *different* backend via
per-component type keys. Unset keys fall back to the global `SCRAPY_BACKEND_TYPE`.

```python
# Queue in Redis-Cluster, dedup + data in MongoDB
SCRAPY_QUEUE_BACKEND_TYPE = "redis"
SCRAPY_QUEUE_BACKEND_SETTINGS = {
    "mode": "cluster",
    "cluster_startup_nodes": ["redis-1:6379", "redis-2:6379"],
    "namespace": "crawler-prod",
}

SCRAPY_SET_BACKEND_TYPE = "mongodb"
SCRAPY_SET_BACKEND_SETTINGS = {"uri": "mongodb://mongo:27017", "database": "scrapy"}

SCRAPY_STORAGE_BACKEND_TYPE = "mongodb"
SCRAPY_STORAGE_BACKEND_SETTINGS = {"uri": "mongodb://mongo:27017", "database": "scrapy"}
```

Each backend must implement the interface its component needs (see the
[backend matrix](../07-reference/backend-matrix.md)). The
`ConnectionManager` registry keys one pooled connection per
`backend_type:settings_digest`, so co-located backends (set + storage both
MongoDB, same URI) share a single connection.

## Diagnose a `ConfigurationError` at startup

The project uses two validation exception families at the settings-model boundary:

- `ConfigurationError` for backend capability checks, unknown/typoed flat or
  nested names, project cross-field security rules, boolean/backend-integer
  bundled scalar-grammar checks, and malformed environment-sourced scalar text.
  It carries `setting_name` and `setting_value` context attributes; sensitive
  setting values are redacted.
- `pydantic.ValidationError` for model field bounds, enum values, direct
  `extra="forbid"` failures on explicit-argument construction, and bundled
  scalar-grammar failures on float fields (other than Memcached timeouts) and
  base `Settings` integer fields; boolean/backend-integer scalar-grammar
  failures raise `ConfigurationError`.

Do not catch only one family when building an operator-facing config checker.
Bundled environment scalar grammar failures (for example non-canonical
`SCRAPY_REDIS_SOCKET_TIMEOUT` or `SCRAPY_RETRY_ATTEMPTS` text) raise
`ConfigurationError` with `setting_name` set to the model field and
`setting_value=None`. The same canonical grammar applies to `_secrets_dir`
secret-file values, and `model_validate_json()`/`model_validate_strings()`
failures are rebuilt through the same redacted boundary without retaining
rejected input or raw JSON documents. Component and connection-manager startup
rebuild both families as `ConfigurationError` with redacted diagnostics; direct
model construction with explicit arguments preserves the split above, while
environment-sourced scalar grammar failures remain `ConfigurationError`.
`setting_name` is a Stable attribute,
but the manager's terminal redaction boundary may collapse a backend field name
to `"configuration"` or `"backend_settings"`, so read the public message and
the configuration diff as well. Validation happens during component
factory/connection startup before normal crawl traffic.

For bundled backends, effective value precedence is explicit nested
`*_BACKEND_SETTINGS`, flat Scrapy setting, OS environment variable, then model
default. Scrapy project values therefore cannot be overridden by a same-named
environment variable. Unknown settings under the selected backend prefix fail
fast with `ConfigurationError`; a nearest-name suggestion is included only when
the candidate is on the safe allowlist (for example `database` or
`SCRAPY_MONGO_DATABASE`).

Common causes (configuration validators close all of these):

| Symptom | Likely cause | Where to look |
|---|---|---|
| Invalid mode value (for example `Input should be 'standalone', …` or a redacted `Invalid configuration value.` on the `mode` field) | Mode field typo (SV1) — must be a member of the backend's mode enum | `settings/*.py` mode fields |
| "X is required for mode Y" | Mode-specific required field missing (SV2) | `settings/{mongodb,redis,kafka,rabbitmq}.py` `model_validator`s |
| "SASL username without password" / "TLS cert without key" | Cross-field auth incoherence (SV3) | `settings/{kafka,pulsar,redis,mongodb,elasticsearch,sqs,dynamodb}.py` |
| "must start with a valid scheme" / "missing scheme" | Malformed host URL (SV4) | `settings/{mongodb,pulsar,rocketmq,elasticsearch,sqs,dynamodb}.py` |
| "must be >= 0" / "must be a positive integer" | Unbounded-int / empty-string gap (SV5) | `settings/{memcached,redis,rabbitmq,base}.py` |
| "Redis setting 'host'/'port'/… contains an invalid address" (list entries append " at index N") | Redis URI/userinfo, malformed DNS/IP, unbracketed list IPv6, invalid port, or a legacy numeric IPv4 lookalike such as `127.1` or bare `0x` label `0x.1` | Use a bare scalar host or `host:port` / `[IPv6]:port` list entry with canonical dotted-quad IPv4; keep credentials separate |
| "MongoDB seed endpoints must be host, host:port, or '[IPv6]:port' values." / "MongoDB URI must contain valid server endpoint authorities." | `replica_set_members`, `mongos_routers`, or URI authority contains URL syntax or a legacy numeric IPv4 lookalike such as `127.1`, `0177.0.0.1`, `0x7f.0.0.1`, or `0x.1` | Use canonical dotted-quad IPv4, a DNS name, or `[IPv6]:port`; keep URI options in dedicated settings |
| "Kafka broker endpoints must be ..." / "RocketMQ namesrv_address must be ..." / "Memcached host must be ..." | Endpoint list member or host contains URL syntax, forbidden characters, invalid port, or legacy numeric IPv4 lookalike | Use bare `host[:port]` or `[IPv6]:port`; use canonical dotted-quad IPv4 or DNS |
| "priority must be a finite non-boolean number" (direct Redis/MongoDB/ElasticSearch `push()`) / "Invalid queue priority" (queue push) | Priority is boolean, text, NaN/inf, or an overflowing integer; backend raises `ValueError` before I/O and queue push terminates a source replacement | Pass a finite non-boolean number, for example `0.0` |
| "timeout must be a finite non-negative number" (direct queue `pop()` / helper) | Timeout is boolean, hostile/huge, non-finite, or negative; fixed message never echoes the rejected value | Pass a finite non-negative number of seconds |
| "Invalid name. Only alphanumeric, dots, underscores, hyphens, and colons allowed." | Non-string or string-subclass key/queue/set name (including a subclass that overrides length/protocol methods) | Pass an exact built-in `str` within the backend's length bound |
| "Invalid queue_name/set_name/key: ElasticSearch logical names must be at most 256 UTF-8 bytes." | Elasticsearch logical name or clear prefix exceeds the keyword subfield/id limit | Shorten the logical name or migrate to a new namespace; see the Elasticsearch storage and clear notes below |
| "Redis setting 'masters' is unsupported" | Historical Cluster seed input was supplied | Replace it with `cluster_startup_nodes` and select Cluster mode |
| "Redis setting '…' requires mode='sentinel'/'cluster'" | A non-default Sentinel/Cluster control belongs to another selected topology | Remove the unused setting or select the matching mode |
| "Kafka cluster_brokers requires mode='cluster'." / "Kafka confluent_bootstrap_servers requires mode='confluent'." / "MongoDB replica_set_members require mode='replica_set'." / "MongoDB replica_set_name requires mode='replica_set'." / "MongoDB mongos_routers require mode='sharded_cluster'." / "RabbitMQ HA settings require mode='mirrored_queues'." / "ElasticSearch cloud_id requires mode='cloud'." | A topology or HA input was supplied for a different deployment mode and would otherwise be ignored | Remove the unused input or switch `mode` to the owning backend mode |
| "Redis Cluster supports only database 0" | Cluster was configured with a non-zero DB that older code silently dropped | Set DB0 and isolate with `SCRAPY_REDIS_NAMESPACE` or another Cluster |
| "Redis replica routing is unsupported" | Deprecated master-slave replica-read input is non-empty/true | Remove the replica fields; use standalone or Sentinel |
| "Redis TLS certificate settings require ssl_enabled=True" | Certificate intent would otherwise open plaintext | Enable Redis TLS explicitly or remove all TLS material |
| "Redis TLS setting '…' cannot be blank" / "Kafka TLS setting '…' cannot be blank" / "MongoDB TLS certificate paths must be non-empty when set." | A TLS path was supplied as empty/whitespace text and would otherwise be silently dropped | Remove the empty variable or provide the real certificate/CA/key path |
| "Elasticsearch TLS setting 'ca_certs' cannot be blank." / "ElasticSearch CLOUD mode requires 'cloud_id' to be set." | Blank templated `SCRAPY_ELASTICSEARCH_CA_CERTS` or cloud `cloud_id` | Remove the empty variable or provide a real CA path/cloud ID |
| "Redis 'password' must be non-empty." / "Redis 'sentinel_password' must be non-empty." | Blank/whitespace credential, or a non-exact custom secret wrapper rejected fail-closed | Remove the blank credential or supply an exact `SecretStr`/plain string value |
| "Bundled scalar setting has an invalid value." / "Settings contain an invalid configuration value." (with `setting_name=<field>`; Memcached timeouts keep their specific timeout message) | Environment text violates the canonical bundled scalar grammar (for example `inf`, `nan`, `01`, `+1`, `yes`), or a programmatic scalar has the wrong type or overflows float conversion | Use exact environment syntax: `true`/`false`/`1`/`0` for booleans, canonical base-10 integers, and finite unsigned decimal floats; pass a representable Python number |
| "tls_allow_invalid_certificates=True disables certificate verification" | Insecure TLS in production mode | `settings/mongodb.py` |
| "credentials over cleartext http://" | ES cloud credentials over http | `settings/elasticsearch.py` |
| "Authenticated Pulsar connections require … verification" | Token auth attempted with plaintext or a TLS verification escape hatch | `settings/pulsar.py`; fix the broker CA/hostname and keep both validation flags secure |
| "Remote Memcached uses an unauthenticated plaintext protocol" | A non-loopback Memcached host lacks an explicit trusted-network decision | Prefer a TLS-capable storage backend, or set `SCRAPY_MEMCACHED_ALLOW_REMOTE_PLAINTEXT=True` only behind an isolated private firewall |
| "MongoDB w must be a positive integer or 'majority'." / "MongoDB mutations require an acknowledged write concern (w >= 1)." (direct `validate_mongodb_*` helper calls return `"MongoDB configuration is invalid."`; component/manager startup returns `"Connection manager configuration is invalid."` with `setting_name="configuration"` or `"backend_settings"`) | `SCRAPY_MONGO_W` is zero, negative, boolean, or unsupported text | Use a positive integer or `majority`; prefer `majority` for replicated durability |
| "MongoDB ... capability domains must use distinct physical collection names" | Two of the queue, set, and storage collection settings resolve to the same MongoDB collection | Stop writers, split or migrate the mixed documents into three collections, then configure distinct names |
| "endpoint_url must be http:// or https://" | LocalStack/AWS endpoint scheme | `settings/{sqs,dynamodb}.py` |
| "aws_access_key_id and aws_secret_access_key must both be set" | Half-configured AWS creds | `settings/{sqs,dynamodb}.py` (config-time), `backends/{sqs,dynamodb}.py` (connect-time credential pairing) |

For Kafka, diagnose SASL failures by mechanism rather than assuming every mode
uses a username/password pair. PLAIN and SCRAM require both non-empty fields;
GSSAPI obtains credentials from the process Kerberos context. OAUTHBEARER is
not configurable through this backend. Confluent mode requires its dedicated
non-empty API key and secret and, when `confluent_bootstrap_servers` is unset,
a non-default `bootstrap_servers` endpoint (empty, whitespace-only, or
case-insensitive `localhost:9092` is rejected). Validation errors name fields
but never include credential values.

Kafka push success requires `acks=1` or `acks="all"`; `acks=0` is rejected
because no broker receipt exists, and booleans/non-integer numbers are rejected
rather than coerced. The backend passes `retention.ms` and
`min.insync.replicas` only when it creates a topic. A TopicAlreadyExists result
does not authorize the crawler to alter broker policy: it verifies partition
count, replication factor, retention, and minimum ISR, then fails on drift.
Reconcile that drift out of band. Keep
`num_partitions == max_priority_partitions` because priority is the physical
partition index.

Kafka depth is consumer-group lag (`end - committed`), not local fetch lag.
Fetched but unacknowledged records still count. A new group with `earliest`
must see pre-existing backlog; `latest` intentionally starts at the end; `none`
without a committed offset is an operator error and raises. Never translate a
depth exception into zero, because the scheduler uses zero as an idle signal.
A lazy consumer-only state from pop-before-connect is detached before
`connect()` publishes a producer/admin generation. Consumer metadata calls are
serialized with poll/settlement, and admin/topic metadata calls are serialized
under a per-generation lock because `KafkaAdminClient` wraps a non-thread-safe
client; concurrent pushes and health probes wait behind an in-flight admin
call. An ack commit failure
(including an interrupted commit) restores the uncommitted offset for the exact
owning generation/assignment/attempt cohort, so the same token can be retried;
reconnect or rebalance still retires old tokens.

MongoDB push, set, and storage mutation success requires an acknowledged write
concern. The backend supports positive integer `w` values and `"majority"`;
`w=0` is never a valid throughput shortcut. A write-concern timeout limits how
long acknowledgement may wait but does not turn a timeout into success. Treat
the resulting exception as outcome-ambiguous and retry only idempotent work.
A MongoDB set encoding failure (including `DocumentTooLarge`) is reported as a
redacted `BackendConnectionError`, which the dupefilter treats as a degradation
instead of a crawl crash.

Keep MongoDB queue, set, and storage documents in three distinct collections.
`clear_storage(None)` intentionally deletes every non-marker document in the
storage collection; sharing that collection with another capability would make
an ordinary storage clear destructive across domains. The same separation
avoids installing incompatible unique indexes on mixed document schemas. A
reserved `_id="scrapy-extension:capability-domain:v1"` document records the
role durably and is preserved by storage clear, so separately configured
components or processes fail closed if they attempt a cross-domain reuse.
Replica-set, sharded, and Atlas claims force primary/majority reads and
majority writes for this marker even when business writes use `w=1`. The
ownership value sits below an array boundary so a valid shard key either routes
all contenders together or rejects the marker as multikey; a scatter read also
rejects any historical duplicate marker state.
When repairing a legacy mixed collection, do not rename or reuse it as one of
the three destinations: its queue, set-uniqueness, storage-key, and TTL indexes
remain attached. Back it up, create three empty collections, let the backend
create each domain's indexes, import only that domain's documents, and verify
the resulting indexes before opening writers.

Elasticsearch logical names (queue, set, storage key, and clear prefix) are
capped at 256 UTF-8 bytes before I/O. Index setup creates explicit mappings
with `text` fields and `keyword` subfields (`ignore_above: 256`), `priority` as
`double`, and date fields; an integer queue priority is serialized as a float.
Existing indices are not rewritten by setup: it probes them best-effort and
logs one warning when logical-name, priority, or date mappings drift, so
migrate longer names or dynamic non-keyword mappings deliberately.

Elasticsearch safe reads and index setup retain
`SCRAPY_ELASTICSEARCH_MAX_RETRIES` / retry-on-timeout configuration. Queue,
set, storage, TTL-reap, and delete-by-query mutations instead use one
shared-transport no-replay view (`max_retries=0`, `retry_on_timeout=False`, and
no retry statuses). New index creation must report `acknowledged=true`,
`shards_acknowledged=true`, and the requested index name; a structured
`resource_already_exists_exception` is the only idempotent create exception. A
normal return requires a complete, well-formed response:
search/count/single-document operations require complete shard metadata. Mutation
and refresh responses accept a successful primary with no failures when an
unassigned replica makes a single-node cluster yellow; reads remain strict so a
partial result cannot look authoritative. Clear operations refresh immediately
before and after delete-by-query. Delete-by-query has no documented top-level
`_shards` block and instead requires no timeout, failures, version conflicts, or
delete-count mismatch. Counts and documented optional task/throttling fields must
have exact valid types. A typed `*OutcomeIndeterminateError` means the server may have
committed before the response was lost or proved malformed. No automatic replay is not exactly-once;
stop blind retry loops and reconcile through the queue document ID, set member
hash, storage key, or domain state first. The localhost response-drop harness is
opt-in with `SCRAPY_TEST_ES_OUTCOME_SAFETY=1` and a single local HTTP
`SCRAPY_TEST_ES_HOSTS` endpoint.

If the error is in a backend's `from_settings` / `from_crawler` factory,
check `backends/connectors/_config.py:resolve_backend_config` — it resolves
per-component config and is the single chokepoint for the fallback chain.

### Connection retry controls

| Setting | Default | Contract |
|---|---:|---|
| `SCRAPY_RETRY_ATTEMPTS` | `3` | Retries **after** the initial attempt; range 0..20. Default therefore permits at most four total attempts. |
| `SCRAPY_RETRY_DELAY` | `1.0` | Finite, non-negative base in seconds. Starting at `n = 0`, draw each retry wait uniformly from 0 to `min(base * 2**n, 3600)` seconds, then cap it at the remaining [shared budget](#timeout-ownership). |
| `SCRAPY_REACTOR_IO_TIMEOUT` | `5.0` | Maximum reactor-facing wait budget, bounded to 60s. Deferred-capable pipeline lifecycle, scheduler queue close/connection warm-up/manager release, spider-mixin lifecycle waits, and ack calls run in the thread pool; synchronous scheduler methods use it only to cap retry waits. Configure the selected backend's native socket/RPC timeout separately because an arbitrary synchronous SDK call cannot be interrupted. |

These are ConnectionManager-level controls. Backend-native retry settings are
separate. In particular, `SCRAPY_RABBITMQ_CONNECTION_ATTEMPTS` and
`SCRAPY_RABBITMQ_RETRY_DELAY` configure pika's inner connection policy; they do
not replace the generic manager settings above. Redis's deprecated
`SCRAPY_REDIS_RETRY_ON_TIMEOUT` setting does not control manager retries and no
longer enables data-command replay; do not substitute one setting for the
other.

SQS connection teardown is a drain boundary. As soon as `disconnect()` wins
admission, new queue operations fail with `QueueError`; work already admitted
keeps one client generation through QueueUrl resolution and its final SDK call.
Disconnect waits for that work before closing the client, so the shutdown
budget must cover an SQS long poll, SDK retries, and any active 60-second purge
barrier. A live `connect()` is idempotent. Apply endpoint, region, prefix, or
visibility changes with an explicit `disconnect()` / `connect()` sequence;
receipt tokens from the retired generation are locally stale and must never be
replayed through the replacement client. For interruption handling before and
after a purge request, see [Clear an SQS queue](#clear-an-sqs-queue).

SQS and DynamoDB region names accept lowercase ASCII, hyphen-delimited,
multi-label forms used across AWS partitions and ending in a numeric label (for
example `us-gov-west-1` and `eusc-de-east-1`). A `ConfigurationError` naming
`region_name` indicates a structural problem such as casing, an empty label, an
underscore, or a non-ASCII digit. A structurally valid but unknown region is
intentionally left for the SDK/service endpoint to diagnose.

RabbitMQ publishes a connection and prepared channel as one generation. A live
`connect()` is intentionally idempotent; roll queue-policy or endpoint changes
with `disconnect()` / `connect()`. Disconnect detaches the current generation
and advances its lifecycle fence before closing handles, so it may return while
a slow private candidate is still unwinding; that candidate will close locally
and cannot resurrect the backend. Replacing an already unhealthy published
session closes the old channel and connection before the new candidate is
created, allowing RabbitMQ to recover unacknowledged deliveries. A concurrent
connect also waits for disconnect to finish retiring published handles before
it constructs the successor. A [poll interrupted by reconnect](#diagnose-rabbitmq-polls)
raises `QueueError` rather than switching channels, even at zero timeout.
Both `push()` and the scheduler's direct durability-receipt path
redact driver failures to a fixed `QueueError` without copying input or broker
text; only the internal durability-policy rejection is passed through as a
non-failure.

DynamoDB gives each candidate a private boto3 Session and publishes the prepared
Session, Resource, and data-plane-usable Table as one generation. A live
`connect()` is idempotent; apply endpoint, region, table, or credential-setting
changes with `disconnect()` / `connect()`. Data-plane calls use the generation's
thread-safe low-level client (`resource.meta.client`), table lifecycle remains
on the Resource under the connect lock, and independent calls may overlap. The
clear barrier remains exclusive. Disconnect waits for all admitted operations
and table creation to finish before closing the botocore client, so the shutdown
budget must cover SDK retries and a full clear. This linearizes clear against
writes made through the same backend instance.
Every package `store()` generates `_scrapy_revision` with `uuid.uuid4().hex`;
the required stored grammar is exactly 32 lowercase hexadecimal characters.
Clear conditions each deletion on the exact observed revision. A same-key
replacement from another process therefore survives a stale clear, which raises
a typed partial-result error instead of false success. DynamoDB Scan still does
not provide cross-page snapshot isolation, so newly inserted, unobserved rows
can remain.

Custom DynamoDB endpoints must be set through the backend's validated endpoint
setting. Botocore environment variables (`AWS_ENDPOINT_URL` and
`AWS_ENDPOINT_URL_DYNAMODB`) and shared-config custom endpoints are ignored;
cloud mode therefore cannot be silently redirected to an ambient HTTP target.

For a deterministic DynamoDB maintenance clear, first quiesce every external
writer, then call `clear_storage()`, and resume writers only after it succeeds.
The backend sends one conditional `DeleteItem(ALL_OLD)` per observed row and
validates the returned identity; key-only BatchWrite cannot express the revision
fence and is not used. Botocore owns RPC retries and network timeouts, so
page/item count and SDK policy determine the unbounded whole-clear and
disconnect-drain budget. The exclusive clear barrier covers Scan and conditional
deletes, so local writes cannot interleave. A condition loss, malformed response,
or SDK failure raises `StorageError` with an explicit possibly-partial contract;
after fixing the cause, rerun clear as a new idempotent convergence pass rather
than attempting rollback. Never call `disconnect()` re-entrantly from a
synchronous logging hook or signal handler; schedule teardown on another thread.

The stored schema reserves `_scrapy_revision` alongside `pk`, `value`, and the
optional `expire_at`. Direct writers must set `_scrapy_revision` to a freshly
generated `uuid.uuid4().hex` on every replacement: exactly 32 lowercase
hexadecimal characters. They must never preserve an old row's revision. Normal
revision-fenced rows are safe from stale same-key clear deletion. Revisionless
legacy rows fail closed and remain present because identical-value ABA is
indistinguishable. In a stopped-writer
maintenance window, either rewrite them through the current package or connect
one generation with
`SCRAPY_DYNAMODB_ALLOW_UNFENCED_LEGACY_CLEAR=True`. The high-risk override
deletes legacy rows directly (so exact-400-KiB rows are supported without an
update) but is unsafe with active writers. Disable it, reconnect, and only then
resume writers.

A DynamoDB `StorageError` whose public message says the `DeleteItem` response
was malformed means the deletion result is uncertain: do not reinterpret it as
"item absent" or retry a non-idempotent surrounding workflow blindly. Verify
that any LocalStack version, proxy, emulator, or test double returns no
`Attributes` for a missing key and the complete old item (including matching
string `pk`) for an existing key. This malformed-response error copies the
response into neither its message nor its `StorageError` domain fields and has
no chained cause; inspect protected proxy/emulator/service telemetry. A Python
traceback can still retain input values in frame locals, so treat traceback and
error-report attachments as sensitive. A separate SDK-call `StorageError` also
discards the original exception chain (`__cause__`/`__context__` are unset)
while omitting driver text publicly; use protected telemetry when provider
diagnostics are required.

Every successful `ConnectionManager.get_manager()` acquisition must be paired
with exactly one `close()`. The registry is reference-counted; releasing the
same acquisition twice can prematurely retire a manager still expected by a
different holder.

## The depth-sampling knob

By default, `BackendQueue` samples real backend queue depth at most once per
`depth_sample_every=100` calls while a non-zero cached depth is in its sampling
window. Unknown or zero cached depth is probed on every call so drain/idle
detection stays fresh; the active non-zero path reclaims pop-path RTT budget.

- **Tune:** set `SCRAPY_QUEUE_DEPTH_SAMPLE_EVERY=<N>` (default `100`).
  Lower for faster backpressure response (more depth RPCs); raise for lower
  pop-path overhead and a staler non-zero sample.
  `SCRAPY_QUEUE_DEPTH_SAMPLE_EVERY=1` restores per-call probing even for
  non-zero depth. The setting is threaded by
  `BackendScheduler.from_settings` → `BackendQueue(depth_sample_every=…)`.
- **Inspect:** the probe counter and cached depth are private (`_depth_probe_counter`,
  `_cached_depth`); the externally visible signal is `monitor.on_queue_depth`
  emitting from the cached sample.
- **Backpressure interaction:** `backpressure_pause_at` /
  `backpressure_resume_at` compare against the sampled depth; sampling
  keeps the comparison within ~1% variance of the real depth at default
  config.

After a confirmed pop, a cached non-zero depth is decremented immediately so a
successful delivery cannot leave an impossible stale depth. A failed backend
pop never decrements local depth, although a scheduled depth sample on that
attempt may refresh the cache from the backend. `on_pop` and
`queue/last_pop_epoch` still record every attempt, including backend failures;
the rolling pop-rate gauge remains event-sampled.

This knob cannot create a depth signal where the client has no backlog API.
Pulsar and RocketMQ `queue_len()` raise `NotImplementedError`; the scheduler
then skips depth-based backpressure for that poll, assumes pending work for idle
detection, and continues popping. Monitor those backends through pop rate and
broker-native tooling rather than `queue/depth`.

## The per-item byte cap

**Drain larger requests before lowering the queue limit.** A consumer checks
size before it can read the spider identity. On a shared queue, even a request
for another spider can be removed or acknowledged as invalid. If you raise the
limit, update all consumers before allowing producers to send larger requests.

Both limits default to `1048576` bytes (1 MiB). An exact fit passes the size
check. Exceeding a limit raises `SerializationError` at the component boundary:

| Where | What counts | What happens next |
|---|---|---|
| Queue push | `SCRAPY_QUEUE_MAX_ITEM_BYTES` covers the full JSON request, including metadata and the base64 body. | Nothing is published. An invalid retry or redirect can still consume the original delivery. |
| Queue pop | The same limit applies to the bytes returned by the queue strategy. | No JSON decoding. An atomic pop has already removed the request; with a token, the queue attempts one terminal acknowledgement. |
| Pipeline | `SCRAPY_PIPELINE_MAX_ITEM_BYTES` covers one serialized item, not the whole batch. | The item never reaches storage or the batch buffer. Retrying a storage connection won't help. |

### Interpret the counters

- `scheduler/queue/oversize_dropped` counts size rejections on both push and
  pop. It does **not** confirm acknowledgement.
- `scheduler/queue/poison_dropped` counts oversized or otherwise malformed
  deliveries only after atomic removal or successful acknowledgement. If
  acknowledgement fails, the broker may redeliver the request.
- `pipeline/oversize_rejected` and the legacy `pipeline/oversize_dropped` count
  the same rejections. Don't add them together.

### Check backend limits separately

Passing the component check does not guarantee a backend will accept the data.
SQS allows at most 786,432 raw bytes before the backend's base64 encoding.
Check [RocketMQ's configured message size](#rocketmq-push-time-caps) and leave
room for keys and other attributes in each DynamoDB item.

## RocketMQ push-time caps

RocketMQ has two backend-specific caps that fail fast rather than wedging or
dropping silently:

- `SCRAPY_ROCKETMQ_SEND_TIMEOUT` (default 3000 ms) is capped at 300000 ms
  (5 min) — a stray-zero typo (e.g. `36000000`) can no longer wedge the gRPC
  per-RPC deadline for hours.
- `SCRAPY_ROCKETMQ_MAX_MESSAGE_SIZE` (default 1 MiB) is enforced at push time:
  items exceeding it raise `QueueError(operation="push")` client-side rather
  than surfacing as an opaque broker error. It was previously a
  declared-but-unconsumed dead config. The field requires an integer greater
  than zero (`gt=0`), so `0` is rejected during settings validation; a positive
  value smaller than a payload rejects that push client-side.

## The memory-cap knobs

Two unbounded-growth paths are now capped by default:

| Surface | Default cap | Setting | Behavior on overflow |
|---|---|---|---|
| `MemoryMembershipFilter` | 1,000,000 entries | `SCRAPY_DEDUP_MEMORY_MAXSIZE` | LRU eviction (oldest entry dropped); warn-once at threshold |
| `DelayQueueStrategy` holding heap | 100,000 items | `SCRAPY_QUEUE_DELAY_MAX_HELD` (soft cap) | Warn-once; non-positive disables. Alert on the live `queue/delay_depth` gauge to catch heap growth *before* the cap fires |

**Advanced opt-out:** pass `maxsize=None` to `MemoryMembershipFilter` (or set
`SCRAPY_DEDUP_MEMORY_MAXSIZE=None`) for unbounded growth — only do this if
you have an external memory budget; the unbounded default is a memory
foot-gun (~366 MB @ 1M entries, ~3.58 GB @ 10M).

## The operability-monitor knobs

`ScrapyStatsMonitor` surfaces three operability gauges; the two depth/rate ones
are operator-tunable, and `queue/delay_depth` is a read-only depth gauge:

| Setting | Default | Surface |
|---|---|---|
| `SCRAPY_MONITOR_BACKPRESSURE_THRESHOLD` | `1000` | Depth above which `queue/backpressure` flips on |
| `SCRAPY_MONITOR_POP_RATE_WINDOW_S` | `60.0` | Trailing window (seconds) for the pop-rate gauge: `queue/pop_rate_1m` at the default 60s, `queue/pop_rate_{N}s` when overridden; capped at 86400 s (24 h) — an unbounded window was a soft-OOM foot-gun (the pop-timestamp deque grows without eviction) |
| `queue/delay_depth` (read-only gauge) | — | Live depth of the in-process `DelayQueueStrategy` holding heap (emits via `ScrapyStatsMonitor.on_delay_depth`); refreshed on push, drain, and restore, and cleared when clear/close discards held items. A failing monitor hook is isolated from queue state. Alert here to catch delay-heap growth before `SCRAPY_QUEUE_DELAY_MAX_HELD` fires |

Both are threaded by `BackendScheduler.from_settings` → the resolved
`ScrapyStatsMonitor` (and `pop_rate_window_s` is also forwarded to
`BackendQueue`, which computes the rolling rate).

## Diagnose a stuck crawl (page on last-pop age)

The rolling pop-rate gauge (`queue/pop_rate_1m` by default;
`queue/pop_rate_{N}s` for an overridden window) is event-sampled and can freeze
at its last nonzero value when pops stop completely; it does not run a
background heartbeat. Use `queue/last_pop_epoch` as the primary liveness signal
and compute `current_epoch - last_pop_epoch` in the external monitoring system.
The epoch is updated on every pop attempt, including empty polls and backend
failures, so its age continues to grow without any new queue event or
component-owned timer. Pair it with `dupefilter/filter_saturation` and the
supporting stats below:

| Stat | What it tells you |
|---|---|
| `queue/last_pop_epoch` | Wall-clock Unix epoch of the latest pop attempt. Alert on externally computed age; unlike pop rate, this remains diagnostically useful when events stop. |
| `queue/pop_attempt_count` (legacy alias: `queue/pop_count`) | Count of pop attempts, including empty polls and backend failures. Both keys increment together while the legacy alias remains supported. |
| `queue/pop_rate_1m` / `queue/pop_rate_{N}s` | Event-sampled pop attempts/sec over the configured trailing window. Useful while events flow, but may freeze after a complete stall; do not use it alone for stall paging. |
| `errors/pop` | Backend pop failures and pop deserialization failures reported through `Monitor.on_error`; a non-zero value means the pop path is failing, not that a request was delivered. `on_error` records only operation tags matching the safe tag grammar; credential-shaped or other tags are recorded as `errors/redacted`. |
| `queue/depth` (sampled) | Depth of a backend that supports `queue_len`. `0` = empty only when a sample was available; Pulsar/RocketMQ do not emit a broker depth. |
| `dupefilter/hit_count` | Per-duplicate request count (monitor/stats.py). High + rising = dedup actively filtering. |
| `dupefilter/miss_count` | Per-newly-seen request count (monitor/stats.py). Complement to `hit_count` — rising = novel URLs still arriving. |
| `dupefilter/filter_full` | Cuckoo filter hit capacity (each occurrence increments). Non-zero = Cuckoo at capacity, degrading to passthrough. |
| `dupefilter/filter_saturation` | Fill ratio in `[0.0, 1.0]`; rises through 0.9 before `filter_full` fires and is `0.0` for unbounded filters. |
| `pipeline/storage_skipped` | Items skipped because backend has no `StorageBackend`. Non-zero on a storage-expected backend = misconfigured `SCRAPY_STORAGE_BACKEND_TYPE`. |
| `scheduler/ack_error` | Ack commit to the queue backend failed (`QueueError` on `ack`). Non-zero on a deferred-ack backend means the broker is rejecting commits; native offset/unacked/visibility semantics may redeliver the message. |
| `scheduler/nack_error` | Nack to the queue backend failed (`QueueError` on `nack`). The broker's native retry or lease-expiry behavior, if any, determines redelivery. |
| `scheduler/queue/poison_dropped` | A deterministic-invalid serialized request (including a malformed envelope identity stamp or wire `priority`) was terminally acked/dropped so it cannot pin a Kafka partition or hot-loop in a broker queue. |
| `scheduler/queue/foreign_envelope` | A validly stamped request for another project/spider was nacked or re-published for its owning consumer. |
| `scheduler/queue/empty_payload_dropped` | A broker record with a real ack token but no request payload (for example a Kafka tombstone) was terminally consumed. |
| `scheduler/queue/replacement_poison_dropped` | A retry/redirect replacement was locally invalid, so its original broker delivery was terminally consumed. |
| `scheduler/queue/volatile_replacement_rejected` | A replacement still owned an unacked broker source but its selected strategy would retain it only in process. The push was rejected before local mutation; use a backend-durable strategy/path. |
| `scheduler/dupefilter_volatile_marker` | A volatile queue push was accepted and received a lifecycle-local dedup shadow instead of a persistent marker. |
| `scheduler/dupefilter_volatile_unmarked` | A third-party atomic dupefilter lacked the optional volatile-shadow extension; the accepted local item remains deliberately unmarked and may replay. |

Differential diagnosis:

- **Queue empty + fresh last-pop epoch** → backend drained; produce more
  requests (or your scheduler is paused via backpressure — check
  `backpressure_pause_at`).
- **Queue non-empty + stale last-pop epoch** → backend-down (check
  `backend.ping()` in your logs), throttle-strategy pinned, or
  `CONCURRENT_REQUESTS=0`.
- **Queue non-empty + pop rising + items not landing** → ack path broken
  (Kafka/RabbitMQ under `CONCURRENT_REQUESTS > 1` without
  `supports_concurrent_ack`); check for the `SCRAPY_ACK_UNSAFE_CONCURRENT_REQUESTS`
  gate error at startup.
- **`dupefilter/filter_full` rising** → Cuckoo at capacity; raise
  `SCRAPY_DEDUP_CUCKOO_CAPACITY` or switch to `set` for unbounded dedup.
- **`scheduler/ack_error` or `scheduler/nack_error` rising** → the broker is
  rejecting ack/nack commits on a deferred-ack backend. Native broker redelivery
  may keep delivery moving, but duplicates rise —
  check broker connectivity/permissions and watch `dupefilter/hit_count` for the
  redelivery side-effect. If the failure follows a committed retry/redirect
  replacement, that replacement remains accepted and dedup-recorded; the source
  token stays unresolved. Broker redelivery receives another durable queue
  handoff before its own ACK, which may replay work but cannot lose the source.

## Poison payload handling

**Fix the writer for malformed requests; fix routing for valid foreign ones.**
Do not use a live `pop()` to inspect a suspect backlog. An atomic pop removes
bytes before validation, and a broker delivery may already be acknowledged by
the time `pop()` raises `SerializationError`.

| Signal | What happened | Next step |
|---|---|---|
| `scheduler/queue/poison_dropped` | The queue removed malformed bytes atomically or successfully acknowledged them. | Check a backup and rebuild affected requests from a trusted source. |
| `SerializationError` and a failed acknowledgement | The original error remains visible. The drop counter does not advance and the broker may redeliver. | Check broker connectivity and permissions as well as the producer. |
| `scheduler/queue/foreign_envelope` | The worker nacked a valid foreign delivery or republished the original bytes after an atomic pop. | Check the physical key and start the owning consumer. |

Check payload size, JSON and wire `priority` first. Invalid priority (including
`null`) takes precedence over routing. When the worker checks identity, it
accepts omitted legacy stamps only if **both** fields are absent. Otherwise it
requires [two nonempty strings](../06-guides/user-guides/migration-guide.md#queue-identity-stamps).
For requests that pass routing, check the body type, codec and request schema.

For an upgrade carrying old queued requests, drain with the old version when
possible. Unmarked legacy bodies can be ambiguous: an old raw UTF-8 body that
happens to be valid Base64 cannot be distinguished from an intermediate Base64
wire format. See [queued-request wire format](../06-guides/user-guides/migration-guide.md#queued-request-wire-format).

## Secret-bearing payloads

The JSON codec prevents code execution; it does not encrypt data. It rejects
Pydantic `SecretStr` and `SecretBytes` wrappers instead of unwrapping them. Only
a caller that explicitly unwraps to an ordinary string or bytes value (or
converts to another serializable value) can persist that data. Request meta,
request bodies, and scraped items may still contain caller-owned credentials or
personal data. Require TLS in transit, least-privilege queue/database ACLs, and
encryption at rest. Where the backend does not provide adequate at-rest
protection, encrypt the sensitive field in application code before
enqueue/store. Avoid credentials inside DSN strings: bundled URI validators
reject userinfo and credential-bearing query options, but raw caller strings
and logs can still expose a malformed or rejected value, so keep credentials in
dedicated secret fields and never log raw DSNs.

For RocketMQ, set `SCRAPY_ROCKETMQ_TLS_ENABLED=True` whenever access/secret
credentials are configured; cloud mode requires that combination. Anonymous
standalone/cluster plaintext remains available only for explicitly trusted
local deployments. Both producer and consumer use the same captured TLS,
endpoint, credential, timeout, and consumer-group snapshot for each connection
attempt.

For RabbitMQ, keep `amqp://` strictly loopback-only. Remote primary or cluster
nodes require verified TLS, and credentials must be configured outside the URL.
Confirm every node certificate covers the exact configured hostname: the
backend passes that hostname to Pika for SNI and matching. `CERT_NONE`,
`CERT_OPTIONAL`, partial client-certificate pairs, remote `guest`, and
`amqps://`-to-plaintext overrides fail before connection I/O.

## Cutting a release

**Tag only a commit that passed push CI on `main`.** Check the builds locally
before tagging. After publication, verify and install the downloaded assets,
not the files from your workstation.

1. **Bump version:** `uv version <bump>` (or edit `pyproject.toml`
   `[project] version`).
2. **Sync lockfile:** `uv lock` (verify `uv lock --check` passes).
3. **Update CHANGELOG:** move the [`Unreleased`](../../.github/CHANGELOG.md) entries
   into a new `## [X.Y.Z] — YYYY-MM-DD` section.
4. **Verify source and artifacts before publication:** run `uv run --no-sync ruff check`,
   `uv run --no-sync pytest -m "not integration"`, and
   `uv run --no-sync pytest -m "not integration" --randomly-seed=1125147632
   --cov=scrapy_extension --cov-report=term-missing
   --cov-report=json:coverage.json`, followed by the JSON gate that independently
   verifies the 95% statement and 91% branch floors. This fixed order prevents
   process-global lifecycle fixtures from making coverage order-dependent. The
   CI gate and `tools/evaluate_ci_evidence.py` compare coverage by integer
   cross-multiplication (`covered * 100 >= total * floor`), so binary
   floating-point rounding cannot promote a just-below ratio to the floor. Run
   the gate before `uv build --clear`. Use a clean release checkout: the build
   clears `dist/`. Stop if the manifests disagree, even when the build succeeds.

   ```bash
   set -euo pipefail
   uv run --no-sync python tools/evaluate_ci_evidence.py --coverage coverage.json
   uv build --clear
   uv run --no-sync python tools/verify_dist_manifests.py dist
   shopt -s nullglob
   wheels=(dist/*.whl); sdists=(dist/*.tar.gz)
   test "${#wheels[@]}" -eq 1
   test "${#sdists[@]}" -eq 1
   wheel="${wheels[0]}"; sdist="${sdists[0]}"
   (cd dist && shasum -a 256 "${wheel##*/}" "${sdist##*/}") | tee dist/SHA256SUMS
   ```

   **Check the two filenames in `SHA256SUMS`.** The verifier accepts basenames
   only, not paths starting with `dist/`. The subshell keeps `$wheel` and
   `$sdist` usable from the checkout root for local testing. These are **local
   build outputs**; step 7 installs only the downloaded release assets.

   In fresh virtual environments, install those exact `$wheel` and `$sdist`
   artifacts and import the package + one backend. Confirm `__version__` is
   `X.Y.Z`. The wheel must contain only the runtime package (including
   `py.typed`) and distribution metadata/license; the sdist must additionally
   contain the root README/license, public docs, examples, tests, root
   `conftest.py`, `uv.lock`, `tools/`, the `.github` audit-waiver policy,
   every evidence fixture it names, and workflow files. If verification fails,
   check the version in both filenames, the wheel's `.dist-info` directory and
   the sdist's single root before changing packaging rules. Confirm local state (`.claude*`,
   `.codegraph`, `.cursor`, `.omc`, `.sisyphus`, `.swarm`, `.mcp.json`,
   `*.rvf*`), nested virtual environments (`.venv*`, `venv`), local databases,
   coverage/benchmark/cache output
   (`coverage.json`, `coverage.xml`), archived audits and `docs/superpowers`,
   credentials, and editor state (`.DS_Store`) are absent from both. Render the
   wheel `METADATA` description and verify every
   non-anchor README link is an absolute web URL. For live backends, set
   `SCRAPY_TEST_INTEGRATION=1`, the relevant `SCRAPY_TEST_*` variables, and keep
   socket access loopback-only with
   `--allow-hosts=localhost,127.0.0.1,::1`.
5. **Tag:** `git tag vX.Y.Z` and push the tag after all verification succeeds.
6. **The tag creates the release:** that push runs
   [`release.yml`](../../.github/workflows/release.yml). Before publication:

   - **Version and build:** the tag must match `[project] version` in
     `pyproject.toml` and the wheel and sdist filenames. The workflow builds
     the commit twice, checks the manifests as in CI and compares both
     `sha256sum` passes.
   - **Provenance:** the workflow attests the wheel, sdist and `SHA256SUMS`,
     verifies the attestations against this commit and tag ref, and confirms
     the tag still points to the same commit.
   - **CI evidence:** the exact commit needs a completed successful `push` run.
     A PR or merge-ref run alone does not qualify. Any completed non-success
     from any event blocks release. The workflow checks every page of CI runs.
     If counts change or pages are incomplete, recheck the run history before
     retrying. At GitHub's 1,000-result search limit, the workflow stops rather
     than accepting potentially incomplete evidence.

   Only then does the workflow create the GitHub Release for `vX.Y.Z` with
   those three files attached. Do not rebuild, replace, or add artifacts after
   inspection. Nothing is published to a package index: the GitHub Release is
   the delivery channel, and a tag push is the only way to create one.
7. **Verify the released install:** download the release assets to a fresh
   directory, verify their provenance
   ([below](#verify-an-artifacts-provenance)), then in a fresh venv install
   **those downloaded files** — never the local `$wheel`/`$sdist` from step 4 —
   and import the package + one backend; confirm `__version__` matches.

For the stability commitment each release makes, see
[`STABILITY.md`](../../.github/STABILITY.md).

## Verify an artifact's provenance

Every wheel, sdist, and `SHA256SUMS` file attached **by the release workflow**
carries a build-provenance attestation that the release workflow signed through
GitHub's OIDC identity. A release created by hand, outside
[`release.yml`](../../.github/workflows/release.yml), can carry assets that no
workflow attested: treat a file with no verifiable attestation as unreleased
rather than assuming the sentence above covers it. Verify the exact bytes you
downloaded before you install or deploy them:

```bash
gh attestation verify scrapy_extension-X.Y.Z-py3-none-any.whl \
  --repo azwpayne/scrapy-extension \
  --signer-workflow azwpayne/scrapy-extension/.github/workflows/release.yml
```

Run the same command for the `.tar.gz` and for `SHA256SUMS`. A successful
verification prints the provenance statement it matched; add `--format json`
for the machine-readable form. The command exits non-zero when the file's bytes
do not match any attestation, when the attestation was signed by a different
workflow, or when no attestation exists for that file at all.

The `--signer-workflow` value is the whole binding, not a hint: the verifier
accepts only an attestation whose signing certificate names that workflow path
at that ref in that repository, so an attestation minted by any other workflow
in this repository — including `ci.yml`, whose attestations cover ordinary
build evidence — is rejected by the documented command. Pin the exact path when
you automate verification; omitting `--signer-workflow` widens the trust
decision to "any workflow in the repository".

One caveat belongs to PR runs rather than to releases: on a `pull_request` event
the attested source digest is the pull-request merge commit (`refs/pull/N/merge`)
— ephemeral, rebuilt whenever the PR changes, and never the PR head SHA — so a
`--source-digest` binding names a durable commit only for tag releases, where it
is the tagged commit; verify released artifacts rather than PR-minted ones, and
do not read the PR-run digest as an identity for the PR's head commit.

**Operational meaning of a failure: do not deploy.** A failed verification is
not a checksum disagreement to retry against the same file. Delete the
download, fetch it again from the release page, and verify again. If it still
fails, treat the release as compromised: pin the previous release, open an
issue, and keep the artifact out of every environment until the discrepancy is
explained.

CI enforces the same check on the build it produces: the
`Verify · artifact provenance` job downloads the lifecycle evidence, runs
`gh attestation verify` for the wheel, the sdist, and `SHA256SUMS`, and
cross-checks every attested `sha256` digest against `dist/SHA256SUMS`. Stage
`4 / Confirm` requires that job to succeed, so a build whose provenance cannot
be verified cannot reach `5 / Accept`. Fork and Dependabot pull requests skip
both the attestation and that job, because those tokens can neither mint nor
read attestations.

### What the trust statement covers, and what it does not

Trust statement: release artifacts are **SLSA Build Level 2**. The build runs on
a GitHub-hosted runner, and its provenance is signed with the workflow's OIDC
identity, so the attestation binds these exact bytes to this repository, this
workflow, and this tag.

Limitation, stated plainly: the build and the attestation run in the same job
on a shared hosted runner. This is **not SLSA Build Level 3**, and it does not
prove that the build was isolated from other jobs on that runner. It proves
what was built and which workflow vouched for it; it does not prove that no
other process on the machine could have touched those bytes. Treat it as a
strong provenance-and-identity signal, not as hermetic-build evidence.
