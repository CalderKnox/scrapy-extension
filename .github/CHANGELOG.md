# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### At a glance

**Check configuration and persisted state before replacing workers.** This
update rejects settings that earlier versions ignored. A worker that starts
successfully can still miss the existing backlog if its queue names changed.

| Who | Before rollout | Details |
|---|---|---|
| Operators | Use Python 3.11+ and `Scrapy>=2.20.0,<3`. Validate topology and TLS settings and check for removed options. | [Breaking changes](#breaking) · [Security](#security) · [Removed](#removed) |
| Teams with queued work | Match physical keys and snapshot owners. Check custom producers and the backlog for incomplete, null or empty identity stamps before starting workers. | [Compatibility](#compatibility-and-upgrade) · [Queue identity checks](../docs/06-guides/user-guides/migration-guide.md#queue-identity-stamps) |
| MongoDB operators | Upgrade consumers before resuming queues with UUID-tagged payloads. Check unique indexes and verify the target after a failed delete. | [Rollout](../docs/06-guides/user-guides/migration-guide.md#mongodb-rollout) · [Write conflicts](../docs/05-runbooks/runbook.md#diagnose-mongodb-write-conflicts) · [Deletion outcomes](../docs/05-runbooks/runbook.md#verify-mongodb-deletions) |
| Direct backend callers | Keep existing built-in `bytes`. If a subclass supplies different content, serialize that content explicitly before the call. | [Which payloads need attention?](../docs/06-guides/user-guides/migration-guide.md#direct-backend-payloads) |
| Spider and plugin authors | Separate download acknowledgement from item durability. Check which operations the selected backend supports. | [Public API additions](#added) · [Backend matrix](../docs/07-reference/backend-matrix.md) |
| Release maintainers | Verify the wheel and source archive together before tagging. Test the downloaded release, not a local rebuild. | [Changed](#changed) · [Release procedure](../docs/05-runbooks/runbook.md#cutting-a-release) |

**What changes without a data migration:**

- **[Per-item byte limits](../docs/06-guides/user-guides/migration-guide.md#per-item-byte-limits):**
  drain larger requests before lowering the queue limit. A consumer can
  acknowledge an oversized delivery before it knows which spider owns it.
- **[Strategy snapshots](../docs/06-guides/user-guides/migration-guide.md#strategy-snapshots):**
  keep working checkpoints. For Elasticsearch, check the **whole manifest key**
  against the 256-byte limit, not just the queue name. Smaller chunks won't
  shorten the key.
- **[Queue timeouts](../docs/05-runbooks/runbook.md#timeout-ownership):** backend
  setup and lock waits now count against timed work-stealing, throttled and SQS
  pops. Priority scans and delayed publication also reduce the remaining wait.
  Keep driver timeouts in place: a pop deadline cannot interrupt a backend call.
- **[MongoDB queues](../docs/05-runbooks/runbook.md#diagnose-mongodb-pops):**
  match producer and consumer names exactly, including case. An empty pop
  can leave malformed records in place. Inspect them before clearing.
- **[Redis maintenance](../docs/05-runbooks/runbook.md#clear-redis-data):**
  pause writers and verify the namespace and prefix before clearing storage.
  If a clear fails, check what remains before retrying. Earlier deletions
  are not rolled back.
- **[Redis queue recovery](../docs/05-runbooks/runbook.md#diagnose-redis-pops):**
  a stale entry no longer hides the next available payload. A cleanup-limit
  error means members remain. A lost reply means a delivery may already have
  been consumed. Check which happened before polling again.
- **[RabbitMQ deliveries](../docs/05-runbooks/runbook.md#clear-a-rabbitmq-queue):**
  keep a token for each overlapping delivery. Settle outstanding work before
  clearing. Never retry a tokenless acknowledgement on a replacement channel.
- **[SQS maintenance](../docs/05-runbooks/runbook.md#clear-an-sqs-queue):** stop
  all writers before clearing. Amazon SQS purges in-flight messages too. Allow
  the full minute after the request, even if interrupted.
- **[Delivery and shutdown](#fixed):** Kafka ignores another backend's delivery
  token. Timed work stealing resumes at the first missed peer. A queued close
  stops new pipeline work.
- **[Installation and release](#changed):** optional-dependency errors point to
  source checkouts and GitHub Release wheels. Verification rejects mismatched
  artifact roots, incomplete policy evidence and malformed checksum manifests.

### Breaking

Resolve startup errors before deploying. For a persistent crawl, also check
[storage keys](#storage-and-redis-keys) and [delivery behavior](#queues-and-delivery)
before allowing a new worker to consume the backlog.

#### Platform and configuration

- **Direct constructors require a positive built-in `int` for byte limits.**
  Pass `max_item_bytes` to `BackendQueue` or `BackendPipeline` and
  `queue_max_item_bytes` to `BackendScheduler`. Invalid values now raise
  `ValueError` before setup. Previously, `NaN` could disable the check and
  zero could cause every nonempty delivery to be discarded. Scrapy settings
  still accept canonical decimal text.
- **Mode-scoped topology settings now fail closed.** Kafka
  `cluster_brokers` requires `mode='cluster'` and
  `confluent_bootstrap_servers` requires `mode='confluent'`; MongoDB
  `replica_set_members` and `replica_set_name` require `mode='replica_set'` and
  `mongos_routers` requires `mode='sharded_cluster'`; RabbitMQ `ha_mode`,
  `ha_params`, and non-default `ha_sync_mode` require
  `mode='mirrored_queues'`; Elasticsearch `cloud_id` requires
  `mode='cloud'`. These inputs were previously accepted and silently ignored
  by the selected mode. Connection-snapshot revalidation enforces the same
  rules, so mutating a settings model after construction cannot bypass them.
- **Platform, dependency, and package compatibility.**
  - **Python 3.10 is no longer supported.** `requires-python` is now `>=3.11`.
    Python 3.10 reached upstream end-of-life on 2026-10-01, and the fixed
    dnspython 2.9.x and filelock 4.3.0 releases required by the dependency audit do
    not support it. The CI matrix covers 3.11–3.14, and the local `poe`
    matrix adds 3.14t.
  - **`JSONSerializer` now rejects Pydantic `SecretStr` and `SecretBytes`.**
    These wrappers previously became recoverable queue/storage payload values.
    Explicitly encrypt a value before serialization, or intentionally unwrap it
    only after accepting the persistence risk.
  - **Unknown bundled-backend settings now fail fast.** Nested extras and typoed
    flat/environment names under a selected backend prefix raise
    `ConfigurationError` (a nearest-name suggestion is included only for
    allowlisted non-sensitive names) instead of silently falling back to
    defaults. Direct settings-model construction keeps Pydantic type/range/enum
    `ValidationError`; component and connection-manager startup rebuilds
    configuration failures as `ConfigurationError`.
  - **`SCRAPY_BACKEND_TYPE` validation now raises `ConfigurationError`, not
    pydantic `ValidationError`.** Unknown backend-type values (and 3rd-party
    strings not present in the registry) raise the project's `ConfigurationError`
    with `setting_name='SCRAPY_BACKEND_TYPE'`. Operators with
    `except ValidationError` handlers for bad backend types must switch to
    `except ConfigurationError` (or the broader `except BackendError`).
    **Additive:** registered 3rd-party backend strings (entry-point group
    `scrapy_extension.backends`) are now ACCEPTED at the Settings layer — they
    were previously rejected as `ValidationError`, contradicting the documented registry contract.
  - **RocketMQ backend rewritten against apache `rocketmq-python-client` 5.1.1 gRPC** (#15/#44).
    The prior backend's `connect()` imported fictional API paths
    (`rocketmq.consumer.SimpleConsumer`, `rocketmq.endpoint.Endpoint`, …) matching
    no released client — lazy-import hid this since inception; it had never
    connected to any broker. The rewrite targets the apache pure-Python gRPC
    client. **BREAKING supply-chain change**: the `[rocketmq]` extra now installs
    `rocketmq-python-client>=5.1.1` (was `rocketmq-client-python`, the unmaintained
    ctypes wrapper). The two install to the same `site-packages/rocketmq/`
    namespace and **cannot coexist** — existing installs require a clean reinstall
    (`uv sync --reinstall` / fresh venv). The broker must run with
    `--enable-proxy` and `SCRAPY_ROCKETMQ_NAMESRV_ADDRESS` now means the gRPC
    PROXY endpoint (`host:8081`), not the legacy NameServer (9876). Topics are
    **not** auto-created via the gRPC path by default — see the README "Topic
    creation" subsection (`enableAutoTopicCreation` in `rmq-proxy.json` or
    `mqadmin updateTopic`). Two real production bugs fixed in the rewrite:
    `is_connected()` was calling `is_running()` (a bool **property**, not a
    method) → every push/pop raised "Not connected". Poll wait and processing
    invisibility are now separate controls: `timeout` changes only the receive
    wait, while `SCRAPY_ROCKETMQ_INVISIBLE_DURATION` (default 300s, minimum 10s)
    owns the delivery lease. Deferred-ack semantics are preserved: `pop` returns
    the body without acking; the caller acks via `ack(token=msg)`.

#### Transport and credentials

- **Remote anonymous plaintext is fail-closed across Redis, MongoDB,
  Elasticsearch, Kafka, Pulsar, and RocketMQ.** Non-loopback plaintext now
  requires the backend's exact `ALLOW_REMOTE_PLAINTEXT=True` trusted-network
  override; the former warning-only transition is over. Loopback development
  remains available. Authenticated plaintext is preserved only for direct,
  literal-loopback standalone Redis and MongoDB development connections. Remote
  authenticated Redis and MongoDB connections require verified TLS; the remote
  plaintext override never weakens credential transport requirements.
- **Redis discovery-mode loopback seeds no longer exempt anonymous
  plaintext.** Sentinel and Cluster can resolve non-loopback masters/shards,
  so loopback seed addresses now require
  `SCRAPY_REDIS_ALLOW_REMOTE_PLAINTEXT=True` (or TLS) for anonymous plaintext,
  matching the discovery-nonlocality rule already used for authenticated
  connections; direct standalone loopback Redis (and its deprecated
  primary-only `master_slave` alias) is unchanged.
- **Remote TLS verification can no longer be disabled anonymously.** Redis
  requires hostname checks, Elasticsearch requires certificate verification,
  and Pulsar requires certificate and hostname verification for non-loopback
  TLS endpoints. MongoDB, Elasticsearch, and Pulsar now reject TLS material or
  controls ignored by their selected mode/scheme. RocketMQ exposes no custom CA
  controls in its supported SDK; only its existing TLS switch can be enforced.
- **Standalone SQS and DynamoDB remote HTTP endpoints are fail-closed.**
  Loopback LocalStack remains available, while non-loopback HTTP requires the
  backend's exact `ALLOW_REMOTE_HTTP=True` trusted-network override. Explicit
  credentials are never permitted over remote HTTP, even with the override;
  cloud custom endpoints remain HTTPS-only. Each generation immutably captures
  its validated endpoint policy.
- **Redis deployment-mode inputs now match effective SDK behavior.** Cluster
  rejects `db != 0` instead of silently using DB0. `master_slave` remains only
  as a deprecated primary-only alias; its historical `replicas` and
  `read_from_replicas` inputs are deprecated and now require empty/false rather
  than pretending to route stale reads. Redis node lists accept only strict
  `host:port` / `[IPv6]:port` syntax; scalar ports reject coercive bool, float,
  bytes, sign, separator, and whitespace forms; and ambiguous legacy numeric
  IPv4 spellings must be written as canonical dotted quads. Scheme, userinfo,
  path, query, and control-character forms fail without retaining the address.
  Non-selected topology inputs, the historical `masters` input, and Cluster
  redirect budgets above 100 now fail instead of being ignored. Supplying TLS
  certificate material while TLS is disabled also fails instead of silently
  opening plaintext. See the migration guide before carrying an old mode
  configuration into the next pre-1.0 minor release.
- **Kafka authentication is now mechanism-complete.** SASL transports require
  an explicit mechanism; PLAIN/SCRAM require a non-empty username/password
  pair, while GSSAPI preserves ambient Kerberos and rejects ignored PLAIN
  fields. OAUTHBEARER now fails fast because no token-provider setting exists.
  Empty Confluent keys/secrets can no longer fall through to SDK plaintext
  defaults, credentials in non-Confluent modes are no longer silently ignored,
  and post-construction credential mutation is rechecked before client I/O.
- **Pulsar `auth_token` now requires fully verified TLS.** Authenticated
  settings require `pulsar+ssl://`, `allow_insecure_connection=False`, and
  `tls_validate_hostname=True`; an empty/blank token is rejected. Service URL
  userinfo is forbidden so credentials cannot be retained in config or logs.
  Operators using token auth must fix the broker certificate/service hostname
  rather than use either TLS validation escape hatch.
- **Pulsar TLS now validates broker hostnames by default.** The backend now
  translates its public compatibility fields to the real pulsar-client
  `tls_*` constructor keywords; the previous names made every TLS client
  construction fail. New setting `SCRAPY_PULSAR_TLS_VALIDATE_HOSTNAME=True`
  also closes the SDK's insecure default. Unauthenticated local deployments may
  set it to `False` only as an explicit development compatibility escape hatch;
  token authentication cannot. Each client generation now uses one validated,
  repr-redacted snapshot for client and subscription construction, and public
  startup tracebacks suppress driver text. Service URLs are normalized to the
  SDK's case-sensitive scheme and single-prefix cluster syntax; see
  [`docs/06-guides/user-guides/migration-guide.md`](../docs/06-guides/user-guides/migration-guide.md).
- **Remote Memcached plaintext is now explicit.** Memcached exposes neither
  authentication nor transport encryption through this backend, so a
  non-loopback host now requires
  `SCRAPY_MEMCACHED_ALLOW_REMOTE_PLAINTEXT=True`. Enable it only across an
  isolated trusted network. Connection values are revalidated into one
  immutable snapshot, a client is not published until `stats()` succeeds,
  repeated connect is idempotent, and startup errors suppress driver text.
- **Memcached mutations now wait for server replies.** pymemcache defaults to
  `default_noreply=True`, which reports `True` after sending a command without
  reading `STORED`, `DELETED`, or an error. The backend now constructs every
  client generation with `default_noreply=False`, so store/delete/global-clear
  success reflects a parsed server response; ambiguous transport failures raise
  the existing typed storage error.
- **Authenticated RocketMQ connections now require TLS.** New setting
  `SCRAPY_ROCKETMQ_TLS_ENABLED` is passed to both the Producer and
  SimpleConsumer gRPC clients. Any explicit access/secret key must be a complete
  non-empty pair and implies TLS; cloud mode always requires both credentials
  and TLS. Connection setup now revalidates one coherent value snapshot and
  repr-redacts SDK-bound credentials and sanitizes public startup failure text.
  Anonymous standalone/cluster deployments retain the existing plaintext
  default.
- **Redis `ssl_enabled=True` now requires `ssl_cafile`.** `RedisSettings(
  ssl_enabled=True)` rejects a missing `ssl_cafile`. TLS
  without a pinned CA is vulnerable to MITM; operators who previously relied
  on the system CA store must now pass an explicit `SCRAPY_REDIS_SSL_CAFILE`.
  Sentinel discovery now inherits the same TLS/CA/hostname/client-certificate
  policy instead of silently using plaintext control connections. Client cert
  and key must be configured together; Redis startup errors no longer include
  raw driver text, while SDK-bound passwords are repr-redacted.
- **RabbitMQ remote connections now require verified TLS.** Plaintext AMQP is
  limited to loopback-only endpoint sets; one remote primary or cluster node
  requires `ssl_enabled=True` and `CERT_REQUIRED`. Each Pika `SSLOptions`
  instance now receives the actual node hostname for SNI/certificate matching,
  client certificate/key files must be paired, and the remote `guest` user is
  rejected. AMQP URL userinfo is no longer accepted—use the explicit username
  and password fields—and an `amqps://` URL cannot be downgraded by an explicit
  false TLS flag. Connect-time validation uses one repr-redacted snapshot and
  public startup tracebacks suppress raw driver text.

#### Storage and Redis keys

- **Redis now uses a namespaced, domain-separated physical-key layout.** Queue,
  set, and storage operations no longer address legacy raw keys. The default
  namespace is `scrapy-extension`; independent applications sharing a Redis
  database must choose distinct `SCRAPY_REDIS_NAMESPACE` values. There is no
  implicit legacy fallback because it could read or delete another
  application's key. Drain or explicitly migrate persistent data before
  upgrading; see [`docs/06-guides/user-guides/migration-guide.md`](../docs/06-guides/user-guides/migration-guide.md).
- **Redis clients and namespaces now belong to immutable connection
  generations.** While a generation is published, `connect()` is idempotent
  instead of replacing its client; use `disconnect()` / `connect()` after a
  failed health probe or to apply changed connection-used endpoint,
  credential, TLS, mode, or namespace values. Candidates remain private
  through their health check, and disconnect fences both in-progress and
  already queued connection intents. Every bundled queue, set, storage, and
  health operation leases one client and namespace snapshot. Teardown stops
  timed polling but preserves payloads received from in-flight commands.
  Admitted commands drain before the data client and all Sentinel discovery
  clients close. After teardown, only a new operation can reconnect lazily.
  Direct Redis pop now rejects booleans, negative, non-finite,
  non-numeric, and overflowing timeout values before lazy connection. A failed
  SCAN/DELETE storage clear is explicitly reported as possibly partial. The raw
  `client` property remains a point-in-time compatibility escape hatch and is
  not protected after it returns. Sentinel pools now receive the configured
  connection cap, and the cluster coverage setting is mapped to redis-py's
  supported `require_full_coverage` parameter.
- **Redis data commands no longer receive automatic SDK transport retries.**
  Across the supported redis-py 8.x range, the deprecated
  `retry_on_timeout=False` flag does not reliably remove `TimeoutError` from
  the default retry policy; a lost response could therefore replay an already
  committed Lua push or pop. Standalone, master-slave, Sentinel-master, and
  Cluster data clients now receive a fresh zero-replay policy that still runs
  redis-py's failed-connection cleanup before raising the existing typed
  backend error. This prevents a hidden replay after an outcome-ambiguous
  connection, write, or response failure but does not remove ambiguity or roll
  back the first attempt. Server-confirmed non-execution paths such as
  NOSCRIPT and Cluster MOVED/ASK/TRYAGAIN retain their protocol continuation.
  redis-py couples ClusterDown/SlotNotCovered recovery to the same outer retry
  count, so those two errors now fail fast while MOVED/ASK/TRYAGAIN routing is
  unchanged. The Stable
  `SCRAPY_REDIS_RETRY_ON_TIMEOUT` input retains its historical default and both
  values remain parseable for compatibility, but it is deprecated, ignored by
  the data plane, and emits `FutureWarning` when explicitly supplied. Remove it
  from configurations rather than replacing it with manager connection-retry
  settings. `SCRAPY_REDIS_SENTINEL_RETRY_ON_TIMEOUT` now controls only
  read-only discovery and permits at most one immediate SDK retry per control
  request after a timeout when enabled. This Retry policy does not retry
  authentication failures, although Sentinel may continue to another
  configured endpoint; manager-level connection attempts remain separate.
- **Redis queue, set, and storage operations now enforce binary payloads before
  I/O.** Direct `push()`, `add()`, `remove()`, `contains()`, and `store()` calls
  reject text, integers, bytearray, memoryview, and other non-`bytes` values
  with `TypeError("item must be bytes")` or `TypeError("data must be bytes")`.
  Redis no longer silently encodes values that the byte-oriented public
  interfaces would reinterpret. Existing keys, members, and TTLs require no
  migration.
- **Memcached and DynamoDB reject nonbinary writes before I/O.** `store()`
  raises `TypeError` instead of letting Memcached stringify a value or
  DynamoDB persist an attribute that `retrieve()` cannot read. Both still
  accept `bytes`, `bytearray`, and `memoryview`. A subclass can no longer
  substitute different bytes through `__bytes__` or `__buffer__`. Explicit
  views still store only the selected bytes.
- **Storage TTL inputs and results are uniform across all five backends.** Direct
  `StorageBackend.store` calls accept only `None` or a positive integer number
  of seconds; zero, negatives, floats, and booleans now raise `ValueError`.
  `ttl()` returns a non-negative integer or `None`; Redis/MongoDB/ElasticSearch/
  DynamoDB no longer expose backend-specific `-2`, `-1`, or expired `0`
  sentinels. `SCRAPY_PIPELINE_TTL=0` remains the pipeline-level permanent-value
  shorthand and is normalized to `None`.
- **Memcached global clear is disabled by default.** Because Memcached cannot
  scope deletion to this extension, `clear_storage(None)` now raises
  `NotImplementedError` unless `SCRAPY_MEMCACHED_ALLOW_FLUSH_ALL=True`.
  Prefix clearing remains unsupported. Enabling the flag issues server-wide
  `flush_all` and is intended only for dedicated instances.
- **Memcached client operations are now single-socket safe.** Storage calls,
  health probes, and disconnect were initially serialized around pymemcache's
  ordinary client so concurrent callers could not consume each other's
  responses. A disconnect fences an in-progress private connection probe,
  preventing later resurrection. `allow_flush_all` is an exact,
  connection-generation-scoped capability, and a non-successful flush reply
  raises `StorageError`. The serialization was later replaced by per-thread
  clients (see the Memcached transactions entry above).
- **MongoDB mutations now require an acknowledged write concern.** `w=0`,
  negative or boolean values, and unsupported write-concern strings fail at
  settings construction and again before client I/O. Supported values are a
  positive integer or `"majority"`; numeric environment text is normalized to
  an integer. Negative and boolean write timeouts are also rejected.
- **MongoDB capability domains now require distinct collections.** Queue, set,
  and storage collection names must be pairwise distinct at settings
  construction and are revalidated from one immutable per-connect snapshot
  before client I/O. Each physical collection receives a durable reserved
  capability-domain marker, so independently configured components and
  processes cannot claim the same collection for different roles. Replicated
  marker claims use an isolated primary/majority read and majority write fence,
  independent of the business write concern. A storage-wide clear preserves
  that marker but deletes every other document; an old mixed collection could
  therefore lose queue or set documents (including dedup fingerprints) and
  must be split before upgrading.
- **DynamoDB Session/Resource/Table handles now belong to one generation.**
  Every candidate owns a private boto3 Session instead of the process-wide
  default. A live `connect()` is idempotent and candidates are published only
  after the table reaches a data-plane-usable state. Disconnect fences
  in-progress and queued connect attempts, drains admitted storage operations
  and table creation, and closes the retired botocore client. Independent
  data-plane calls use the thread-safe low-level client and may overlap; the
  clear barrier remains exclusive, while paginated clear and lazy TTL cleanup
  stay on their issuing table. Settings mutations take effect only after an
  explicit `disconnect()` / `connect()`.
- **DynamoDB ambient custom endpoint URLs are now ignored.**
  Every private Resource receives botocore's
  `ignore_configured_endpoint_urls` guard. Ambient `AWS_ENDPOINT_URL`,
  `AWS_ENDPOINT_URL_DYNAMODB`, and shared-config custom endpoints can no longer
  bypass cloud-mode HTTPS validation; the normal credential provider chain and
  FIPS/dual-stack endpoint selection remain available.
- **DynamoDB clear now reports a non-transactional, possibly partial
  outcome.** Clear walks its strongly consistent Scan and sends one
  revision-conditioned `DeleteItem(ALL_OLD)` per observed row, validating the
  returned old-item identity; each delete RPC is bounded only by botocore's
  own configured retries and network timeouts. Clear raises
  `StorageError(operation="clear_storage", key=None)` on a lost revision
  condition (concurrent write), a malformed Scan or conditional delete
  response, a repeated pagination cursor, or an SDK failure. An error may
  follow accepted deletes and no rollback is attempted; callers must treat it
  as a possibly partial clear and rerun it as a new convergent pass. Success
  means every row observed by that Scan was conditionally deleted, not that an
  externally written table is empty.
- **Memcached / DynamoDB / MongoDB storage ops now RAISE `StorageError`
  instead of returning a silent sentinel.** A failed `store()` previously
  returned `None` (memcached/dynamodb) — the item pipeline believed the item
  was stored (data-loss contract bug). Failed ops now raise
  `StorageError(BackendError)` so `except BackendError` catches them
  uniformly. Code that swallowed the sentinel must now
  handle the exception; the prior behavior was a silent data-loss bug.

#### Queues and delivery

- **Serialize items to `bytes` before calling `push()`.** All eight bundled
  queue backends now reject other types with `TypeError("item must be bytes")`
  before connecting, creating a queue or topic, or publishing. If you pass a
  `bytearray` or `memoryview`, convert it to `bytes` first. This check does not
  change the wire format or require a backlog migration. See
  [Direct queue payloads](../docs/06-guides/user-guides/migration-guide.md#direct-queue-payloads).
- **Cuckoo item-level deletion is now fail-safe unsupported.** Calling
  `CuckooMembershipFilter.remove()` now raises `NotImplementedError` without
  mutating the filter. The former behavior could delete a resident item when an
  arbitrary, never-inserted item had the same fingerprint and bucket pair,
  creating a false negative. Bundled `BackendDupeFilter` failed-push
  compensation now retains the Cuckoo marker and grants the same bounded,
  concurrent one-shot retry allowance used by Bloom filters. To migrate direct
  callers, use `clear()` for an intentional whole-filter reset or choose an
  exact `memory`/`set` strategy when item-level removal is required. Cuckoo
  state is process-local, so existing tables require no persisted-state drain
  and disappear when old workers stop; successful insertion, `FilterFull`, and
  wire behavior are unchanged.
- **Fan-out queue strategies now default to versioned `v2` physical names.**
  `priority` and `work_stealing` previously published colon-delimited physical
  names (`{queue}:p{n}` / `{queue}:{worker}`); their default is now the
  versioned `scrapyext-v2-…` digest namespace, which cannot alias another
  fan-out strategy or a literal `passthrough` queue such as `jobs:p0`. There is
  **no dual-read**: after upgrading, a settings-driven deployment on a
  legacy-colon backend (redis, mongodb, elasticsearch, pulsar, rabbitmq)
  immediately reads and writes the new physical queues, and backlog left in the
  old colon-named queues is never read again. To drain an existing backlog,
  stop every producer and consumer, set `SCRAPY_QUEUE_NAME_GENERATION="legacy_v1"`
  (the validated knob that selects the old names; default `v2`), drain the old
  physical queues to the agreed empty state, stop the drainers, then remove the
  setting and restart the full worker group on `v2`. The drain knob has two
  explicitly excluded surfaces: strict topic/queue-name backends such as SQS
  are not in the legacy-colon set, so `legacy_v1` is a no-op there — the
  strategy keeps reading and writing the `v2` names and a one-time warning is
  logged when `legacy_v1` is requested; and pre-flip hash names
  (`scrapyext-<ns>-<blake2s16>`, including the `scrapyext-worker-<digest>`
  names used by colon-bearing discriminator identities) are unreachable under
  both knob values and must be located and drained manually by the old name
  format. Never mix generations: a
  mixed fleet splits one logical backlog across two physical namespaces.
  Colon-bearing worker IDs also change destination under `v2` — and never
  return to the colon layout under `legacy_v1`, which hashed them away even
  before the flip; keep worker IDs
  stable across the migration. See
  [`docs/06-guides/user-guides/migration-guide.md`](../docs/06-guides/user-guides/migration-guide.md).
- **Pulsar and RocketMQ queue depth is explicitly unsupported.** Their
  `queue_len()` methods raise `NotImplementedError` instead of returning false
  zero, so scheduler idle detection remains conservative. Callers that treated
  zero as empty must handle the unsupported signal.
- **`priority` and `work_stealing` are rejected with Kafka and RocketMQ.** Those
  backends' single consumers cannot isolate a scan to one strategy-created
  physical topic; the previous combinations could rebalance, consume from the
  wrong topic, or invalidate ack correlation.
- **Return Kafka acknowledgement tokens to the issuing backend instance.**
  Each token also identifies a consumer generation, assignment epoch and
  delivery attempt. A rebalance, topic subscription switch, or successful nack
  retires that attempt. A late callback holding the old token can no longer commit
  a same-offset redelivery, and token-based pop no longer populates the legacy
  bare-commit slot.
- **Kafka `clear_queue()` is explicitly unsupported.** The former asynchronous
  topic delete/immediate recreate sequence could report success before deletion
  propagated, delete newly accepted work, or reuse old consumer-group offsets
  against the replacement topic. It now raises `QueueError` before admin I/O
  (parity with Pulsar/RocketMQ `clear_queue()`); perform a stopped,
  operator-controlled drain/reset instead. Topic creation also checks
  the admin response's per-topic error code before caching success.
- **Kafka queue publication now requires broker acknowledgement.** `acks=0`
  and unsupported acknowledgement values fail before SDK I/O; use `1` or the
  reliable default `"all"`. Newly created topics now receive the configured
  `retention.ms` and `min.insync.replicas`, invalid min-ISR/replication pairs
  fail fast, and the two public partition-count settings must agree because
  queue priority maps directly to physical partitions. Existing topics remain
  operator-managed; their policy is verified and a mismatch fails instead of
  being silently reconfigured or ignored.
- **Kafka queue depth now measures consumer-group backlog conservatively.** It
  subtracts committed offsets rather than fetched positions, so in-flight
  unacknowledged records remain pending. A fresh group follows the configured
  `auto_offset_reset`: `earliest` sees existing records, `latest` begins at the
  end, and `none` raises instead of faking an empty queue. Depth metadata calls
  are serialized with poll/ack/nack on the non-thread-safe consumer.
- **RocketMQ acknowledgement tokens now have one terminal outcome.** Concurrent
  ack/nack calls for the same delivery are serialized across the broker RPC, so
  only one can succeed. A failed broker call restores the token to a retryable
  local state instead of consuming it locally. Token-aware pops no longer also
  populate the legacy last-delivery slot, which could bypass this state machine.
- **RabbitMQ `clear_queue()` now rejects in-flight deliveries.** Rabbit's purge
  excludes unacknowledged messages, which could previously be nacked after a
  successful clear and resurrect pre-clear work. Exact per-queue pending counts
  now block purge until every local delivery is acked/nacked, or until a
  disconnect lets the broker requeue it for a post-reconnect purge. A pending
  delivery on another queue does not prevent the purge, but operations on the
  same channel still serialize. Token-aware pops do not fill the legacy slot.
- **RabbitMQ connections now have explicit generations.** Calling `connect()`
  on a healthy backend is idempotent instead of replacing and leaking the live
  Pika session. Connection candidates remain private until fully prepared;
  failed or disconnect-fenced candidates close locally and cannot erase or
  resurrect a healthy generation. Replacing an unhealthy session closes its
  handles before constructing the successor so broker-unacknowledged work can
  be recovered. Queue durability, auto-delete, exclusivity, maximum priority,
  and publication mode are frozen at connect, and settings changes take effect
  only after `disconnect()` / `connect()`.
  A timed pop fails if teardown or reconnect changes generations instead of
  silently continuing on the replacement channel.
- **SQS acknowledgement tokens now have one terminal outcome.** Repeating a
  direct token ack/nack, or invoking the opposite action after success, no
  longer issues another broker call. Broker and disconnect failures keep the
  token retryable and raise `QueueError`; token-aware pops no longer populate
  the legacy last-receipt slot. Direct callers that relied on disconnected
  settlement being a silent success must now retry after reconnection.
- **SQS clients, caches, and receipts now belong to one connection generation.**
  A live `connect()` is idempotent; changing settings takes effect only after
  an explicit `disconnect()` / `connect()`. Every admitted queue operation
  keeps its issuing client and QueueUrl through completion, while disconnect
  first rejects new work, drains admitted calls, then closes that client.
  Tokens issued by a retired generation become locally stale and never send an
  acknowledgement through a replacement client; the legacy receipt slot also
  uses generation-aware compare-and-clear. QueueUrl discovery is single-flight
  per logical queue, so one slow lookup does not block another queue's receipt
  settlement. Calls that lose admission to teardown now raise `QueueError`
  instead of racing a closing SDK client.
- **SQS no longer uses boto3's process-wide default Session.** Every connection
  generation constructs and owns a private `boto3.session.Session` plus its
  low-level client, so independent backends cannot concurrently mutate or
  reuse non-thread-safe default-Session state and reconnects re-resolve ambient
  credentials. Botocore's ambient credential provider chain—including
  credential environment variables, `AWS_PROFILE`-selected shared files, and
  IAM/workload identities—continues to work. Region remains controlled by the
  SQS setting, an explicit SQS key pair overrides ambient credentials, and a
  custom endpoint URL can come only from the SQS endpoint setting. Ambient
  `AWS_ENDPOINT_URL` / `AWS_ENDPOINT_URL_SQS` and shared-config custom endpoint
  overrides are ignored so HTTP cannot bypass cloud-mode TLS validation.
  Botocore FIPS/dual-stack selection remains available when the SQS endpoint
  is unset. Code that depended on `boto3.setup_default_session(...)` or event
  hooks registered only on that global Session must migrate; see
  [`docs/06-guides/user-guides/migration-guide.md`](../docs/06-guides/user-guides/migration-guide.md).
- **Pulsar acknowledgement tokens now have one terminal outcome.** A successful
  direct token ack or nack suppresses every later terminal action, including a
  concurrent opposite action. Client failures raise `QueueError` but restore
  the token to a retryable state and retain diagnostic in-flight tracking.
  Token-aware pops no longer populate the legacy last-message slot; callers
  using `pop_with_ack()` must settle the returned token explicitly.
- **SQS `clear_queue()` takes at least 60 seconds after the purge request.**
  Run it off the reactor thread. It retires old local receipts and blocks
  same-queue sends and settlement on this backend. Receives can time out;
  unrelated queues remain available. The barrier does not protect producers
  using other clients. Contrary to earlier guidance, Amazon SQS includes
  in-flight messages in a purge and can delete new sends during that minute.
- **Workers reject null and empty queue identity stamps.**
  When identity checks apply, only envelopes with both fields absent qualify
  as unstamped legacy data. A partial pair, `null`, an empty string or a
  non-string value is malformed. A valid stamp for another owner still results
  in a nack or republish. [Check custom writers before rollout](../docs/06-guides/user-guides/migration-guide.md#queue-identity-stamps).
- **Malformed deliveries no longer enter a nack loop.** `BackendQueue.pop()`
  raises `SerializationError` after an atomic removal or an attempt to ack the
  malformed delivery. `scheduler/queue/poison_dropped` counts atomic removals
  and successful acknowledgements only. A failed ack can still lead to redelivery.
- **Token-bearing replacements cannot enter volatile queue state.** A retry,
  redirect, or user-errback replacement that still owns an unacknowledged
  broker source now raises `QueueError` before a positive-delay `delay` /
  `time_wheel` append or any `round_robin` / `ring_buffer` append. Previously
  the source was acked after only an in-process write and a hard crash could
  lose both copies. Use a backend-durable strategy/path; zero effective delay
  still pushes directly to the backend.
- **`BackendQueue.push` pops `delay` / `source` from `request.meta`.** A delayed
  request that is re-pushed (e.g. by a retry) no longer re-applies the original
  delay. Code that re-reads `request.meta['delay']` /
  `request.meta['source']` downstream of a push will now see them absent;
  re-push semantics changed from "re-delay every time" to "delay once".
- **Strategy snapshots support stable per-worker ownership.** Without an owner,
  the existing spider+queue key remains for single-worker compatibility. Setting
  `SCRAPY_QUEUE_SNAPSHOT_OWNER` (or the `SCRAPY_QUEUE_WORKER_ID` fallback)
  selects a length-prefixed v2 key so same-spider workers cannot overwrite one
  another. A restored checkpoint now remains available until the next clean
  close replaces it with current state or deletes it after a clean drain. This
  makes a crash during recovery at-least-once: completed entries may replay,
  but pending entries cannot disappear with an eagerly deleted checkpoint.
  Enabling an owner intentionally leaves the old unowned key untouched;
  migrate or discard it explicitly.

### Compatibility and upgrade

- **Persisted state compatibility.**
  - Existing persisted state remains readable where its format is valid. Invalid
    or ambiguous state is fenced and requires the documented recovery procedure;
    no migration silently deletes data.
- **Public interface compatibility.**
  - Public backend interfaces remain the compatibility boundary. Backend-specific
    capabilities and operational limits are maintained in the [reference matrix](../docs/07-reference/backend-matrix.md).

### Security

- **Upgrade Scrapy before rolling out workers.** The wheel and source distribution
  now require `Scrapy>=2.20.0,<3` and the lock selects 2.20.0, the first release
  with the [CVE-2017-14158 fix](https://github.com/advisories/GHSA-h7wm-ph43-c39p).
  Update downstream pins and [review response memory limits](../docs/06-guides/user-guides/migration-guide.md#preflight).
  The [temporary audit exception](SECURITY.md#dependency-audit-waiver) for
  `PYSEC-2017-83` now covers only 2.20.0 and still expires on 2026-12-31.
- **TLS intent, credential handling, and exception boundaries.**
  - **TLS intent, credential wrappers, and exception redaction fail closed.**
    Blank TLS file paths (Elasticsearch `ca_certs`, Kafka `ssl_cafile`/
    `ssl_certfile`/`ssl_keyfile`, RabbitMQ/Redis TLS paths, MongoDB certificate
    paths) and blank Elasticsearch `cloud_id` are rejected at startup instead of
    being dropped by truthiness. Redis credential validators inspect only exact
    built-in `SecretStr`/`str` values and treat custom wrappers as authentication
    intent fail-closed without invoking overridden methods. Exception messages now
    redact quoted/inline `key=value` secrets, inline credential-shaped
    Basic/Bearer tokens, AWS access-key IDs, and JWT-shaped tokens, while exact
    package-authored static diagnostics cross the boundary intact.
    Quoted/prefixed assignment redaction is idempotent, and credential-shaped
    auth-scheme matching is linear-time so long tokens cannot backtrack
    quadratically. Public MongoDB settings validator helpers sanitize direct-call
    failures to a fixed configuration message.
- **Diagnostics and configuration failures stay redacted and actionable.**
  - **Diagnostic assignment forms are masked.** `_diagnostic_repr` now treats
    sensitive assignment forms (`cookie=`, `header=`, `url=`, and related
    credential keys) like headers and URIs, so backend client-library
    diagnostics cannot leak their values. Bundled-scalar settings failures
    preserve the exact package-authored `"Bundled scalar setting has an invalid
    value."` message at the redaction boundary, and the AST safe-list contract
    now covers `_redacted.py` internal diagnostics as well as validator modules.
  - **Configuration object validation fails closed.** Circuit-breaker
    `failure_exceptions` rejects empty tuples, non-class entries, and classes
    that are not `BaseException` subclasses without invoking hostile metaclass
    hooks. MongoDB URI authorities reject unbracketed IPv6 literals, and
    crawler late-attribute normalization matches only the exact Scrapy sentinel
    prefix/shape.
- **Operator-facing error and telemetry diagnostics are static and redacted.**
  - Error and telemetry paths use static, redacted diagnostics for credential-
    shaped input, unsafe metadata, and rejected configuration. Supply-chain and
    reporting guidance remains in [SECURITY.md](SECURITY.md).
- **Endpoint grammar and object validation inspect only exact built-ins.**
  - **Endpoint and MongoDB seed grammar reject numeric IPv4 lookalikes.** The
    shared endpoint validator, Redis hosts/seeds, Kafka/RocketMQ broker lists,
    RabbitMQ/Memcached/Pulsar endpoint fields, and SQS/DynamoDB endpoints reject
    shortened, octal, decimal, and hexadecimal numeric IPv4 forms—including bare
    `0x` labels such as `0x.1`—before DNS or socket interpretation. MongoDB
    `replica_set_members`, `mongos_routers`, and URI authorities use the same
    strict seed grammar and reject those lookalikes without echoing the address.
  - **Redaction and input validation inspect only exact built-ins.** Sensitive
    mapping keys supplied as `bytes` are recognized without invoking subclass
    hooks; exact built-in strings/bytes/numbers and exact secret wrappers are
    inspected, hostile subclasses and metadata probes fail closed, and
    library-owned wrapper/settings frames release argument references on
    propagation and control-flow exceptions. `validate_key_name` requires exact
    built-in `str` and measures `max_length` against real length. Rejected
    `BackendType` lookups inspect only exact primitives and redact arbitrary
    objects without invoking `repr`/`hash`/equality hooks; settings diagnostics
    accept only exact core Pydantic location containers. Programmatic
    huge-integer float conversion overflow fails as the field's typed redacted
    error without echoing digits (including Memcached timeouts), and push/pop
    validation rejects hostile numeric subclasses with static messages.
  - **Environment scalar errors preserve field attribution.** Malformed canonical
    scalar text from the environment (for example non-finite timeouts or leading
    zeroes) raises `ConfigurationError` with `setting_name` set to the model field
    and `setting_value=None`, not an unattributed failure; direct explicit-argument
    construction keeps Pydantic `ValidationError` for field bounds/enums. Kafka
    Confluent mode also rejects `localhost:9092` case-insensitively.
- **Deterministic queue names, payload validation, and dependency floors.**
  - **Deterministic physical naming for arbitrary Python strings and
    deterministic poison hygiene.** Kafka topic, SQS queue, and strategy fan-out
    digests encode parts with UTF-8 `surrogatepass`, so lone-surrogate identities
    map deterministically while legacy Kafka mapping rejects unrepresentable
    identities. Queue push rejects dunder callback/errback names before enqueue,
    and deserialized wire meta cannot smuggle `_backend_ack_token`.
  - **Patched dependencies require Python 3.11+.** `uv audit --locked`
    reported findings across aiohttp, brotli, brotlicffi, certifi, dnspython,
    filelock, multidict, opentelemetry-api, pyasn1, pymongo, setuptools,
    twisted, and urllib3. Version floors prevent vulnerable releases from
    returning on re-resolution. The patched dnspython and filelock releases
    require Python 3.11+, so Python 3.10 support ended rather than keeping
    vulnerable pins.

### Added

- **Release provenance, package metadata, and supply-chain baseline.**
  - **Release artifacts carry verified build provenance, and a tag creates the
    GitHub Release.** The Python 3.11 build lane now attests the wheel, the
    sdist, and `SHA256SUMS` with `actions/attest-build-provenance@v4.2.2` (the
    exact tag, not a floating major) after re-checking the reproducible
    `sha256sum` manifest and asserting that `dist/*` is exactly those three
    files. Both CI and the release build run the same wheel/sdist manifest guard
    (forbidden workstation/secret/cache paths and required sdist contents) before
    attestation, so a release never trusts an earlier CI run for its artifact
    contents. A new `Verify · artifact provenance` job downloads the lifecycle
    evidence, runs `gh attestation verify` for all three artifacts with
    `--signer-workflow` pinned to `ci.yml` and `--source-digest` pinned to the
    run's own commit, and cross-checks every attested `sha256` digest against
    `dist/SHA256SUMS`, so an attestation for different bytes cannot pass. Stage `4 / Confirm` requires that job on same-repository
    events and the documented `skipped` result on fork pull requests, which keeps
    `5 / Accept` from accepting a build whose provenance was never proven. The
    job-level `id-token`/`attestations` write scopes live only on the job that
    attests. Pushing a `v*` tag now runs the new `.github/workflows/release.yml`,
    which refuses a tag that disagrees with `[project] version` (and with the
    version in the wheel and sdist filenames), rebuilds the tagged archive twice
    under the same reproducibility contract, attests and verifies the artifacts
    (bound to that tag's commit and ref), requires that the tag still points at
    the commit the run built, requires a completed successful CI run for the
    tagged commit and no completed non-successful one, and only then creates the
    GitHub Release that carries them — re-runnable, so a run that died mid-upload
    resumes instead of dead-ending on an existing release. **Nothing is
    published to PyPI**: the GitHub Release is the delivery channel. The build
    and the attestation share one hosted-runner job, so the trust statement is
    SLSA Build Level 2 and explicitly not Level 3.
  - `[project.urls]` metadata for PyPI.
  - `CHANGELOG.md`.
  - Explicit `__all__` on `base.py`, `backends/__init__.py`, and verified
    across every module with a public surface.
  - `LICENSE` (MIT).
- **Public APIs, connection control, and fail-fast configuration.**
  - Lease-scoped connection-manager acquisition and breaker-policy APIs:
    `ConnectionManager.acquire_lease()`, `ConnectionManagerLease`,
    `release_manager_acquire()`, and `ConnectionManager.apply_scrapy_breaker_policy()`
    are documented public exports of `scrapy_extension.backends.connectors`,
    tiered **Experimental** in [`STABILITY.md`](STABILITY.md). Each
    `acquire_lease()` call is released by exactly one idempotent
    `lease.release()`, and `release_manager_acquire(owner, exact=True)` rolls
    back one acquire (the default `exact=False` closes the shared manager) with
    one safe retry while preserving the factory's primary failure.
    `apply_scrapy_breaker_policy(settings)` applies an explicit Scrapy
    `SCRAPY_CIRCUIT_BREAKER_*` policy to an already-resolved shared manager
    without changing pool identity. Experimental means signatures or semantics
    may evolve in a pre-1.0 minor release with changelog notice.
  - `QueueBackend.ack()` / `nack()` API and concurrent-safe per-message tokens for
    Kafka, RabbitMQ, RocketMQ, Pulsar, and SQS. Atomic backends (Redis, MongoDB,
    ElasticSearch) inherit no-op defaults.
  - Signal-driven ack: `BackendScheduler.open` connects Scrapy's
    `response_received` → `ack()` and `spider_error` → `nack()` for
    at-least-once delivery semantics. Warns if `spider.crawler` is absent.
  - `BackendType._missing_` lists valid values on invalid input.
  - `ConnectionManager.clear_registry()` classmethod for test isolation.
  - Full-jitter exponential backoff on connection retry (thundering herd
    prevention).
  - Bounded connection-manager retry controls:
    `SCRAPY_RETRY_ATTEMPTS` means retries after the initial attempt (0..20), and
    `SCRAPY_RETRY_DELAY` is the full-jitter exponential base.
  - Stable snapshot-owner routing through `SCRAPY_QUEUE_SNAPSHOT_OWNER`, with
    `SCRAPY_QUEUE_WORKER_ID` as the fallback.
  - `ConfigurationError` redacts sensitive `setting_value` at construction
    (defensive against exception-field repr and attribute introspection).
  - ElasticSearch CLOUD mode fail-fast: `ElasticSearchSettings` now rejects
    `mode=CLOUD` without `cloud_id` at construction (was a connect-time error).
- **Queue, storage, serialization, and observability features.**
  - Redis uses atomic Lua scripts for push (`INCR`, `ZADD`, `HSET`) and
    pop (`ZPOPMIN`, `HGET`, `HDEL`). Negated scores put higher priorities
    first; a counter prefix preserves FIFO order within a priority.
  - Namespaced hash-tagged queue item/payload/counter keys
    (`{<namespace>:queue:<name>}:*`) for Redis Cluster slot affinity.
  - Cross-mode settings validation: Redis SENTINEL mode validates `sentinels`
    and `sentinel_master_name` at construction time.
  - Smart JSON serialization for common `request.meta` types: `datetime`,
    `bytes` (base64), `Decimal`, `UUID`, `set`/`frozenset`, `Enum`,
    `pathlib.Path`. Truly unexpected types raise `TypeError`.
  - Poison/empty/replacement terminal-drop stats under `scheduler/queue/*`.
  - `pipeline/storage_skipped` stat counter, distinguishing "no items
    scraped" from "items silently dropped" on storage-unsupported backends
    (Kafka, RabbitMQ, RocketMQ).
- **Backend integrations, shortcuts, and developer surfaces.**
  - ElasticSearch + RocketMQ shortcut attributes on `BackendSpiderMixin`
    (`elasticsearch_hosts` / `cloud_id` / `api_key`,
    `rocketmq_namesrv_address` / `access_key` / `secret_key`), matching the
    existing Redis / MongoDB / Kafka / RabbitMQ pattern.
  - Integration test suites for Redis, MongoDB, and ElasticSearch —
    skip-by-default, gated on `SCRAPY_TEST_REDIS_URL`,
    `SCRAPY_TEST_MONGODB_URI`, and `SCRAPY_TEST_ES_HOSTS`.
  - Integration test suites for RabbitMQ, Kafka, and RocketMQ (completing
    the sextet) — skip-by-default, gated on `SCRAPY_TEST_*` env vars.
- **Test and CI infrastructure.**
  - Shared `tests._package_frames` detection replaces hardcoded source-path
    traceback checks so redaction assertions remain active from installed wheels
    and on Windows; packaging tests verify every `source-exclude` pattern against
    identical CI and release manifest guards; the checked-in audit waiver is
    tested against the live UTC clock instead of a pinned date.
  - Lazy-import error-message tests for all 5 module-guard backends.
  - CI workflow (`.github/workflows/ci.yml`): unit tests across Python
    3.11–3.14 on every push/PR.

### Changed

- **Audit evidence is machine-validated.** The waiver checker now rejects
  non-HTTPS provenance, malformed first-patched or fix-version metadata, and
  review dates from the future before CI can apply an advisory exception.
- **Scrapy 2.20 request compatibility.** Awaitable `Request` replacements from
  user errbacks are now recognized as requests before generic awaitables, so
  deferred-ack ownership transfers normally. Queue and scheduler tests use
  Scrapy's canonical URL representation instead of a version-sensitive bare
  host spelling.
- **Retries can skip duplicate filtering just once.** `BackendScheduler` now
  supports Scrapy's `skip_dupefilter_once` request metadata. The scheduler
  removes the key before queueing, so a retry does not disable filtering for
  subsequent redirects or copies.
- **Backend contract clarifications.** The [API reference](../docs/03-api/backend-interfaces.md)
  distinguishes mandatory deferred-ack methods from atomic-pop defaults and
  explains why Memcached cannot clear a prefix. Its opt-in flush affects every
  key on the server. The [timeout runbook](../docs/05-runbooks/runbook.md#timeout-ownership)
  corrects a latency estimate: the default retry sleeps average 3.5 seconds
  before deadline limits, not counting driver calls. These are documentation
  corrections, not changes to backend or retry behavior.
- **Documentation and module hygiene.** Active playbook, runbook, migration guide,
  and backend interface metadata now records the latest review date. The
  scheduler keeps one module logger binding, and backend priority validation relies directly on exact-type
  narrowing; both cleanups preserve runtime behavior.
- **Missing Kafka SDK errors now name `kafka-python-ng`.** The Python module
  and installation extra are still both `kafka`. No dependency change is needed.
  [Import-time errors](../docs/03-api/package-surface.md#import-mechanics) show
  commands for a source checkout or a downloaded GitHub Release wheel. RocketMQ
  checks for its SDK at `connect()` instead. Internal import errors still propagate.
- **Queue strategy guidance now distinguishes state ownership.** The runbook
  identifies process-local scheduling/buffering state separately from backend-side
  `priority` buckets and `work_stealing` payloads, while retaining their topology
  and ownership caveats.
- **Documentation navigation and status links corrected.** The playbook now points
  to the root README for the canonical ack/durability matrix, and the CodeQL
  badge links to the workflow page instead of the unavailable code-scanning path.
- **Configuration, validation, endpoints, and security defaults.**
  - Configuration and component settings share one canonical scalar grammar and
    consistently validate transport, TLS, timeout, and backend-specific policies.
    MongoDB `w` accepts `majority` or canonical unsigned decimal text and trims
    surrounding whitespace, while `w_timeout_ms` rejects surrounding whitespace;
    both reject signs, leading zeroes, underscores, and exponents.
  - Elasticsearch mappings, queue-name limits, quarantine behavior, and delete
    read-backs are explicit; existing indices are inspected for drift without an
    implicit rewrite.
  - **Spider lifecycle waits honor `SCRAPY_REACTOR_IO_TIMEOUT`.** Manager
    connect, construction close, dupefilter close, and final close bounds now
    read the attached crawler's validated setting instead of always using the
    5-second default; crawler-less and test-double instances keep the default.
  - **RocketMQ `topic_prefix` uses the shared settings validator.** Connection
    snapshot revalidation now enforces the same 1–127 ASCII character contract
    and static diagnostic as `RocketMQSettings` instead of a drifted local copy.
  - **Backend teardown helpers are shared.** Bounded cleanup retry, lease-token
    release, suppressed-cleanup diagnostics, and untrusted-mapping inspection
    now live in single backend helper modules; strategy and filter defaults are
    sourced from their owning modules and duplicated validators/formatters were
    consolidated without changing public module attributes. Priority validation
    and length-prefixed digest helpers are also shared across backends and
    physical naming, and untrusted mapping reads preserve a caller-supplied
    malformed sentinel instead of collapsing it to the default value.
  - **CI evidence and provenance gates share one implementation per rule.**
    Coverage and benchmark gates invoke `tools/evaluate_ci_evidence.py`, the
    attested-digest cross-check lives in `tools/verify_attested_digests.py`, and
    every Python-invoking workflow job pins `actions/setup-python`.
  - **Sensitive-name redaction fragments live in one canonical registry.**
    The three redaction contexts (exception name/text matching, backend
    transport-diagnostic values, settings-validation values) kept independent
    fragment lists that had drifted apart — the hyphenated `api-key` spelling
    was missing exactly where `api_key`/`apikey` were present, letting
    `my-api-key-label` render unredacted in validation messages. Each context
    now projects a single canonical frozenset (both spellings of every
    concept) minus explicit, justified exemptions, and contract tests pin the
    subset, no-orphan, and spelling-pair invariants.
  - **Identity key templates reject `:`-bearing project/spider names.**
    `scheduler-queue:{project}:{spider}` (and its dupefilter twin) delimit
    fields with `:`, so a project or spider name containing `:` could compose
    the same physical key as a different (project, spider) pair — silently
    sharing one queue or dupefilter across spiders. Substituting such a value
    now raises `ConfigurationError` at the configuration factories; literal
    keys without placeholders never embed the names and remain valid.
  - **The pydantic-settings private delegation surface is fenced.** The
    settings source wrapper is the single facade over the two private
    pydantic-settings delegation methods it needs; the dependency is pinned
    to `<2.17`, an import-time smoke test fails loudly if the pinned version
    stops exposing them, and a missing surface raises a named contract
    error instead of an opaque `AttributeError` during settings loading.
  - **Memcached local defaults now use explicit IPv4 loopback.** The runtime
    default, Compose-backed integration command, and CI use `127.0.0.1` so an
    IPv6-first `localhost` resolver cannot miss an IPv4-only Memcached daemon.
  - **Pipeline failure policy is reliability-safe by default.** `Settings`,
    `BackendPipeline.from_settings`, and direct pipeline construction consistently
    default `SCRAPY_PIPELINE_MAX_STORAGE_ERRORS` to `10`; explicit `None` is the
    opt-in for best-effort loss.
  - **Default queue and dupefilter keys are project/spider namespaced.** Current
    request envelopes carry the same identity and foreign deliveries are nacked
    or re-published;
    literal legacy/shared keys remain an explicit migration path.
  - SQS and DynamoDB region validation now accepts the multi-label region
    identifiers used by GovCloud, ISO, and the European Sovereign Cloud.
    Validation remains an ASCII structural check rather than a frozen
    service-region allowlist, so same-shaped unknown names are still resolved by
    the SDK/service endpoint.
  - All password/secret fields migrated to `pydantic.SecretStr`.
    `repr(settings)` shows `**********`; raw value only via
    `.get_secret_value()` via the `secret_value()` helper.
  - Kafka `enable_auto_commit` default changed from `True` to `False`.
  - SQS and DynamoDB standalone mode normalize an omitted endpoint to
    `http://localhost:4566`; cloud mode preserves an omitted endpoint for real
    AWS. This prevents zero-config standalone use from silently targeting AWS.
  - RabbitMQ accepts an `amqp://` / `amqps://` URL shortcut and expands missing
    host/port/credential/vhost fields. Explicit discrete fields take precedence.
  - Bundled backend config now merges nested settings over flat Scrapy settings,
    then environment/default values, while keeping generic ConnectionManager
    retry controls separate from backend-native retry fields.
  - `_validate_key_name` consolidated to single canonical implementation in
    `base.py` (was duplicated across ES and RabbitMQ with diverged patterns).
  - RabbitMQ emits a one-shot loopback-plaintext warning when
    `ssl_enabled=False`; remote plaintext now fails validation.
- **Lifecycle ownership, concurrency, and reliability.**
  - **DynamoDB data-plane operations run on the thread-safe client API.**
    The published generation now carries `resource.meta.client`, and every
    data-plane call (`put_item` / `get_item` / `delete_item` / `scan`, plus
    the clear-fence conditional deletes, lazy TTL reaps, and the
    `DescribeTable` health check) goes through it with `TableName` threaded
    from the snapshot. Table lifecycle (create / load / wait-until-exists)
    stays on the Resource under the connect lock, where it is safe. Data-plane
    calls use that thread-safe low-level client and may overlap; the clear
    barrier remains exclusive. Disconnect drains all admitted operations before
    closing the retired client.
  - **Driver-handle close failures have one shared outcome.** The same
    event — a backend driver's `close()` raising — previously produced four
    different behaviors across the ten backends; redis suppressed ordinary
    close failures silently with no diagnostic at all. A shared
    `close_handles` helper now defines the taxonomy: every handle is
    attempted, ordinary failures are suppressed with one static diagnostic
    (redis now emits it), and the first process-control exception is
    returned for exact re-raise after the remaining handles close. The
    three duplicated private swallow helpers are collapsed into one.
  - **Queue and dupefilter lifecycle drains are deadline-bounded.** A hung
    backend call can no longer wedge `BackendQueue.close()` or the dupefilter's
    clear/close quiescence forever: both waits now escalate loudly to
    `BackendOperationTimeout` after the reactor I/O budget, while control
    exceptions arriving mid-drain are preserved and re-raised after the drain
    completes (the generation-gate discipline). The queue's per-thread
    operation lease is also reconciled in one gate section — the previous
    two-step release could be interrupted between its steps, desynchronizing
    the counts and stranding close on a lease nobody could release.
  - **Circuit-breaker transitions are observable and a hung probe can no
    longer wedge HALF_OPEN.** The shared breaker now reports every state
    transition (trip, probe admitted, recovery, re-open) through the new
    `Monitor.on_breaker_state` hook — recorded as `breaker/<state>` by the
    stats monitor, emitted outside the breaker lock so a slow observer cannot
    stall operations. An in-flight recovery probe that exceeds one cool-down
    window re-opens the breaker with a fresh cooldown instead of blocking
    recovery forever, and the late probe outcome is epoch-fenced so it can no
    longer mutate the newer generation's state. Queue `push`/`ack`/`nack`
    failures now also reach `monitor.on_error` (`errors/push`, `errors/ack`,
    `errors/nack`) instead of failing silently to telemetry.
  - **Memcached transactions no longer serialize on one shared socket.**
    The backend held one pymemcache client behind a process-global
    operation lock, capping throughput at one in-flight command regardless
    of caller concurrency. Each operating thread now owns a client built
    lazily from the validated connection snapshot (pymemcache opens no
    socket until the first command, so registration performs no I/O under
    the lifecycle lock); transactions run concurrently on their own
    sockets, re-entrancy and while-disconnecting guards are unchanged, and
    disconnect still drains in-flight transactions before closing every
    distinct client exactly once. Thread clients are held until
    disconnect, bounded by the crawl's thread count.
  - **Reactor-facing synchronous backend calls now have an explicit latency
    contract.** Deferred-capable pipeline lifecycle, scheduler connection
    warm-up/manager release, and acknowledgement hooks run in Twisted's thread
    pool with ordered ownership fences. `SCRAPY_REACTOR_IO_TIMEOUT` defaults to
    5 seconds (maximum 60); inherently synchronous scheduler methods remain
    synchronous, cap manager retry waits, and require the selected backend's
    native RPC timeout for each
    individual call.
  - **BackendScheduler now follows Scrapy's generic dupefilter lifecycle.** It
    calls standard filters with `open()`, preserves the spider-aware
    `BackendDupeFilter` path, and returns/awaits Deferred lifecycle results before
    publishing or releasing scheduler resources.
  - **Stable Pulsar polling now uses bounded background receive pumps.** The first
    zero-time poll starts subscription work and returns immediately; later polls
    consume from a per-topic buffer capped at 100 deliveries. Failed pumps are
    recycled, but Exclusive/Failover replacement subscription is fenced until the
    old consumer's bounded daemon close actually exits. Disconnect fences stale
    generations, drops unreturned local deliveries without settling them, and
    bounds SDK-close and receive-worker teardown waits.
  - **DynamoDB clears fence every observed current-schema row with an opaque
    per-store revision.** Package writes now reserve `_scrapy_revision`; clear uses
    validated conditional `DeleteItem(ALL_OLD)` calls instead of key-only batches.
    Revisionless legacy rows fail closed because identical-value ABA cannot be
    detected. Operators may explicitly enable the high-risk unfenced legacy-clear
    override only for a stopped-writer migration window, including exact-400-KiB
    rows that cannot be enlarged.
  - **Queue-only stateful strategies can persist clean-close snapshots through
    the configured storage component.** `delay`, `round_robin`, `time_wheel`, and
    `ring_buffer` now use `SCRAPY_STORAGE_BACKEND_*` when their queue backend
    lacks storage. Full queue+storage backends keep their existing local snapshot
    path. Without snapshot storage, a clean close may skip persistence only when
    the strategy snapshot state is empty; nonempty state fails close so it can be
    retried, unless the caller explicitly chooses a lossy abort (`lossy=True`).
  - **Unreadable current-format queue checkpoints are fenced.** A manifest or
    chunk read failure no longer permits clean close to overwrite the authoritative
    checkpoint with a clean-start state. Repair storage and retry, or explicitly
    authorize replacement with `BackendQueue.reset_snapshot()` before close.
  - **`BackendSpiderMixin` close ownership is retryable.** Failed component,
    snapshot-lease, signal, or manager cleanup retains the exact reference, keeps
    the manager acquire live, and raises from direct `close_backend()` callers so
    a later call can retry. Mixin queue/scheduler getters now reuse the standard
    settings factories for strategy, dedup, monitor/stats, ACK safety, snapshot
    ownership, and queue limits; the mixin does not introduce a lossy abort.
  - RabbitMQ enables synchronous publisher confirms on every connection mode and
    publishes with `mandatory=True`. Broker nacks, unroutable messages, AMQP
    errors, and explicit negative confirmations raise `QueueError`; a successful
    `push()` now means the broker confirmed routing, not merely that the client
    accepted bytes.
  - SQS `nack()` changes the specific receipt's visibility to zero for immediate
    redelivery. RocketMQ `nack()` changes the specific message's invisibility to
    the broker's 10-second minimum. Neither backend automatically renews the
    processing lease.
  - `BackendScheduler` no longer duplicates the dupefilter's work —
    deduplication is exclusively `BackendDupeFilter`'s responsibility.
  - `ConnectionManager.close()` evicts the instance from the class-level
    registry.
  - `BackendSpiderMixin` now extends `Spider` directly (removes `cast`).
  - `BackendQueue.spider` is accepted as an optional keyword-only argument for
    callback/errback restoration.
  - `_on_spider_closed` wrapped in try/except so close failures don't break
    the signal chain.
  - **SetBackend / StorageBackend error handling (behavior change)**: `add`,
    `retrieve`, `exists`, `remove`, `contains`, `delete`, and `ttl` on Redis
    and ElasticSearch now **propagate backend errors** instead of returning a
    sentinel (`False` / `None` / `-1`). Sentinels mean exactly what the ABC
    contract says (e.g. `add` → `False` = "already existed"; `retrieve` →
    `None` = "not found"). Code that relied on errors being silently swallowed
    must now handle the exception.
  - `__version__` is derived from installed package metadata
    (`importlib.metadata`) instead of a hardcoded string.
  - `BackendDupeFilter` honors a configured `REQUEST_FINGERPRINTER_CLASS`
    via `crawler.request_fingerprinter` (byte-identical to the default
    fingerprinter when unset, so existing fingerprints are unchanged).
  - `BackendScheduler.open` / `close` return-type annotations widened to
    `Deferred[None] | None`, matching Scrapy's scheduler protocol.
  - `ConnectionManager.close()` catches `Exception` (was a narrow
    `RuntimeError, ValueError, AttributeError` tuple) so a disconnect error
    can't skip registry eviction or break the caller's close chain.
  - **`ConnectionManager` breaker-config read hoisted out of the instance lock** (#15,
    performance). The per-manager circuit-breaker config read (`Settings()` — a
    pydantic env scan) ran inside `self._lock`, serializing peer
    `get_manager` / `close` warm-up. The read now runs above the lock;
    double-checked-lock construction stays lock-protected. Behavior is
    byte-identical — no observable change beyond reduced lock contention under
    concurrent manager resolution.
- **Wire formats, serialization, and module layout.**
  - **The JSON wire codec lives in its own module.** The escaped recursive
    codec (round-trip markers, escaped-dict collision guards, SecretStr
    terminal rejection, `Serializer`, `secret_value`, `JSONSerializer`)
    moved verbatim from `backends/base.py` to `backends/_json_codec.py`,
    halving the backend-interface module. `JSONSerializer` and `Serializer`
    still import from `scrapy_extension.backends.base`; the wire format and
    every serializer contract are unchanged.
  - **Backend type identity lives in a dependency-free core leaf.**
    `BackendType` and the circuit-breaker reset ceiling moved to
    `scrapy_extension.core.types`; their former homes re-export them, so all
    existing imports keep working. `settings/base.py` no longer imports the
    backend package at module level (the settings↔backends cycle is broken),
    the backend shortcut-settings builders moved out of the spider mixin into
    `spider/_shortcuts.py` behind the same pinned method surface, and the
    monitor package `__init__` is now the single import seam for monitor
    consumers.
  - **Backend settings classes load lazily from the settings package.**
    `scrapy_extension.settings` eagerly imported all sixteen submodules, so
    every `settings.<submodule>` import — including the root package's own
    `settings.base` — paid for every backend's model (~24 ms of a ~190 ms
    bare import, re-measured). `Settings` stays eager; the 22 backend
    names resolve through PEP 562 `__getattr__` (TYPE_CHECKING re-export
    aliases keep strict type-checking green), submodule attribute access keeps
    working, and the lazy-import guard suite pins that a bare root import
    loads no backend settings submodule.
  - `BackendQueue._request_to_dict` body encoding changed from UTF-8/latin-1
    fallback to base64 — binary POST bodies now round-trip losslessly.
  - Kafka SASL password is wrapped in a redacting `str` subclass so
    `repr(producer_config)` no longer leaks it.
- **Tooling, CI, packaging, and documentation policy.**
  - **CI and release now verify the wheel and sdist as a pair.**
    `tools/verify_dist_manifests.py` rejects mismatched versions, ambiguous
    paths, extra wheel roots and files outside the sdist's versioned directory.
    The source archive must include the verifier, test setup, documentation
    index and every evidence fixture named by the checked-in audit policy.
    An unreadable policy stops verification rather than dropping requirements.
  - Workflow actions are pinned to release tags with least-privilege permissions.
    Only superseded pull-request runs cancel in place, not pushes or scheduled runs.
  - CI now validates evidence with integer coverage arithmetic, credentialless
    checkouts, pinned interpreter versions, strict artifact manifests, and a
    release-evidence gate requiring at least one successful `push`-event CI
    run and no completed non-successful CI run from any event for the tagged
    commit. The gate checks all pages, not just the latest 20 runs. It stops
    publication if the history is incomplete, inconsistent or reaches GitHub's
    1,000-result search limit.
  - **Ruff now targets Python 3.11 and stdlib syntax is modernized.** The lint
    target matches `requires-python = ">=3.11"`; UP017 (`datetime.UTC`), UP035
    (alphabetized `collections.abc` imports), and I001 import ordering are
    applied across `src`, `tests`, `tools`, and `conftest.py`. UP042 (`StrEnum`)
    stays explicitly ignored because changing `str()`/`format()` behavior for
    public enums needs its own compatibility change. Because Python 3.11
    provides `typing.Self` and `typing.assert_type` natively, the now-unused
    `typing-extensions` runtime dependency was removed and `uv.lock`
    refreshed. Redundant casts and boolean coercions flagged by pyrefly were
    removed, leaving only intentional hostile-return safety and untyped
    third-party import warnings.
  - **Documentation pyramids were tightened.** The CHANGELOG's historical
    Earlier round narratives moved to
    [changelog-round-notes.md](https://github.com/azwpayne/scrapy-extension/blob/main/docs/08-archive/changelog-round-notes.md),
    redundant Summary/Reference layers were removed from reference documents,
    and stale type-checker, Python-matrix, release-evidence, security-guard,
    and Elasticsearch/batched-storage claims were aligned with runtime.
  - **Operator-facing headings and shipped links are cleaner.** Runbook,
    SECURITY, and STABILITY headings no longer carry internal round tokens
    (with TOC anchors updated); Redis docs distinguish anonymous `master_slave`
    loopback from verified-TLS authenticated connections and document the
    Sentinel/Cluster discovery opt-in; examples link to the canonical backend
    matrix instead of duplicating it; shipped references to excluded archive
    files use absolute GitHub URLs; audit-waiver docs include the grammar and
    single-waiver invariants; and template metadata uses `Last reviewed`.
  - **Core defaults and helpers are consolidated.** Scheduler, queue-config,
    and spider-mixin defaults now derive from canonical constants
    (`DEFAULT_DEPTH_SAMPLE_EVERY`, `DEFAULT_QUEUE_MAX_ITEM_BYTES`,
    `DEFAULT_BACKPRESSURE_THRESHOLD`, `DEFAULT_POP_RATE_WINDOW_S`); safe
    class/type-name helpers live in `core.types`; `_submit_thread` wrappers
    share `_submit_thread_with`; and snapshot chunk-key formatting routes
    through `_chunk_key` with a reusable logical digest.
  - The architecture index and [Decision 0002](https://github.com/CalderKnox/scrapy-extension/blob/5b0f2515eb0c1d1eacde7b710bd41e0d4e67a9aa/docs/02-design/01-decisions/0002-fail-closed-lifecycle-boundaries.md)
    define fail-closed ownership, settlement, redaction, and snapshot invariants;
    regression tests are linked from the decision.
  - **The `dev` dependency group is minimal, and deptry gates dependency
    hygiene.** `dev` no longer includes the test or audit groups: it contains
    only lint/type-check tooling, `packaging`, and the task runner (the default
    `dev,test` sync still includes the test group, which carries pytest and the
    backend SDKs; deptry has no free-threaded wheel, so `audit` stays opt-in). A
    new `audit` group carries deptry; `poe full`
    includes `poe audit`, and the 3.11 unit lane runs `deptry .` so fork PRs are
    covered too. The test group remains self-contained (PyYAML is
    now declared explicitly). A new `[tool.deptry]` configuration (module-name
    maps, first-party roots, and narrow per-rule ignores) catches missing,
    unused, and misplaced dependencies. The dead `tomli` fallback in the audit
    waiver checker and contract tests is removed now that
    `requires-python = ">=3.11"`.
  - **The type checker is Pyrefly.** `mypy --strict src` is replaced by
    `pyrefly check src` in `poe check` and CI; `mypy` is removed from the
    `test` dependency group and the `[tool.mypy]` configuration is
    deleted. The new `[tool.pyrefly]` config preserves the strict contract
    (`check-unannotated-defs`, `unannotated-return`, `no-any-return`,
    `implicit-any-parameter`, `implicit-any-type-argument`,
    `unused-type-ignore`, and `redundant-cast = "warn"`), while the `legacy`
    preset keeps untyped third-party imports at `Any` and keeps existing
    `# type: ignore[...]` comments effective. Four return-type violations
    that mypy accepted are now explicit (three implicit-`Any` returns and one
    mis-typed annotation tuple), and the 14 suppressions pyrefly proved
    unnecessary were removed. `_secret_annotation_kind` now uses exact
    identity checks for `SecretStr`/`SecretBytes` and returns the concrete
    classes, removing a redundant cast warning.
  - **CI runs the per-PR unit lanes under xdist and gates serial order
    nightly.** The coverage lane and all 3.11–3.14 matrix lanes now run with
    `-n auto` (verified against the serial gate: identical pass counts and
    the same 95.46/91.65 coverage against the 95.0/91.0 floors, roughly a
    3-6x wall-clock drop), a workflow-level concurrency group cancels
    superseded runs on the same ref, and the single-process pinned-seed
    order the floors were measured under moved to a scheduled nightly
    determinism job instead of taxing every PR.
  - Dependency pins tightened: all deps now have upper bounds.
    `pymongo` minimum bumped to 4.8 (CVE hardening).
  - Test dependency group trimmed from 48 to 19 packages. Removed unused
    HTTP mocks, data generators, mutation tools, report plugins, async
    plugins, and more.
  - Development Status classifier bumped from Alpha (3) to Beta (4).
  - License metadata migrated to PEP 639: `license = "MIT"` SPDX expression
    - `license-files = ["LICENSE"]` (deprecated `License ::` classifier
    removed). Distributions now bundle the license text.
  - `uv_build` build backend is pinned exactly (`uv_build==0.13.17`) so
    isolated builds are reproducible and cannot float onto a newer backend.

### Fixed

- **MongoDB no longer loses a delivery to UUID conversion.** `pop()` and
  `retrieve()` return the original bytes for BSON subtypes 3 and 4, even if
  the URI requests UUID decoding. Earlier consumers could reject a UUID after
  MongoDB had already deleted the queue item. [Check earlier failures before
  replaying work](../docs/05-runbooks/runbook.md#diagnose-mongodb-pops).
  - `push()` and `store()` now preserve the native `Binary` subtype even if a
    subclass overrides it or an instance changes its BSON type marker. Missing
    or invalid subtype metadata fails before the write.
- **MongoDB no longer treats an unconfirmed deletion as a miss or a successful
  clear.** `remove()`, `delete()` and all three clear methods require an
  acknowledged count. A confirmed zero is still valid. Unconfirmed cleanup of
  an expired document logs a warning without making the document visible.
  - Queue and set lengths accept BSON `Int64` counts and reject replies above
    the 100,000-document query limit. The limit does not apply to clears.
  - Count and delete operations now translate BSON decoding failures into
    the same public errors as driver failures, without formatting private
    exception details.
- **Redis checks each storage key before deleting it.** `clear_storage()`
  now stops if a scanned key has an invalid logical name or falls outside
  the connected namespace, storage domain or requested prefix. It leaves
  that key untouched. Queue, set and storage clears reject malformed `DEL`
  replies instead of reporting success. Zero remains valid for missing keys.
- **Direct backend calls use the underlying bytes.** Redis, Kafka, Pulsar,
  RabbitMQ and MongoDB now normalize ordinary `bytes` subclasses before
  publishing. A custom length could break Redis command framing, and a custom
  type marker could cause MongoDB to reject a binary value.
  - Redis uses the same bytes for set membership and for both permanent and
    expiring storage writes.
  - MongoDB applies it to storage too. Explicit `bson.binary.Binary` values
    retain their subtype on write. Atomic pops now validate and return one
    immutable payload instead of converting the same field twice.
- **Queue and pipeline limits apply to the exact bytes used.** A custom
  `bytes` or `bytearray` subclass can no longer hide an oversized payload by
  reporting a shorter length. If monitoring interrupts an atomic pop, the queue
  now retries publication with the same immutable bytes it decoded, even if
  the strategy's original buffer has changed. See [size checks and counters](../docs/05-runbooks/runbook.md#the-per-item-byte-cap).
- **Strategy checkpoints use the same validation on commit and recovery.**
  - Elasticsearch manifest keys of 257–512 bytes now fail before storage I/O,
    not after writing chunks that cannot be published. Snapshot and direct
    storage checks share the same limits for Elasticsearch, Memcached and DynamoDB.
  - The repository checks the actual size and contents of `bytes` subclasses
    without invoking custom buffer exporters. This also applies when verifying
    a write after a lost reply. Read-only views must still be contiguous and
    backed by immutable bytes.
- **Delayed queues keep the original pop deadline.** No request or snapshot
  format changes are required.
  - `delay` and `time_wheel` now subtract time spent publishing ready items
    from the wait requested by `pop` and `pop_with_ack`. A synchronous push can
    still run past the deadline, but it no longer starts a fresh timeout.
  - If local work becomes eligible by the deadline during publication or an
    empty backend wait, the strategy publishes it and checks once without
    waiting. A delivery with only an acknowledgement token ends the poll.
  - `time_wheel` now uses the same tick boundary for scheduling and release,
    including after restore. At 100 ticks per second, a deadline of 0.29 seconds
    is eligible at tick 29. A positive delay too small to advance the clock
    no longer lands in a slot that was just scanned.
  - A catch-up scan after a full rotation still releases overdue requests
    without publishing a newer request in the same slot before its tick.
- **Queue delivery and fairness.**
  - **MongoDB counts and pops only eligible records.** Arrays in any of
    the four queue fields and creation dates outside Python's range stay
    available for inspection. Unrelated metadata is no longer decoded after
    deletion, so a stray out-of-range date cannot cost a valid delivery.
    Direct `push()` rejects nonbinary items with `TypeError` before insertion.
  - **MongoDB isolates queue names even on case-insensitive collections.**
    Counts, pops and clears use the exact string. A clear still removes
    malformed records with that name but leaves array-valued names alone.
  - **Redis distinguishes stale entries from an empty queue.** One atomic
    probe examines up to 16 members and returns the first live payload,
    including empty bytes. If all 16 lack payloads and more members remain,
    `QueueError` reports the cleanup limit. Extra response fields or a
    payload attached to an empty status now stop polling with `QueueError`.
  - **Redis timed pops stop on disconnect without discarding deliveries.**
    `pop()` and `pop_with_ack()` recheck the leased client after setup and
    waits, even if the wakeup fails. A positive fractional timeout no longer
    rounds away on an unchanged clock. Each wait is capped at 50 ms.
  - **RabbitMQ operations no longer switch channels during admission.** A
    reconnect between the health check and the operation now raises
    `QueueError` rather than redirecting a receive, purge or settlement.
    Even an empty get reports a detected channel change.
  - **RabbitMQ callbacks cannot settle the same delivery twice or bypass
    purge checks.** Legacy ack and nack now release the original queue’s
    pending count without erasing a newer delivery. A conflicting same-queue
    get or clear from a callback raises `QueueError`.
  - **[RabbitMQ polling retries](../docs/05-runbooks/runbook.md#diagnose-rabbitmq-polls)
    share the remaining budget.** Channel contention reduces the next event
    wait, capped at 50 ms. A tiny positive timeout no longer rounds away on
    an unchanged clock. The first get still serializes with purge.
  - **SQS receives share one wait budget.** `pop()` and `pop_with_ack()` count
    URL resolution, ownership checks and purge contention before rounding the
    remaining long poll up to whole seconds (maximum 20). A busy lookup or
    purge no longer blocks a zero-timeout call. An expired admission returns
    empty without a receive; an available queue still gets a short poll.
  - **SQS clears no longer deadlock on callback reentry.** A callback that
    would wait for a clear draining its own operation gets `QueueError`.
    After a purge attempt the barrier now survives `KeyboardInterrupt` and
    `SystemExit`, re-raising the first signal after the remaining window.
    A lost response still raises `QueueError` after the full window if no
    signal intervenes.
  - **Priority queues no longer start a fresh timeout after scanning.** `pop`
    and `pop_with_ack` deduct backend acquisition and the first scan from the
    wait on the highest bucket. They still check lower buckets if the budget
    expires mid-scan and rescan once without waiting after an empty wait.
  - **Fractional priorities just above a half-step reach the more urgent
    bucket.** Direct strategy calls still round exact ties toward the lower
    priority. Integer priorities, bucket names and existing backlogs are
    unchanged.
  - **Kafka ignores tokens from other backend instances.** Two consumers can
    issue their first delivery for the same topic, partition and offset. Passing
    one consumer's token to the other can no longer commit or rewind its record.
  - **[Work stealing](../docs/05-runbooks/runbook.md#diagnose-work-stealing) counts
    backend lookup against the caller's timeout.** Both pop methods resume at
    the first unprobed peer if time runs out. A zero-timeout scan and the rescan
    after an empty local wait skip a busy peer lock, even if the driver returned early.
  - **[Throttled pops](../docs/05-runbooks/runbook.md#diagnose-throttled-pops)
    deduct gate contention and backend lookup from the receive wait.** A clock
    interruption no longer leaves the gate locked. A zero-timeout caller still
    skips a busy gate. Each instance accepts the next delivery at the end of its
    interval, including decimal boundaries such as 0.1 seconds.
  - **Short waits survive clock rounding.** Priority, work stealing and throttle
    preserve small positive timeouts but no longer request an extra wait at the
    deadline. Work stealing and throttle split oversized lock waits instead of
    falling back to an indefinite wait.
- **Pipeline shutdown stops new work.** `BackendPipeline` rejects new items
  and another open while shutdown waits for an async open to finish. Previously,
  new work could slip in between worker completion and the reactor callback.
  Already admitted work can finish.
- **Teardown, lifecycle, ownership, and close reliability.**
  - Queue, snapshot, dupefilter, pipeline, scheduler, and spider teardown now
    recover from interrupted waits without leaking reservations, leases, handles,
    or close ownership. A retry remains possible when cleanup is not confirmed.
  - Broker and datastore generations fence stale receipts and replacement clients;
    admitted work drains before client close, and ambiguous acknowledgements fail
    closed instead of silently duplicating or losing a delivery.
  - Malformed queue envelopes, snapshot manifests, backend replies, priorities,
    TTLs, and serialized requests take deterministic poison/error paths rather
    than retrying indefinitely or deleting unverified state.
  - **A failed scheduler construction no longer leaves a stale dupefilter
    reference.** When `BackendSpiderMixin.get_scheduler()` fails after attaching
    the mixin's dupefilter to the candidate, the candidate owns teardown and the
    mixin clears its reference so the next `get_dupefilter()` cannot return a
    closed/owned filter.
  - **Ring-buffer `drop_oldest` rollback uses the observed length.** An
    asynchronous exception landing after `append()` but before a flag
    assignment can no longer leave `capacity + 1` items after rollback.
  - **Provenance digest verification rejects malformed manifests.** The shared
    verifier now requires canonical 64-character SHA-256 values, rejects duplicate
    or path-bearing artifact names, and fails closed instead of silently replacing
    or escaping checksum entries.
  - **Mode-scoped topology inputs are rejected before I/O.** Kafka, MongoDB,
    RabbitMQ, and Elasticsearch settings and connection snapshots reject
    topology and HA fields owned by another deployment mode with static redacted
    diagnostics, closing the off-mode configuration gaps including MongoDB
    `replica_set_name` and RabbitMQ HA settings.
  - **Async lifecycle and strategy edges are fenced.** Pipeline open outcomes
    ignore stale generations and close-while-opening waits are deadline-bounded.
    Spider-mixin queue claims re-check close state, and time-wheel restore
    validates snapshots outside its state lock.
  - **Backend replies parse without subclass dispatch.** DynamoDB and Memcached
    normalize replies and binary views through exact-type checks and mapping
    copies; health probes fail closed for unrecognized replies; Redis ping
    requires exact `True`; DynamoDB mode and broker ack-token guards use exact
    types; and Mongo/Elasticsearch malformed mapping reads preserve their
    sentinel.
  - **Dead Pulsar consumer helper removed.** The unreachable `_ensure_consumer`
    cache path and its dedicated lock were deleted; receive pumps remain the
    sole consumer-subscription path.
  - **RabbitMQ reconnect preserves drain control exceptions.** `connect()`
    captures the `KeyboardInterrupt`/`SystemExit` returned by
    `GenerationLeaseGate.drain()` and re-raises it after cleanup, matching the
    other drain callsites.
  - **Connection retry telemetry only reports performed retries.**
    `on_retry` is emitted after the deadline check and backoff interrupt check,
    so deadline-truncated or interrupted connects no longer report attempts
    that never started.
  - **Single-chunk snapshot restore skips redundant assembly copying.** The
    validated immutable chunk is used directly; multi-chunk snapshots still
    join once.
  - **Batched storage no longer carries a test-only tail requeue helper.** The
    diverged `_requeue_tail` path was removed in favor of the live snapshot
    recovery helper, and storage/monitor docstrings now match lock, flush, and
    gauge behavior.
  - **Documentation metadata and pyramid contracts are enforced.** Every active
    leaf document carries a section-appropriate metadata block, live docs and
    the changelog use topic-named language instead of review-round identifiers,
    and repository hygiene tests enforce the metadata contract.
  - **Matching Scrapy breaker apply now promotes env-fallback provenance.**
    A matching explicit policy still keeps the live breaker instance and
    its CLOSED / OPEN / HALF_OPEN state. It now clears the env-fallback
    flag so a later differing apply cannot take the override arm and
    replace an OPEN breaker with a fresh CLOSED one.
  - **Dupefilter close no longer waits forever for a hung clear.** The
    `_clear_in_progress` wait uses the same deadline-bounded drain helper
    as quiescence, and escalates to `BackendOperationTimeout` after
    `drain_timeout_s`.
  - **Unset Scrapy crawler stats no longer abort mixin setup.** Scrapy 2.18+
    raises `RuntimeError` when `Crawler.stats` is read before the crawl starts,
    and `Crawler.crawl()` creates the spider before it applies settings. Mixin
    `setup_backend()`, `get_dupefilter()`, `get_scheduler()`, and the queue and
    pipeline stat helpers still used `getattr`, which only swallows
    `AttributeError`, so a real crawler crashed while wiring the monitor.
    Those reads now use the same late-attribute helper as the component
    factories and treat an unset collector as “no stats yet.”
  - **SQS `clear_queue` refuses to run on the reactor thread.** The
    purge barrier sleeps out AWS's full 60-second destructive window while
    holding the per-queue lifecycle lock; on the reactor thread that is a
    crawl-wide freeze. The guard raises before the lease is taken with a
    safe-listed message naming the worker-thread alternatives; off-reactor
    callers keep the existing contract unchanged.
  - **`ring_buffer` `full_policy="block"` degrades to reject on the
    reactor thread.** The block arm's Condition wait has no deadline — a full
    buffer with no consumer on the reactor thread was a permanent hang one
    setting away. Worker threads keep true blocking semantics.
  - **The failed-release repair backlog is capped.**
    `_pending_release_leases`/`_pending_release_managers` grew without
    bound under a release-failure loop, pinning managers indefinitely. Past
    `MAX_PENDING_RELEASES` (256) a new failed release is dropped without a
    retry record and a one-shot warning names
    `ConnectionManager.retry_pending_releases()` as the drain.
  - **Managers warn once when retry backoff typically cannot fit
    the reactor IO budget.** Full jitter draws each wait from
    `uniform(0, cap)`, so the expected total wait is half the sum of the
    per-attempt caps; when that expectation exceeds
    `SCRAPY_REACTOR_IO_TIMEOUT`, connect retries will be deadline-truncated
    before every configured attempt runs and the manager now says so once
    (naming attempts, base delay, and budget). The default policy (3
    attempts, 1 s base — expected 3.5 s of the 5 s budget) stays quiet. The
    runbook documents the worst-case synchronous connect latency formula.
  - **Deferred backend-client close failures are no longer silent.**
    `GenerationRecord.finalization_errors` had no reader on any teardown path,
    so a deferred (reentrant-disconnect) client close that raised vanished with
    the record. The gate now emits one static ERROR diagnostic naming the
    generation; the error object stays off the log because driver close
    messages are not redaction-reviewed.
  - **`BatchedStorageStrategy` no longer hangs `close_spider` on a
    wedged backend, and no longer abandons buffered items on a slow-but-healthy
    one.** The `_flush_lock` acquisition is bounded (`_FLUSH_LOCK_TIMEOUT_S`),
    and `close()` loops the age-flusher join to a hard `_CLOSE_DRAIN_DEADLINE_S`
    (30s) so a progressing flush completes and the final drain runs.
  - **All nine connect()-capable backends carry an `except BaseException`
    cleanup arm** (Ctrl+C/SystemExit during connect no
    longer leaks half-constructed clients/producers/threads), ElasticSearch
    `pop()`/`is_connected()`/`ping()` catch the broad `(ApiError, TransportError)`
    tuple, and the DynamoDB
    candidate→publish window has the same cleanup as rabbitmq/redis.
  - Queue publication durability is now proved by the same operation that pushes
    through one exact backend/circuit-breaker generation. Strategy routes are
    frozen before serialization, so mutable delay defaults cannot flip a probed
    backend route into process-local holding (or the reverse). Legacy
    `QueueStrategy.is_push_durable()` claims and custom queue return values no
    longer authorize persistent dedup markers; only a literal operation receipt
    does. Existing third-party `QueueBackend.push()` implementations remain
    source compatible and default to volatile, with durability-required transfers
    rejected before mutation. Redis, MongoDB, ElasticSearch, Kafka, RocketMQ,
    Pulsar, and SQS opt into worker-crash durability. RabbitMQ does so per
    connected snapshot only when the queue is durable, non-auto-delete,
    non-exclusive, and uses persistent delivery mode 2; publisher confirmation
    alone is insufficient. Circuit-breaker proxies now wrap the combined
    operation and forward `requires_ack` / `supports_concurrent_ack` without ABC
    defaults shadowing the backend. Unknown custom queue results (`False`, `True`,
    `None`, or another truthy value) all take the volatile marker path.
  - Time-wheel slot drains now retain ownership until each live-backend push
    returns. A backend or process-control failure keeps the failing entry and the
    unattempted tail in their original order without restoring the successfully
    published prefix. Future entries remain in place throughout the scan, so an
    asynchronous signal cannot strand a cleanup marker or a partial rotation; an
    accept-then-interrupt boundary may replay only the ambiguous current entry,
    preserving the documented at-least-once bias.
  - `BackendScheduler` now performs a read-only duplicate check, publishes the
    request to a crash-durable queue boundary, and only then records the
    persistent fingerprint. Failed or interrupted pushes discard local intent
    without removing another worker's marker, eliminating ghost fingerprints for
    work no queue accepted. Concurrent workers may enqueue the same absent
    fingerprint (safe at-least-once replay); process-local queue strategies use a
    bounded lifecycle-local dedup shadow instead of a persistent marker. Broker
    redeliveries carrying source tokens receive another durable handoff before
    ACK. `BackendQueue.push()` retains its stable `None` return, Scrapy's boolean
    `request_seen()` contract is unchanged, and custom queue/dupefilter fallbacks
    retain their public API and capability-selection shapes. The no-ghost
    guarantee applies only to the bundled atomic pair (or an explicit compatible
    atomic dupefilter); legacy boolean-only fallback keeps best-effort rollback.
    Third-party `QueueStrategy` durability fails closed: the base hook returns
    `False`, older duck-typed strategies without the hook are also volatile, and
    the later operation-bound receipt hardening above supersedes pre-push hook
    claims entirely. Class-level `BackendQueue.push` monkeypatches are
    honored by a definition-time identity fence. Reservation reprs omit request
    and owner data, monitor fences use invocation identity instead of reusable
    frame IDs, and failed custom-filter close keeps its manager alive for retry.
    With lossy `ring_buffer` `drop_oldest`, the overwritten request remains in
    the bounded local shadow until shadow eviction or lifecycle end.
  - Batched storage records now retain the exact caller-provided backend through
    threshold, manual, age, close, and partial-failure retry drains. Mixed callers
    can no longer redirect an earlier buffered item to the latest backend; global
    insertion order, TTL values, and existing public signatures remain unchanged.
    Calls that all supply the same backend capability retain their previous trace.
  - Ordinary duplicate-filter telemetry failures can no longer invalidate an
    already-recorded fingerprint or retry reservation. Custom monitor events are
    serialized through a shared FIFO after the lifecycle lock is released,
    preserving event enqueue order without making peer requests wait for a
    callback. Transactional misses now settle after queue success/failure and are
    therefore outcome-ordered. The FIFO is bounded and drops complete telemetry
    batches under a stuck observer instead of growing without limit. Ordinary
    monitor failures are isolated across hit, miss, saturation,
    capacity, and backend-outage paths, including hook lookup. The memory filter
    retains its insertion-only, saturation-before-miss cadence.
  - Delay/time-wheel snapshots persist remaining delay plus wall-clock context and
    rebase to the new process's monotonic clock; old absolute monotonic deadlines
    no longer drift across host restart.
  - `BackendScheduler.close()` didn't reset `_signals_connected`, preventing
    ack/nack re-wiring on scheduler reuse.
  - Connection pool leak: a failed `connect()` now calls `disconnect()` on
    the half-built backend, releasing the pool the client constructor had
    already allocated (previously leaked one pool per retry under network
    instability).
- **Configuration bounds, validation, and connection diagnostics.**
  - **MongoDB and Elasticsearch distinguish invalid members from outages.**
    `contains()` and `remove()` now reject text, numbers and `None` with
    `TypeError` even when disconnected, just like `add()`. Fix the caller
    rather than retrying the connection. Valid member IDs are unchanged.
  - **MongoDB URI database paths share the direct database character grammar.**
    Percent-encoded whitespace such as `%20` or Unicode `%C2%A0` is rejected by
    the URI validator just like the dedicated `database` field, through one
    shared predicate.
  - **Connect-failure messages report attempts made, not the configured
    maximum.** When the reactor IO deadline or a concurrent retirement truncated
    the retry loop, the error claimed all configured attempts ran while the
    `on_retry` monitor events said otherwise. The message now carries the true
    count and the exhaustion buffers an `on_error("connect", ...)` monitor event
    (surfacing as `errors/connect` in stats), dispatched after manager locks
    release.
  - **Key-name validation anchors at the string's absolute end.**
    `KEY_NAME_PATTERN` used `$`, which matches before one trailing newline in
    `re.match` mode, so `"queue\n"` passed validation and leaked a newline into
    every key-derived physical name (queues, storage keys, snapshots) across
    the validator's seven importing surfaces. The pattern now uses `\Z`
    (mirroring `TOPIC_NAME_PATTERN`), sibling settings-layer name patterns are
    aligned on `\Z` as drift hardening (they consume via `fullmatch` and were
    never vulnerable), and direct Memcached storage keys carry the server-side
    250-byte ceiling before any write is lost to a driver rejection.
  - **SQS and RocketMQ check the actual payload size before sending.** SQS
    accepts 1–786,432 raw bytes before base64 encoding. RocketMQ enforces
    the `max_message_size` captured at connection time instead of leaving
    the check to the broker. Both raise `QueueError(operation="push")`
    for size violations, even when a `bytes` subclass
    overrides its length, truth value, or conversion to `bytes`.
  - **RocketMQ `send_timeout` is capped at 300,000 ms** (and the
    per-request timeout at `_MAX_REQUEST_TIMEOUT_S=300` s) so a stray-zero typo
    cannot wedge the gRPC per-RPC deadline for hours.
  - **Redis socket timeouts and ElasticSearch `request_timeout` reject
    non-finite values and are capped at 86,400 s.** Previously `Field(ge=0)`
    accepted `inf`, which made the underlying driver call `socket.settimeout(inf)`
    and raise an `OverflowError` (an `ArithmeticError`, not an `OSError`) that
    escaped the driver's `OSError` trap and wedged connect retries.
  - **RabbitMQ `heartbeat` is capped at 65,535** to match the AMQP
    `Tune-Ok` unsigned-short bound (sibling to the existing `max_priority`
    `le=255`); larger values previously crashed connection negotiation with an
    opaque `struct.error`.
  - **`monitor_pop_rate_window_s` is capped at 86,400 s (24h).** An
    unbounded window previously let the pop-timestamp deque grow without
    eviction (soft-OOM by misconfiguration).
  - **Full-jitter connection backoff is capped at `_MAX_BACKOFF_S=3600`**
    so a huge `SCRAPY_RETRY_DELAY` cannot overflow `time.sleep` to `inf`.
  - **`SCRAPY_CIRCUIT_BREAKER_RESET_TIMEOUT` is bounded by
    `CIRCUIT_BREAKER_MAX_RESET_TIMEOUT_S=3600`** (and a boolean
    `failure_threshold` is rejected); previously `inf` wedged the breaker OPEN
    forever with no self-heal.
  - **`BatchedStorageStrategy` rejects NaN `threshold`/`max_buffer_age_s`.**
  - **`DelayQueueStrategy.set_monitor` is wired** so the
    `queue/delay_depth` operability gauge actually emits.
  - `cluster_max_redirects` now controls the instance-local redis-py protocol
    continuation budget (initial attempt plus the configured MOVED/ASK/TRYAGAIN
    follow-ups) without changing the zero-replay transport policy. Opt-in
    `decode_responses` now uses lossless surrogate escaping so arbitrary binary
    queue/storage values round-trip instead of failing after an atomic pop has
    already removed the message.
  - The security policy now correctly describes `_RedactedStr` as a repr-only
    accidental-display guard. Ordinary string formatting, direct `%s`/f-string
    logging, and serialization can expose the underlying SDK credential by
    design; this is a documentation correction with no runtime behavior change.
- **Broker and datastore correctness.**
  - **Elasticsearch uses one snapshot for a set member's ID and body.**
    A change to the source buffer between hashing and encoding can no longer
    put the wrong body under a member ID. Queue, set and storage operations
    also ignore subclass buffer overrides. [Check affected writers](../docs/06-guides/user-guides/migration-guide.md#direct-backend-payloads)
    rather than reindexing all documents.
  - **MongoDB no longer treats every insert conflict as a duplicate.**
    `add()` confirms the exact set name and fingerprint on the primary before
    returning `False`. An unconfirmed conflict raises `BackendConnectionError`
    so the duplicate filter allows the request through.
  - **MongoDB set and storage operations respect exact scalar identifiers.**
    A different spelling or an array containing the name no longer qualifies
    for lookup, removal or replacement. Unique indexes still apply and are not
    rebuilt. Direct `store()` calls reject nonbinary data before replacement.
  - **MongoDB storage reads check one expiration timestamp.** Cleanup matches
    the exact key and the date checked. Unrelated BSON dates no longer break
    reads; an undecodable `expireAt` raises a redacted `StorageError`.
  - **RabbitMQ backend revalidation matches settings and validates priority
    strictly.** Direct snapshot validation rejects nonzero byte-based
    `prefetch_size` and `STANDALONE` + `cluster_nodes` through the same shared
    predicates as settings construction; public push validates exact non-bool
    finite priority before locks/driver I/O, while the direct durable-push
    boundary keeps its redacted `QueueError` contract.
  - **Elasticsearch delete-by-query response validation accepts huge integers.**
    `requests_per_second` now checks `math.isfinite` only for floats, so a
    huge JSON integer can no longer raise a raw `OverflowError` past the
    sanitized response-error boundary.
  - **Elasticsearch pop retries a DELETE 404 the same way it retries 409.**
    Concurrent CAS losers commonly see 404 after the winner deleted the
    hit; three losses still return `None` instead of a hard `QueueError`.
  - Redis Sentinel no longer forwards TLS-only keywords into a plaintext
    discovered-master pool. Non-TLS Sentinel generations can now construct their
    real redis-py managed data connection across the supported 8.x range;
    TLS still selects the managed SSL connection and forwards the complete trust
    bundle to both control and data planes.
  - Redis Cluster now maps the redis-py `RedisClusterException` hierarchy (which
    is separate from `RedisError`) into the existing health/queue/set/storage
    contracts. Public operation messages no longer copy driver, command,
    response, or payload text, and terminal errors rebuild without the original
    exception chain (`__cause__`/`__context__` unset); use protected telemetry
    when driver diagnostics are required.
  - An unset Redis per-pool connection limit now maps to the stable redis-py 8.x
    effectively-unbounded value instead of inheriting redis-py 8's new default
    cap of 100.
  - Pulsar `consumer_type="Key_Shared"` now maps to the real Python SDK member
    `ConsumerType.KeyShared`; permissive whole-module mocks had fabricated the
    misspelled attribute and hidden the production failure. Tests now retain the
    installed Pulsar, boto3, and pymemcache modules during collection and patch
    only per-test constructor seams, eliminating order-dependent module identity
    splits and accidental deletion of SDKs another test imported.
  - DynamoDB `delete()` now distinguishes an absent item from a malformed
    `DeleteItem(ALL_OLD)` response. Only a complete old item carrying the
    requested table partition key reports `True`; malformed service/emulator
    responses raise `StorageError(operation="delete", key=...)`. SDK diagnostic
    text is not copied into the public error message, and SDK-call failures
    discard the original exception chain (`__cause__`/`__context__` unset);
    inspect protected telemetry when provider diagnostics are required.
  - Redis blocking pop now polls the same atomic Lua pop used by the non-blocking
    path, eliminating the `BZPOPMIN` followed by payload-read crash window.
  - Kafka ack tokens include topic, partition, offset, and consumer generation;
    stale or cross-topic tokens cannot commit an unrelated delivery.
  - RabbitMQ ack tokens include channel generation; a delivery tag reused after
    reconnect cannot be acknowledged by an old completion.
  - Pulsar ack tokens remain bound to the consumer/topic that issued them rather
    than following the backend's latest subscription.
  - Invalid/missing Base64 SQS bodies are best-effort deleted before raising
    `QueueError`, preventing poison redelivery below the `BackendQueue` layer.
  - Redis ZSET member collision silently dropping identical payloads.
  - `BackendQueue.pop` losing callback/errback on deserialization (spider
    passthrough).
  - MongoDB `ttl()` returning `-1` for missing keys (now `None` per contract).
  - Redis `ttl()` returning `-1` for missing keys (now `None`).
  - RocketMQ consumer never subscribed to topics (pop always returned None) —
    also fixed missing `consumer.start()`.
  - RabbitMQ `_ensure_queue_exists` re-declaring queues with different args,
    killing the channel via `PRECONDITION_FAILED`. Now tracks declared queues
    in-session.
  - ElasticSearch pop non-atomic (search-then-delete race) — now uses
    optimistic locking via `if_seq_no` / `if_primary_term`.
  - Redis Lua pop decode_responses=True regression (str not bytes).
  - `ConnectionManager._attempt_connection` leaving half-connected backend
    on failure — now assigns `self._backend` only after `connect()` succeeds.
  - MongoDB `clear_storage` prefix `[:128]` silent truncation — removed;
    `re.escape()` already neutralizes regex injection.
  - `BackendSpiderMixin._build_backend_settings` RabbitMQ branch fell
    through to the ElasticSearch branch when `rabbitmq_url` was unset, so a
    spider carrying both RabbitMQ and ElasticSearch shortcut attributes
    could merge ES settings into a RabbitMQ backend.
  - ElasticSearch `ttl()` returned `-1` for missing keys — now `None`,
    matching Redis and MongoDB (callers can distinguish "absent" from
    "expired").
  - RocketMQ `ping()` docstring overstated "responsive" — it is a
    local-state check, not a broker round-trip.
  - Kafka `pop()` re-subscribed the consumer on every call (even for the
    same queue); now caches the subscription, mirroring RocketMQ's pattern.
- **Serialization, discovery, and test tooling.**
  - **The pipeline close-retry test no longer depends on thread ID reuse.**
    The original caller retries while a store is still active. The test checks
    that only this caller closes the strategy and the manager closes once.
  - **Pipeline tests now assert the expected observer failure.** A passing
    test no longer leaves an unhandled Deferred error in the logs. A separate
    test checks that a retried close observer reports success only after the
    caller's operation completes.
  - **`poe audit` and `poe full` no longer report transitive imports as
    missing.** The isolated dependency check now includes the locked runtime
    packages alongside deptry. No dependency rules or exceptions changed.
  - **Queue round-trip tests now compare raw header values.** They exercise the
    production decoder with repeated values, embedded commas, empty values and
    non-UTF-8 bytes. The wire format is unchanged.
  - **JSON codec nesting is bounded independently of the interpreter.**
    Payloads nested more than 900 containers deep are rejected with the fixed
    `ValueError("JSON payload nesting is too deep")`: `deserialize()` runs a
    linear scan before `json.loads` and `serialize()` normalizes
    `RecursionError`, keeping deep-input behavior identical on Python 3.11
    (C-scanner recursion limit) and 3.12+. Python 3.12+ `PurePath` decoding
    now reads `_tail_cached` without dispatching hostile path hooks.
  - **Audit-waiver validation is stricter and timezone-independent.**
    Advisory IDs and `@owner` handles use anchored grammars, package names use
    PEP 503 canonicalization for lock/fixture lookup, missing lock package names
    raise `WaiverPolicyError`, the exactly-one-waiver invariant lives in
    `validate_waivers()`, and expiry uses UTC.
  - **Packaging excludes and manifest guards mirror `.gitignore`.** Generated
    build outputs, editor/OS artifacts, and local tool state (for example
    `build/`, `dist/`, `.idea/`, `.history/`, `MANIFEST`, `*.spec`, translation
    catalogs, and OS artifacts) are excluded from sdist/wheel sources and
    rejected by both CI and release manifest guards.
  - **The artifact floor test isolates uv's cache and bounds its runtime.**
    `tests/test_scrapy_version_safety.py` gives `uv build` a temporary
    `UV_CACHE_DIR` and a timeout instead of depending on a writable home cache.
  - **Loopback-only probes and subprocess tests are hermetic.** The Scrapy
    engine probe and Memcached timeout probe skip with the classified
    `loopback bind unavailable` reason when local bind is restricted; trace
    probe children disable pytest-cache/bytecode writes; and the pyrefly
    public-API subprocess check has a timeout.
  - **`JSONSerializer.deserialize` decodes in a single pass.** The
    marker decode (bytes/datetime/date tags, escaped dicts, legacy
    `__b64__`) previously re-walked the fully-built value tree after
    `json.loads`; it now folds into `object_pairs_hook`, which parses
    depth-first with children already decoded. The escape, corrupt-marker
    fallthrough, and duplicate-key rejection contracts are bit-identical
    (verified against the pre-change implementation and the property
    round-trip suite); serialize's bottom-up walk remains — the marker
    escape contract requires encoding children before parents inspect
    them, which `json.dumps(default=...)` cannot express.
  - Third-party backend discovery now validates that entry-point names equal
    descriptor `backend_type` values, validates both dotted class paths, and
    rejects all duplicate third-party names. Broken/conflicting plugins are
    reported through logging instead of `warnings.warn`, so an application's
    warnings-as-errors policy can no longer make them hide bundled backends.
  - **Registry entry-point discovery no longer emits 5 ``SelectableGroups`` deprecation warnings** (#38).
    ``_discover_entry_points`` branched on ``sys.version_info`` to use the legacy
    ``entry_points().get(group, [])`` dict form on Python 3.10/3.11 — based on the
    false premise that ``entry_points(group=...)`` was unavailable before 3.12 (it
    has been available since 3.10). The dict form emitted ``SelectableGroups dict
    interface is deprecated`` on every 3.10/3.11 run and was removed in 3.12.
    Collapsed to keyword-only; the version branch, ``import sys``, and the
    dual-shape Test 7 contract were removed.
  - **Removed unreachable ``isinstance(e, (KeyboardInterrupt, SystemExit))`` re-raise inside
    ``ConnectionManager.connect()``'s ``except Exception`` block** (#39). The check was dead
    code — ``KeyboardInterrupt``/``SystemExit`` inherit from ``BaseException`` (not ``Exception``),
    so ``except Exception`` never catches them and the inner ``isinstance`` could never match.
    Behavior is unchanged (KI/SystemExit still propagate via not being caught); 4 surrounding
    coverage gaps on the hot-path module closed (96.28% → 98.55% reliable; remaining gap is
    non-deterministic concurrency-path coverage on ``get_backend()``, covered by deterministic protocol tests).
  - `JSONSerializer.serialize` `default=str` silently coerced non-JSON-native
    types (`str(b"x")` → `"b'x'"`). Replaced with smart `_json_default`.
  - Dead code: RocketMQ `PushConsumer` import, Redis commented-out mode
    validation.
  - **Multi-backend isolation: hardened `ConnectionManager` registry key** (#14).
    The registry key used `json.dumps(settings, default=str)`, whose lossy
    `str()` could collapse two semantically-different settings to one key (e.g.
    `datetime(2024,1,1)` and the string `"2024-01-01 00:00:00"`), silently
    sharing one connection manager (wrong backend conn / wrong DB index). The
    `default` now type-tags non-JSON values so distinct types render distinctly;
    pure-JSON settings keys are byte-identical to the prior form (backward
    compatible). The `except` fallback was also hardened — the old
    `str(sorted(settings.items()))` raised on mixed-type dict keys, masking the
    real settings behind a `TypeError`.
- **Redaction, hot-path performance, and supply-chain security.**
  - Backend names, queue keys, payload diagnostics, and monitor tags are bounded
    and redacted at public boundaries. Hostile subclasses and unrepresentable
    values cannot trigger protocol hooks during validation or error handling.
  - **Hot-path micro-fixes.** The dupefilter computes request
    fingerprints outside the lifecycle condition (the fingerprinter reference
    is assigned only at construction, but a custom fingerprinter's user code
    must not extend the critical section peers wait on); the Scrapy
    fingerprint function is resolved once per process instead of re-imported
    per request; and Redis push/pop reuse one compiled Lua `Script` wrapper
    per connection instead of constructing a new wrapper per operation
    (reconnects replace the cache wholesale).
  - **Transactional dupefilter protocol resolution is ~3× faster per
    request.** `enqueue_request` resolved `_atomic_dupefilter_methods` on every
    call (re-measured 15.8 µs), dominated by six MRO declaration-rank walks.
    The ranks are now cached per `(type, name)` — sound because the resolver's
    instance-`__dict__` guard was extended to cover every ranked name
    (per-instance shadows of `commit_volatile_reservation` or
    `_atomic_protocol_request_seen` now reject the protocol outright, matching
    the established "class-level protocol" policy), and repeated resolution
    measures ~5 µs. Cache-safety semantics are pinned by tests.
  - The core Scrapy TLS identity dependency now requires `pyasn1>=0.6.5,<0.7`,
    excluding CVE-2026-59884/59885/59886 and the later decoder advisories from
    Scrapy's service-identity TLS path. The locked graph upgrades only pyasn1;
    the separate historical Scrapy advisory still has no fixed release.

### Removed

- **Dead code, configuration, and unsafe APIs.**
  - Unused `_legacy_request_is` helper removed from `dupefilter/dupefilter.py`.
  - **RocketMQ dead config: `producer_group`, `set_topic_prefix`,
    `storage_topic_prefix`** settings. The apache rocketmq-python-client
    5.1.1 gRPC `Producer` is group-less (group is consumer-side only), and
    RocketMQ is queue-only by design (set/storage backends raise
    `ConfigurationError` at config time). These Fields were declared with defaults
    but had zero consumers — operators who set them got silent ignore. With
    `extra="forbid"`, setting them now raises a clear `ValidationError` instead of
    silently misconfiguring (fail-fast vs the prior silent footgun).
  - `BackendQueue.peek()` — non-atomic, documented as unsafe, no production
    callers.
  - Orphaned `[tool.mutmut]` config section (that tool was removed in the
    test-dep trim).
- **Repository and dependency hygiene.**
  - The tracked `.cursor` bootstrap scripts are gone. Local agent tooling state
    (`.cursor`, `.codegraph`, `.benchmarks`, `.mcp.json`) now stays outside Git.
  - 29 unused test dependencies (see Changed: test group trimmed).

Historical pre-1.0 round narratives (Rounds 8, 8d, 9, and 10) live in
[changelog-round-notes.md](https://github.com/azwpayne/scrapy-extension/blob/main/docs/08-archive/changelog-round-notes.md).
