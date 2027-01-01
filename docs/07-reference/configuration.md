# Configuration reference

- **Status:** active
- **Owner:** scrapy-extension maintainers
- **Last reviewed:** 2026-12-26
- **Related:** [migration guide](../06-guides/user-guides/migration-guide.md), [runbook](../05-runbooks/runbook.md), `scrapy_extension.settings`

**Choose the backend for each role before setting connection details.**
Global controls select the services. Each service reads its own settings,
so verify the prefix and value types before starting workers.

## At a glance

- **Contract:** global controls use the `SCRAPY_` environment prefix
  (case-insensitive); backend settings use their own prefixes
  (`SCRAPY_REDIS_`, `SCRAPY_MONGO_`, `SCRAPY_KAFKA_`, `SCRAPY_RABBITMQ_`,
  `SCRAPY_ELASTICSEARCH_`, `SCRAPY_ROCKETMQ_`, `SCRAPY_PULSAR_`,
  `SCRAPY_MEMCACHED_`, `SCRAPY_SQS_`, `SCRAPY_DYNAMODB_`). Unknown nested
  fields and unknown flat/environment names under the selected bundled backend
  prefix fail fast on the component and connection-manager path.

### Which values pass validation?

- **Scalar grammar:** bundled models share one strict grammar — exact `bool`
  values programmatically (with documented environment text variants),
  canonical base-10 numeric text from environment or secret-file sources,
  finite unsigned decimal floats, exact `BackendType` or registered strings for
  `backend_type`, and JSON arrays for list values from the environment.
- **Mode-scoped topology:** Kafka `cluster_brokers` /
  `confluent_bootstrap_servers`, MongoDB `replica_set_members` /
  `mongos_routers` / `replica_set_name`, RabbitMQ `ha_mode` / `ha_params` /
  non-default `ha_sync_mode`, and Elasticsearch `cloud_id` are rejected outside
  their owning deployment mode instead of being silently ignored.

### What limits apply at startup?

- **Key limits:** Redis namespaces are 1–128 characters matching
  `[a-zA-Z0-9._-]+`; Elasticsearch logical names are capped at 256 UTF-8
  bytes and configured index names are 1–255 ASCII characters starting with a
  lowercase letter or digit; Memcached direct storage keys are limited to 250
  bytes; Bloom and Cuckoo allocations are capped at 128 MiB; remote plaintext
  or HTTP is denied by default; bundled URI/DSN validators reject userinfo and
  credential-bearing query options.
- **Error family:** direct explicit-argument construction raises pydantic
  `ValidationError` for field bounds/enums and some scalar-grammar failures;
  `ConfigurationError` covers cross-field, capability, unknown-name,
  boolean/backend-integer scalar-grammar, and malformed environment-scalar
  failures. Component and connection-manager startup rebuild both families as
  redacted `ConfigurationError`, and `model_validate*()` share the redacted
  boundary.

`Settings` uses the `SCRAPY_` prefix (case-insensitive), rejects unknown constructor fields, and supports environment-variable loading. Backend settings use their own prefix: `SCRAPY_REDIS_`, `SCRAPY_MONGO_`, `SCRAPY_KAFKA_`, `SCRAPY_RABBITMQ_`, `SCRAPY_ELASTICSEARCH_`, `SCRAPY_ROCKETMQ_`, `SCRAPY_PULSAR_`, `SCRAPY_MEMCACHED_`, `SCRAPY_SQS_`, and `SCRAPY_DYNAMODB_`.

Bundled models share one strict scalar grammar. Programmatic boolean fields require exact `bool` values; environment, dotenv, and `_secrets_dir` secret-file text also accept case-insensitive `true`/`false` and `1`/`0`. Integer fields accept exact Python `int` values (or canonical base-10 text from environment or secret-file sources), and float fields accept finite numbers or canonical unsigned decimal text; non-finite, signed, padded, or leading-zero environment variants are rejected. Programmatic `backend_type` requires an exact `BackendType` member or exact registered string; lookalike classes and subclassed bools are rejected without class/protocol dispatch. Malformed bundled environment scalar text raises `ConfigurationError` attributed to the model field (`setting_name=<field>`, `setting_value=None`). Direct construction keeps `pydantic.ValidationError` for field bounds/enums and other Pydantic schema failures; some direct scalar-grammar failures also surface as redacted `ValidationError` (notably float fields other than Memcached timeouts, and base `Settings` integer fields), while boolean/backend-integer scalar-grammar and policy validators raise `ConfigurationError`. Component and connection-manager startup rebuilds both families as redacted `ConfigurationError`. List values from the environment are JSON arrays, for example `'["https://es1:9200"]'`.

Component and strategy settings parsed by the factories use the same strict numeric grammar: integer settings reject booleans, numeric subclasses, surrounding whitespace, leading zeroes, underscores, and exponent/decimal text (canonical signed base-10 text is accepted where the setting's bounds permit); float settings accept only finite numbers or canonical decimal text, including a leading minus. Rejections are `ConfigurationError` naming the setting. Boolean component settings accept exact booleans, documented `0`/`1`, or case-insensitive `true`/`false` text. Programmatic values that overflow float conversion (for example a 400-digit integer for a float field or Memcached timeout) fail closed as the field's typed redacted error without echoing the integer.

### Global settings

| Variable | Default | Purpose |
| --- | --- | --- |
| `SCRAPY_BACKEND_TYPE` | `redis` | Fallback backend for queue, set, and storage. |
| `SCRAPY_SERIALIZER` | `json` | Wire serializer; currently JSON only. |
| `SCRAPY_RETRY_ATTEMPTS` / `SCRAPY_RETRY_DELAY` | `3` / `1.0` | Connection-establishment retry policy. |
| `SCRAPY_REACTOR_IO_TIMEOUT` | `5.0` | Maximum reactor-facing wait budget, bounded to 60s. |
| `SCRAPY_QUEUE_MAX_ITEM_BYTES` | `1048576` (1 MiB) | Positive integer. Maximum bytes per serialized request on push and pop. [Check the backlog before lowering it](../05-runbooks/runbook.md#the-per-item-byte-cap). |
| `SCRAPY_PIPELINE_MAX_ITEM_BYTES` | `1048576` (1 MiB) | Positive integer. Maximum bytes per serialized item before storage or batching. Independent of the queue limit. |
| `SCRAPY_DEDUP_STRATEGY` | `set` | `set`, `memory`, `bloom`, or `cuckoo`; local filters are per-process. |
| `SCRAPY_QUEUE_STRATEGY` | `passthrough` | Queue scheduling strategy; see [Queue semantics](../../README.md#queue-semantics--scrapy_queue_strategy). |
| `SCRAPY_STORAGE_STRATEGY` | `passthrough` | `passthrough` or `batched`. |
| `SCRAPY_STORAGE_BUFFER_MAX_AGE_S` | unset (`None`) | Optional age-based flush window for `batched` storage. |
| `SCRAPY_STORAGE_BUFFER_MAX_PENDING` | unset (`None`; defaults to 2× the fixed 100-item flush threshold, i.e. `200`) | Accepted-but-unpersisted item cap for `batched` storage; must be an integer at least the fixed `100`-item flush threshold (no setting exposes the threshold). |
| `SCRAPY_DEDUP_STRICT` | `false` | Reject per-process dedup strategies instead of warning. |
| `SCRAPY_PIPELINE_MAX_STORAGE_ERRORS` | `10` | Consecutive store failures before surfacing an error; `None` opts into loss. |
| `SCRAPY_CIRCUIT_BREAKER_ENABLED` | `false` | Opt-in fail-fast breaker for backend operations. |
| `SCRAPY_CIRCUIT_BREAKER_FAILURE_THRESHOLD` / `SCRAPY_CIRCUIT_BREAKER_RESET_TIMEOUT` | `5` / `30.0` | Breaker trip count and half-open delay (reset capped at 3600s). |
| `SCRAPY_BACKPRESSURE_PAUSE_AT` / `SCRAPY_BACKPRESSURE_RESUME_AT` | unset | Queue-depth hysteresis; unset disables throttling. |
| `SCRAPY_QUEUE_DEPTH_SAMPLE_EVERY` | `100` | Pop operations between depth probes. |
| `SCRAPY_QUEUE_COMPOSITE_GROUP` | `global` | For `composite`: pool requests (`global`), rotate sources (`round_robin`), or allocate turns by weight (`weighted_fair`). Missing source defaults to `default`. |
| `SCRAPY_QUEUE_COMPOSITE_WEIGHTS` | `{}` | Map source strings to positive integer request weights. Nonempty only for `weighted_fair`. Unlisted sources have weight 1. |
| `SCRAPY_QUEUE_COMPOSITE_ORDER` | `fifo` | For `composite`: `fifo`, `lifo`, `priority` or `aging_priority` within each group. See [example](../../README.md#composable-local-scheduling). |
| `SCRAPY_QUEUE_COMPOSITE_AGING_SECONDS` | `1.0` when aging | Positive seconds per priority point since becoming ready. Set only for `aging_priority`. |
| `SCRAPY_QUEUE_DELAY_MAX_HELD` | `100000` | Soft cap on delayed `delay` or `composite` in-process items (warn-once; `<= 0` disables the warning). |
| `SCRAPY_MONITOR_BACKPRESSURE_THRESHOLD` / `SCRAPY_MONITOR_POP_RATE_WINDOW_S` | `1000` / `60.0` | Monitoring signal thresholds (pop-rate window capped at 86400s). |

### Component and strategy settings

These keys are read by the component factories and strategy builders rather than by the `Settings` model. Strategy selectors are in the table above; the remaining knobs are:

| Variable | Default | Purpose |
| --- | --- | --- |
| `SCRAPY_BACKEND_SETTINGS` | empty dict | Global nested backend settings; takes precedence over flat settings and environment variables. |
| `SCRAPY_ACK_UNSAFE_CONCURRENT_REQUESTS` | `false` | Safety opt-out allowing a single-slot-ack queue backend under `CONCURRENT_REQUESTS > 1`. |
| `SCRAPY_QUEUE_KEY` / `SCRAPY_DUPEFILTER_KEY` | `scheduler-queue:{project}:{spider}` / `dupefilter:{project}:{spider}` | Component keys; literal values are the legacy/shared-key escape hatch. |
| `SCRAPY_QUEUE_LEGACY_BODY_FORMAT` | `auto` | Decode unmarked bodies as Base64 with UTF-8 fallback. Choose `utf8` for raw text or `base64` for strict decoding. Marked bodies always use Base64. |
| `SCRAPY_QUEUE_ALLOW_CROSS_SPIDER` | `false` | Skip project/spider identity checks, including malformed stamps. Use only for externally routed shared queues. Does not bypass priority or request validation. |
| `SCRAPY_DUPEFILTER_CLEAR_ON_OPEN` | `false` | Clear prior fingerprints when the filter opens. |
| `SCRAPY_DEDUP_MEMORY_MAXSIZE` | `1000000` | Memory-filter LRU cap (`None` unbounded; otherwise `>= 1`). |
| `SCRAPY_DEDUP_BLOOM_CAPACITY` / `SCRAPY_DEDUP_CUCKOO_CAPACITY` | `1000000` | Expected item capacity (`>= 1`); Bloom and Cuckoo allocations are capped at 128 MiB and oversized configurations fail before allocation. |
| `SCRAPY_DEDUP_BLOOM_ERROR_RATE` / `SCRAPY_DEDUP_CUCKOO_ERROR_RATE` | `0.001` | Target false-positive rate (`0 < rate < 1`); Cuckoo also rejects rates below its 32-byte SHA-256 fingerprint capacity. |
| `SCRAPY_QUEUE_DELAY_DEFAULT` | `0.0` | Default delay seconds for the `delay` and `time_wheel` strategies (`>= 0`). `composite` uses the same default. |
| `SCRAPY_QUEUE_THROTTLE_MIN_INTERVAL` | `0.0` | For `throttle` and `composite`: minimum seconds between successful deliveries [per strategy instance](../05-runbooks/runbook.md#diagnose-throttled-pops) (`0..3600`). Zero disables throttling. Empty polls do not restart the interval. |
| `SCRAPY_QUEUE_PRIORITY_LEVELS` | `3` | Physical buckets for `priority` (`1..256`). More levels distinguish more priorities but add one backend probe per level to an empty scan. [Drain before reducing the count](../05-runbooks/runbook.md#diagnose-priority-queue-latency). |
| `SCRAPY_QUEUE_TIME_WHEEL_SIZE` / `SCRAPY_QUEUE_TIME_WHEEL_TICKS_PER_SECOND` | `60` / `1.0` | Slots (`1..100000`) and ticks per second (`> 0`). Increasing the rate shortens each tick. To keep the same rotation duration, increase the slot count proportionally. See [release timing](../05-runbooks/runbook.md#diagnose-delayed-requests). |
| `SCRAPY_QUEUE_STEAL_TIMEOUT` | `0.05` | Maximum seconds to wait per peer (`>= 0`), capped by the [time left in the pop](../05-runbooks/runbook.md#diagnose-work-stealing). Set to `0` to check peers without waiting. |
| `SCRAPY_QUEUE_WORKER_ID` / `SCRAPY_QUEUE_PEER_IDS` | unset / empty | Work-stealing identity (auto UUID with a warning if unset) and comma-separated or list peer IDs (at most 256). |
| `SCRAPY_QUEUE_RING_BUFFER_CAPACITY` / `SCRAPY_QUEUE_RING_BUFFER_FULL_POLICY` | `1024` / `reject` | Slot count (`>= 1`) and overflow policy (`reject`, `drop_oldest`, `block`). `block` is rejected by `BackendScheduler`; direct pushes on the reactor thread degrade to rejection, while worker threads keep true blocking. |
| `SCRAPY_QUEUE_NAME_GENERATION` | `v2` | Fan-out physical-name generation (`v2` or migration-only `legacy_v1`). |
| `SCRAPY_QUEUE_SNAPSHOT_OWNER` | unset (`SCRAPY_QUEUE_WORKER_ID` fallback) | Stable, unique per-worker identity. Check the [complete snapshot key](../06-guides/user-guides/migration-guide.md#check-storage-and-identity) against the storage backend's byte limit. |
| `SCRAPY_QUEUE_SNAPSHOT_MAX_BYTES` / `SCRAPY_QUEUE_SNAPSHOT_CHUNK_BYTES` | `134217728` / `262144` | Logical snapshot cap (128 MiB) and immutable chunk size (256 KiB; bounded between `max(1, ceil(max_bytes/4096))` and `min(max_bytes, 262144)`). |
| `SCRAPY_PIPELINE_KEY_PREFIX` | `items` | Item storage key prefix. |
| `SCRAPY_PIPELINE_TTL` | unset (`None`) | Item TTL seconds (`>= 0`; `0` normalizes to `None`). |

### Component-specific backend selection

`SCRAPY_QUEUE_BACKEND_TYPE`, `SCRAPY_SET_BACKEND_TYPE`, and `SCRAPY_STORAGE_BACKEND_TYPE` override the global backend independently. Matching `..._BACKEND_SETTINGS` values provide the serialized settings payload. Resolution precedence is Scrapy per-component, Scrapy global, environment per-component, environment global, then `redis`.

### Security rules

Remote plaintext or HTTP endpoints are denied by default. Adapters that allow a trusted-network exception expose an explicit opt-in (`...ALLOW_REMOTE_PLAINTEXT` or `...ALLOW_REMOTE_HTTP`); RabbitMQ rejects remote plaintext outright. Redis Sentinel/Cluster seed lists do not prove locality: anonymous plaintext requires `SCRAPY_REDIS_ALLOW_REMOTE_PLAINTEXT=True` even for loopback seeds, while direct standalone and the deprecated primary-only `master_slave` alias keep the anonymous loopback exception (authenticated `master_slave` still requires verified TLS). Use TLS/authentication in production. Structured secret fields (`password`, keys, tokens) use `SecretStr` and sensitive `ConfigurationError.setting_value` values are redacted. Bundled URI/DSN validators reject userinfo and credential-bearing query options, but caller-owned raw strings can still contain secrets before validation, so never log complete settings, DSNs, or rejected values (see [SECURITY.md](../../.github/SECURITY.md)).

Endpoint authorities reject legacy numeric IPv4 lookalikes before DNS or socket interpretation. This includes shortened forms such as `127.1`, octal `0177.0.0.1`, decimal `2130706433`, hex `0x7f.0.0.1`, and bare `0x` labels such as `0x.1`; use a canonical dotted quad, DNS name, or bracketed IPv6 address. The same endpoint grammar applies to Redis hosts and seeds, Kafka/RocketMQ broker lists, RabbitMQ nodes, Memcached hosts, Pulsar service URLs, and SQS/DynamoDB endpoints. MongoDB `replica_set_members`, `mongos_routers`, and URI authorities share the strict MongoDB seed grammar and reject those numeric lookalikes too.

### Per-backend entry points

Each backend settings field is also a flat Scrapy setting and environment variable using the prefix plus the uppercased field name (for example `SCRAPY_REDIS_HOST` / `host`). Nested `*_BACKEND_SETTINGS` dictionaries use the lowercase model field names. Mode values are listed in the [backend matrix](backend-matrix.md).

| Prefix | Important fields |
| --- | --- |
| `SCRAPY_REDIS_` | `MODE`, `HOST`, `PORT`, `DB`, `NAMESPACE`, Sentinel/Cluster and TLS fields |
| `SCRAPY_MONGO_` | `MODE`, `URI`, `DATABASE`, collection names, replica/sharded, auth and TLS fields |
| `SCRAPY_KAFKA_` | `MODE`, broker lists, security/SASL/SSL, consumer group, topic generation |
| `SCRAPY_RABBITMQ_` | `MODE`, credential-free URL/host, credentials, cluster nodes, TLS, queue durability and prefetch |
| `SCRAPY_ELASTICSEARCH_` | `MODE`, `HOSTS` or `CLOUD_ID`, API/basic auth, TLS, queue/set/storage indices |
| `SCRAPY_ROCKETMQ_` | `NAMESRV_ADDRESS`, credentials, TLS, consumer group, message and visibility limits |
| `SCRAPY_PULSAR_` | `SERVICE_URL`, subscription/consumer type, auth token and TLS |
| `SCRAPY_MEMCACHED_` | `HOST`, `PORT`, timeouts, `ALLOW_REMOTE_PLAINTEXT`, `ALLOW_FLUSH_ALL` |
| `SCRAPY_SQS_` | `MODE`, region/endpoint, AWS credentials, queue-name generation, visibility timeout |
| `SCRAPY_DYNAMODB_` | `MODE`, table/region/endpoint, AWS credentials, legacy-clear override |

#### Redis (`SCRAPY_REDIS_`)

**Set socket timeouts independently of the [pop timeout](../05-runbooks/runbook.md#diagnose-redis-pops).**
The caller's `timeout` limits waiting for new work. It cannot interrupt a
connection attempt or an outstanding Redis command. Neither retry setting
below enables replay of a pop after a lost reply.

| Variable | Default | Meaning |
| --- | --- | --- |
| `SCRAPY_REDIS_MODE` | `standalone` | `standalone`, `sentinel`, `cluster`, or deprecated primary-only `master_slave` alias (`replicas` empty, `read_from_replicas` false). |
| `SCRAPY_REDIS_HOST` | `localhost` | Bare DNS name, canonical IPv4, or IPv6 address; legacy numeric IPv4 lookalikes (including bare `0x` labels such as `0x.1`) rejected. |
| `SCRAPY_REDIS_PORT` | `6379` | Redis server port (`1..65535`). |
| `SCRAPY_REDIS_DB` | `0` | Database number; Cluster requires `0`; Sentinel/standalone accept `>= 0`. |
| `SCRAPY_REDIS_NAMESPACE` | `scrapy-extension` | Prefix for every physical queue/set/storage key (1–128 characters matching `[a-zA-Z0-9._-]+`). |
| `SCRAPY_REDIS_PASSWORD` | unset | Data-plane ACL password (`SecretStr`; blank rejected). |
| `SCRAPY_REDIS_USERNAME` | unset | Data-plane ACL username (blank rejected). |
| `SCRAPY_REDIS_ALLOW_REMOTE_PLAINTEXT` | `false` | Trusted-network opt-in for remote anonymous plaintext; required for Sentinel/Cluster even with loopback seeds. |
| `SCRAPY_REDIS_SOCKET_TIMEOUT` | `30.0` | Socket operation timeout seconds (`>= 0`, finite, capped at 86400). |
| `SCRAPY_REDIS_SOCKET_CONNECT_TIMEOUT` | `5.0` | Socket connect timeout seconds (`>= 0`, finite, capped at 86400). |
| `SCRAPY_REDIS_RETRY_ON_TIMEOUT` | `true` | Deprecated compatibility input; does not enable data-plane replay. |
| `SCRAPY_REDIS_MAX_CONNECTIONS` | unset | Per-pool connection cap; unset normalizes to `2**31`. |
| `SCRAPY_REDIS_DECODE_RESPONSES` | `false` | Decode internally; bundled APIs remain byte-oriented via lossless conversion. |
| `SCRAPY_REDIS_REPLICAS` | `[]` | Deprecated unsupported replica input; must remain empty. |
| `SCRAPY_REDIS_READ_FROM_REPLICAS` | `false` | Deprecated unsupported replica input; must remain false. |
| `SCRAPY_REDIS_SENTINELS` | `[]` | Sentinel `host:port` / `[IPv6]:port` seeds; required in Sentinel mode. |
| `SCRAPY_REDIS_SENTINEL_MASTER_NAME` | `mymaster` | Sentinel master name. |
| `SCRAPY_REDIS_SENTINEL_PASSWORD` | unset | Sentinel control-plane password (`SecretStr`; blank rejected; no data-plane fallback). |
| `SCRAPY_REDIS_SENTINEL_USERNAME` | unset | Sentinel control-plane username (blank rejected; no data-plane fallback). |
| `SCRAPY_REDIS_MIN_OTHER_SENTINELS` | `0` | Minimum other sentinels for quorum verification. |
| `SCRAPY_REDIS_SENTINEL_RETRY_ON_TIMEOUT` | `true` | Permit at most one immediate retry per read-only Sentinel control request. |
| `SCRAPY_REDIS_CLUSTER_STARTUP_NODES` | `[]` | Optional Cluster seeds; fall back to `host:port` when empty. |
| `SCRAPY_REDIS_CLUSTER_SKIP_FULL_COVERAGE_CHECK` | `false` | Skip Cluster full slot-coverage check. |
| `SCRAPY_REDIS_CLUSTER_MAX_REDIRECTS` | `5` | Per-command MOVED/ASK/TRYAGAIN continuation budget (`0..100`). |
| `SCRAPY_REDIS_SSL_ENABLED` | `false` | Enable TLS (also secures Sentinel discovery in Sentinel mode). |
| `SCRAPY_REDIS_SSL_CAFILE` | unset | CA bundle path; required when TLS is enabled; blank rejected. |
| `SCRAPY_REDIS_SSL_CERTFILE` | unset | Client certificate path (must pair with key); blank rejected. |
| `SCRAPY_REDIS_SSL_KEYFILE` | unset | Client private-key path (must pair with certificate); blank rejected. |
| `SCRAPY_REDIS_SSL_CHECK_HOSTNAME` | `true` | Verify certificate hostname. |
| `SCRAPY_REDIS_MASTERS` | unset | Rejected historical tombstone; use `cluster_startup_nodes`. |

#### MongoDB (`SCRAPY_MONGO_`)

| Variable | Default | Meaning |
| --- | --- | --- |
| `SCRAPY_MONGO_MODE` | `standalone` | `standalone`, `replica_set`, `sharded_cluster`, or `atlas`. |
| `SCRAPY_MONGO_URI` | `mongodb://localhost:27017` | MongoDB connection URI: exact lowercase `mongodb://`/`mongodb+srv://` scheme, strict seed authorities, valid database path, and no userinfo, fragments, or authentication/TLS query options. |
| `SCRAPY_MONGO_DATABASE` | `scrapy_extension` | Database name. |
| `SCRAPY_MONGO_QUEUE_COLLECTION` | `queues` | Queue collection; must be distinct from set/storage collections. |
| `SCRAPY_MONGO_SET_COLLECTION` | `sets` | Set collection; must be distinct from queue/storage collections. |
| `SCRAPY_MONGO_STORAGE_COLLECTION` | `storage` | Storage collection; must be distinct from queue/set collections. |
| `SCRAPY_MONGO_REPLICA_SET_NAME` | unset | Replica set name; required in `replica_set` mode unless present in URI. |
| `SCRAPY_MONGO_REPLICA_SET_MEMBERS` | `[]` | Replica set member endpoints; strict seed grammar rejects legacy numeric IPv4 lookalikes. |
| `SCRAPY_MONGO_READ_PREFERENCE` | `primary` | `primary`, `secondary`, `nearest`, `primaryPreferred`, or `secondaryPreferred`. Ownership checks and [set conflict confirmation](../05-runbooks/runbook.md#diagnose-mongodb-write-conflicts) always read the primary. |
| `SCRAPY_MONGO_MONGOS_ROUTERS` | `[]` | Mongos router endpoints for sharded mode; strict seed grammar rejects legacy numeric IPv4 lookalikes. |
| `SCRAPY_MONGO_MIN_POOL_SIZE` | `1` | Minimum connection pool size. |
| `SCRAPY_MONGO_MAX_POOL_SIZE` | `10` | Maximum connection pool size (must cover minimum). |
| `SCRAPY_MONGO_MAX_IDLE_TIME_MS` | `60000` | Maximum idle connection time in milliseconds. |
| `SCRAPY_MONGO_WAIT_QUEUE_TIMEOUT_MS` | `5000` | Maximum pool checkout wait in milliseconds. |
| `SCRAPY_MONGO_USERNAME` | unset | MongoDB username (blank rejected). |
| `SCRAPY_MONGO_PASSWORD` | unset | MongoDB password (`SecretStr`; blank rejected). |
| `SCRAPY_MONGO_AUTH_SOURCE` | `admin` | Authentication database. |
| `SCRAPY_MONGO_AUTH_MECHANISM` | unset | Authentication mechanism. |
| `SCRAPY_MONGO_TLS_ENABLED` | `false` | Enable TLS (or required by `atlas` mode). |
| `SCRAPY_MONGO_TLS_CA_FILE` | unset | CA certificate path; blank rejected. |
| `SCRAPY_MONGO_TLS_CERT_FILE` | unset | Client certificate path; blank rejected (mutually exclusive with key file). |
| `SCRAPY_MONGO_TLS_KEY_FILE` | unset | Client key path; blank rejected (mutually exclusive with certificate file). |
| `SCRAPY_MONGO_TLS_ALLOW_INVALID_CERTIFICATES` | `false` | Disable certificate verification; rejected in production modes. |
| `SCRAPY_MONGO_ALLOW_REMOTE_PLAINTEXT` | `false` | Trusted-network opt-in for remote anonymous plaintext. |
| `SCRAPY_MONGO_W` | `1` | Acknowledged write concern: positive integer or `majority` (`0` rejected). |
| `SCRAPY_MONGO_JOURNAL` | `true` | Wait for journal commit. |
| `SCRAPY_MONGO_W_TIMEOUT_MS` | unset | Non-negative write-concern timeout in milliseconds. |
| `SCRAPY_MONGO_SERVER_SELECTION_TIMEOUT_MS` | `30000` | Server selection timeout in milliseconds. |
| `SCRAPY_MONGO_HEARTBEAT_FREQUENCY_MS` | `10000` | Heartbeat frequency in milliseconds. |

#### Kafka (`SCRAPY_KAFKA_`)

| Variable | Default | Meaning |
| --- | --- | --- |
| `SCRAPY_KAFKA_MODE` | `standalone` | `standalone`, `cluster`, or `confluent`. |
| `SCRAPY_KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Bootstrap servers (comma-separated for cluster). |
| `SCRAPY_KAFKA_CLUSTER_BROKERS` | `[]` | Broker `host:port` list for cluster mode. |
| `SCRAPY_KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT` | `PLAINTEXT`, `SSL`, or `SASL_SSL` (`SASL_PLAINTEXT` is always rejected). |
| `SCRAPY_KAFKA_ALLOW_REMOTE_PLAINTEXT` | `false` | Trusted-network opt-in for remote anonymous plaintext. |
| `SCRAPY_KAFKA_SASL_MECHANISM` | unset | `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`, or `GSSAPI`; `OAUTHBEARER` rejected. |
| `SCRAPY_KAFKA_SASL_USERNAME` | unset | SASL username (required non-empty for PLAIN/SCRAM). |
| `SCRAPY_KAFKA_SASL_PASSWORD` | unset | SASL password (`SecretStr`; required non-empty for PLAIN/SCRAM). |
| `SCRAPY_KAFKA_SSL_CAFILE` | unset | CA bundle path; blank rejected; requires `security_protocol` `SSL` or `SASL_SSL`. |
| `SCRAPY_KAFKA_SSL_CERTFILE` | unset | Client certificate path; blank rejected; must pair with key and require a TLS protocol. |
| `SCRAPY_KAFKA_SSL_KEYFILE` | unset | Client key path; blank rejected; must pair with certificate and require a TLS protocol. |
| `SCRAPY_KAFKA_SSL_CHECK_HOSTNAME` | `true` | Verify broker hostname. |
| `SCRAPY_KAFKA_CONFLUENT_API_KEY` | unset | Confluent Cloud API key (required in Confluent mode). |
| `SCRAPY_KAFKA_CONFLUENT_API_SECRET` | unset | Confluent Cloud API secret (`SecretStr`; required in Confluent mode). |
| `SCRAPY_KAFKA_CONFLUENT_BOOTSTRAP_SERVERS` | unset | Confluent Cloud bootstrap servers; when unset, `bootstrap_servers` must be a real endpoint (empty/whitespace/`localhost:9092` is rejected case-insensitively). |
| `SCRAPY_KAFKA_MAX_PRIORITY_PARTITIONS` | `10` | Priority partition count; must equal `num_partitions`. |
| `SCRAPY_KAFKA_ACKS` | `all` | Producer acknowledgements; only `1` or `all` are accepted (booleans and non-integer numbers rejected). |
| `SCRAPY_KAFKA_RETRIES` | `3` | Producer send retries. |
| `SCRAPY_KAFKA_BATCH_SIZE` | `16384` | Producer batch size in bytes. |
| `SCRAPY_KAFKA_LINGER_MS` | `5` | Batching linger milliseconds. |
| `SCRAPY_KAFKA_COMPRESSION_TYPE` | unset | `gzip`, `snappy`, `lz4`, or `zstd`. |
| `SCRAPY_KAFKA_MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION` | `5` | Maximum in-flight requests per connection. |
| `SCRAPY_KAFKA_GROUP_ID` | `scrapy-extension` | Consumer group ID (non-empty, printable, and without whitespace). |
| `SCRAPY_KAFKA_AUTO_OFFSET_RESET` | `earliest` | `earliest`, `latest`, or `none`. |
| `SCRAPY_KAFKA_ENABLE_AUTO_COMMIT` | `false` | Must remain false; queue acknowledgements are manual. |
| `SCRAPY_KAFKA_AUTO_COMMIT_INTERVAL_MS` | `5000` | Auto-commit interval setting (auto-commit remains disabled). |
| `SCRAPY_KAFKA_MAX_POLL_RECORDS` | `500` | Maximum records per poll. |
| `SCRAPY_KAFKA_SESSION_TIMEOUT_MS` | `10000` | Consumer session timeout milliseconds. |
| `SCRAPY_KAFKA_REQUEST_TIMEOUT_MS` | `40000` | Request timeout milliseconds. |
| `SCRAPY_KAFKA_TOPIC_NAME_GENERATION` | `auto` | `auto` (preserve safe legacy names, hash others), `v2` (always hash), or migration-only `legacy`. |
| `SCRAPY_KAFKA_REPLICATION_FACTOR` | `1` | Topic replication factor. |
| `SCRAPY_KAFKA_NUM_PARTITIONS` | `10` | Topic partition count; must equal `max_priority_partitions`. |
| `SCRAPY_KAFKA_RETENTION_MS` | `604800000` | Topic retention milliseconds (applied only on create). |
| `SCRAPY_KAFKA_MIN_INSYNC_REPLICAS` | `1` | Minimum in-sync replicas for topic creation/verification; cannot exceed `replication_factor`. |

#### RabbitMQ (`SCRAPY_RABBITMQ_`)

| Variable | Default | Meaning |
| --- | --- | --- |
| `SCRAPY_RABBITMQ_MODE` | `standalone` | `standalone`, `cluster` (requires non-empty `cluster_nodes`), or `mirrored_queues` (requires `ha_mode`, optional `cluster_nodes`); `standalone` rejects non-empty `cluster_nodes`, and non-`mirrored_queues` modes reject HA settings. |
| `SCRAPY_RABBITMQ_URL` | unset | Credential-free AMQP URL shortcut; explicit host/port fields take precedence. No userinfo, query, or fragment; empty ports and trailing delimiters are rejected, and `amqps://` cannot be downgraded by `ssl_enabled=False`. |
| `SCRAPY_RABBITMQ_HOST` | `localhost` | Server hostname. |
| `SCRAPY_RABBITMQ_PORT` | `5672` | Server port (`1..65535`). |
| `SCRAPY_RABBITMQ_USERNAME` | required (no default) | Required username; no guest fallback. |
| `SCRAPY_RABBITMQ_PASSWORD` | required (no default) | Required password (`SecretStr`); blank rejected. |
| `SCRAPY_RABBITMQ_VIRTUAL_HOST` | `/` | Virtual host (non-empty, no whitespace/control characters). |
| `SCRAPY_RABBITMQ_CLUSTER_NODES` | `[]` | Cluster node host:port entries. |
| `SCRAPY_RABBITMQ_HA_MODE` | unset | Rejected outside `mirrored_queues` mode and required in it; conventionally `all`, `exactly`, or `nodes` (values are not policy-validated). At connect, a configured value logs a warning that HA policy is not applied via AMQP. |
| `SCRAPY_RABBITMQ_HA_PARAMS` | unset | HA parameters (replica count or node names; not applied via AMQP); rejected outside `mirrored_queues` mode. |
| `SCRAPY_RABBITMQ_HA_SYNC_MODE` | `automatic` | Sync-mode text, conventionally `automatic` or `manual` (not applied via AMQP); non-default values are rejected outside `mirrored_queues` mode. |
| `SCRAPY_RABBITMQ_SSL_ENABLED` | `false` | Enable TLS. |
| `SCRAPY_RABBITMQ_SSL_CAFILE` | unset | CA bundle path; blank rejected. |
| `SCRAPY_RABBITMQ_SSL_CERTFILE` | unset | Client certificate path; blank rejected (must pair with key). |
| `SCRAPY_RABBITMQ_SSL_KEYFILE` | unset | Client key path; blank rejected (must pair with certificate). |
| `SCRAPY_RABBITMQ_SSL_VERIFY_MODE` | `CERT_REQUIRED` | `CERT_NONE`, `CERT_OPTIONAL`, or `CERT_REQUIRED`; enabling TLS requires `CERT_REQUIRED`. |
| `SCRAPY_RABBITMQ_MAX_PRIORITY` | `255` | Maximum priority level (`1..255`). |
| `SCRAPY_RABBITMQ_HEARTBEAT` | `600` | Heartbeat seconds (`0..65535`). |
| `SCRAPY_RABBITMQ_BLOCKED_CONNECTION_TIMEOUT` | `300` | Blocked connection timeout seconds. |
| `SCRAPY_RABBITMQ_CONNECTION_ATTEMPTS` | `1` | Pika connection retry attempts. |
| `SCRAPY_RABBITMQ_RETRY_DELAY` | `1` | Pika retry delay seconds. |
| `SCRAPY_RABBITMQ_DURABLE` | `true` | Declare durable queues. |
| `SCRAPY_RABBITMQ_AUTO_DELETE` | `false` | Auto-delete queues when the last consumer unsubscribes. |
| `SCRAPY_RABBITMQ_EXCLUSIVE` | `false` | Declare exclusive queues. |
| `SCRAPY_RABBITMQ_DELIVERY_MODE` | `2` | `1` transient or `2` persistent. |
| `SCRAPY_RABBITMQ_PREFETCH_COUNT` | `0` | QoS prefetch count (`0` unlimited; basic_get is not bounded by it). |
| `SCRAPY_RABBITMQ_PREFETCH_SIZE` | `0` | QoS prefetch bytes; must be `0`. |

#### Elasticsearch (`SCRAPY_ELASTICSEARCH_`)

| Variable | Default | Meaning |
| --- | --- | --- |
| `SCRAPY_ELASTICSEARCH_MODE` | `standalone` | `standalone` or `cloud`; cloud requires a non-blank `cloud_id` plus `api_key` or basic auth. |
| `SCRAPY_ELASTICSEARCH_HOSTS` | `["http://localhost:9200"]` | Standalone host URL list; empty list rejected. Entries must be `http://` or `https://` with a valid authority (any explicit port nonzero), an ASCII host without backslash, and no userinfo, query, or fragment. |
| `SCRAPY_ELASTICSEARCH_CLOUD_ID` | unset | Elastic Cloud identifier; non-blank required in cloud mode. |
| `SCRAPY_ELASTICSEARCH_API_KEY` | unset | API key (`SecretStr`; blank rejected; mutually exclusive with basic auth). |
| `SCRAPY_ELASTICSEARCH_USERNAME` | unset | Basic auth username (blank rejected; requires password). |
| `SCRAPY_ELASTICSEARCH_PASSWORD` | unset | Basic auth password (`SecretStr`; blank rejected; requires username). |
| `SCRAPY_ELASTICSEARCH_ALLOW_REMOTE_PLAINTEXT` | `false` | Trusted-network opt-in for remote anonymous `http://`. |
| `SCRAPY_ELASTICSEARCH_VERIFY_CERTS` | `true` | Verify TLS certificates; must remain true for cloud, remote TLS, or authenticated connections and whenever `ca_certs` is set. |
| `SCRAPY_ELASTICSEARCH_CA_CERTS` | unset | CA bundle path; blank/whitespace rejected; requires `https://` standalone hosts and `verify_certs=True`. |
| `SCRAPY_ELASTICSEARCH_REQUEST_TIMEOUT` | `30.0` | Request timeout seconds (`0..86400`). |
| `SCRAPY_ELASTICSEARCH_MAX_RETRIES` | `3` | Safe-read/control retry attempts. |
| `SCRAPY_ELASTICSEARCH_RETRY_ON_TIMEOUT` | `true` | Safe-read/control retry on timeout. |
| `SCRAPY_ELASTICSEARCH_QUEUE_INDEX` | `scrapy_queue` | Queue index name; starts with a lowercase ASCII letter or digit, 1–255 ASCII characters, distinct from the set/storage indices. |
| `SCRAPY_ELASTICSEARCH_SET_INDEX` | `scrapy_set` | Set index name; starts with a lowercase ASCII letter or digit, 1–255 ASCII characters, distinct from the queue/storage indices. |
| `SCRAPY_ELASTICSEARCH_STORAGE_INDEX` | `scrapy_storage` | Storage index name; starts with a lowercase ASCII letter or digit, 1–255 ASCII characters, distinct from the queue/set indices. |

#### RocketMQ (`SCRAPY_ROCKETMQ_`)

| Variable | Default | Meaning |
| --- | --- | --- |
| `SCRAPY_ROCKETMQ_MODE` | `standalone` | `standalone`, `cluster`, or `cloud`. |
| `SCRAPY_ROCKETMQ_NAMESRV_ADDRESS` | `localhost:8081` | Semicolon-separated gRPC proxy endpoint(s) (port 8081, not the legacy NameServer port). |
| `SCRAPY_ROCKETMQ_ACCESS_KEY` | unset | Access key (must pair with secret; requires TLS). |
| `SCRAPY_ROCKETMQ_SECRET_KEY` | unset | Secret key (`SecretStr`; must pair with access key; requires TLS). |
| `SCRAPY_ROCKETMQ_TLS_ENABLED` | `false` | Enable TLS; mandatory for cloud and authenticated connections. |
| `SCRAPY_ROCKETMQ_ALLOW_REMOTE_PLAINTEXT` | `false` | Trusted-network opt-in for remote anonymous plaintext. |
| `SCRAPY_ROCKETMQ_CONSUMER_GROUP` | `scrapy-extension-consumer` | Consumer group (non-blank; revalidated at `connect()`). |
| `SCRAPY_ROCKETMQ_MAX_MESSAGE_SIZE` | `1048576` | Maximum push size in bytes (`> 0`; revalidated at `connect()`). |
| `SCRAPY_ROCKETMQ_SEND_TIMEOUT` | `3000` | Per-RPC send timeout milliseconds (`0..300000`). |
| `SCRAPY_ROCKETMQ_INVISIBLE_DURATION` | `300` | Delivery invisibility lease seconds (`10..43200`; revalidated at `connect()`). |
| `SCRAPY_ROCKETMQ_TOPIC_PREFIX` | `scrapy-queue` | Topic prefix (1-127 ASCII topic characters). |

#### Pulsar (`SCRAPY_PULSAR_`)

| Variable | Default | Meaning |
| --- | --- | --- |
| `SCRAPY_PULSAR_MODE` | `standalone` | `standalone` or `cluster`. |
| `SCRAPY_PULSAR_SERVICE_URL` | `pulsar://localhost:6650` | Single-scheme service URL; comma-separated endpoints for cluster. |
| `SCRAPY_PULSAR_ALLOW_REMOTE_PLAINTEXT` | `false` | Trusted-network opt-in for remote anonymous `pulsar://`. |
| `SCRAPY_PULSAR_SUBSCRIPTION_NAME` | `scrapy-extension` | Subscription name (1-255 ASCII name characters). |
| `SCRAPY_PULSAR_CONSUMER_TYPE` | `Shared` | `Shared`, `Failover`, `Exclusive`, or `Key_Shared`. |
| `SCRAPY_PULSAR_INITIAL_POSITION` | `Earliest` | `Earliest` or `Latest`. |
| `SCRAPY_PULSAR_NEGATIVE_ACK_REDELIVERY_DELAY_MS` | `60000` | Redelivery delay after negative ack in milliseconds (`>= 0`). |
| `SCRAPY_PULSAR_AUTH_TOKEN` | unset | Authentication token (`SecretStr`; requires verified `pulsar+ssl://`). |
| `SCRAPY_PULSAR_TLS_TRUST_CERTS_FILE` | unset | TLS trust file path; requires `pulsar+ssl://`; blank rejected. |
| `SCRAPY_PULSAR_ALLOW_INSECURE_CONNECTION` | `false` | Allow insecure TLS for unauthenticated local development only. |
| `SCRAPY_PULSAR_TLS_VALIDATE_HOSTNAME` | `true` | Verify broker hostname; false allowed only for unauthenticated local compatibility. |

#### Memcached (`SCRAPY_MEMCACHED_`)

| Variable | Default | Meaning |
| --- | --- | --- |
| `SCRAPY_MEMCACHED_MODE` | `standalone` | `standalone` only. |
| `SCRAPY_MEMCACHED_HOST` | `127.0.0.1` | Bare DNS/IPv4/IPv6 host; legacy numeric IPv4 lookalikes rejected. |
| `SCRAPY_MEMCACHED_PORT` | `11211` | Server port (`1..65535`). |
| `SCRAPY_MEMCACHED_ALLOW_REMOTE_PLAINTEXT` | `false` | Trusted-network opt-in for remote plaintext. |
| `SCRAPY_MEMCACHED_CONNECT_TIMEOUT` | `5.0` | Connect timeout seconds (`> 0`, finite, capped at 86400). |
| `SCRAPY_MEMCACHED_SOCKET_TIMEOUT` | `30.0` | Socket operation timeout seconds (`> 0`, finite, capped at 86400). |
| `SCRAPY_MEMCACHED_ALLOW_FLUSH_ALL` | `false` | Permit `clear_storage(None)` server-wide `flush_all` on a dedicated instance. |

Direct Memcached storage keys (and clear prefixes) are limited to 250 bytes
(the server-side ceiling) and rejected before I/O when longer.

#### SQS (`SCRAPY_SQS_`)

| Variable | Default | Meaning |
| --- | --- | --- |
| `SCRAPY_SQS_MODE` | `standalone` | `standalone` (LocalStack) or `cloud` (AWS). |
| `SCRAPY_SQS_REGION_NAME` | `us-east-1` | AWS region (structural multi-label check). |
| `SCRAPY_SQS_ENDPOINT_URL` | unset; standalone uses `http://localhost:4566` | Custom HTTP(S) endpoint with a nonzero port and no control/Unicode characters; cloud leaves unset for AWS. |
| `SCRAPY_SQS_ALLOW_REMOTE_HTTP` | `false` | Trusted-network opt-in for remote standalone HTTP without credentials. |
| `SCRAPY_SQS_AWS_ACCESS_KEY_ID` | unset | AWS access key ID (`SecretStr`; must pair with secret). |
| `SCRAPY_SQS_AWS_SECRET_ACCESS_KEY` | unset | AWS secret access key (`SecretStr`; must pair with key ID). |
| `SCRAPY_SQS_QUEUE_NAME_PREFIX` | `scrapy-` | Prefix applied to physical queue names. |
| `SCRAPY_SQS_QUEUE_NAME_GENERATION` | `v2` | `v2` or migration-only `legacy_v1`. |
| `SCRAPY_SQS_VISIBILITY_TIMEOUT` | `300` | Seconds a received message stays hidden (`1..43200`). No automatic renewal. This does not control [receive waits](../05-runbooks/runbook.md#diagnose-sqs-receives) or the [purge window](../05-runbooks/runbook.md#clear-an-sqs-queue). |

#### DynamoDB (`SCRAPY_DYNAMODB_`)

| Variable | Default | Meaning |
| --- | --- | --- |
| `SCRAPY_DYNAMODB_MODE` | `standalone` | `standalone` (LocalStack) or `cloud` (AWS). |
| `SCRAPY_DYNAMODB_TABLE_NAME` | `scrapy-extension` | Table name (3-255 letters, digits, dots, hyphens, underscores). |
| `SCRAPY_DYNAMODB_REGION_NAME` | `us-east-1` | AWS region (structural multi-label check). |
| `SCRAPY_DYNAMODB_ENDPOINT_URL` | unset; standalone uses `http://localhost:4566` | Custom HTTP(S) endpoint with a nonzero port and no control/Unicode characters; cloud leaves unset for AWS. |
| `SCRAPY_DYNAMODB_ALLOW_REMOTE_HTTP` | `false` | Trusted-network opt-in for remote standalone HTTP without credentials. |
| `SCRAPY_DYNAMODB_AWS_ACCESS_KEY_ID` | unset | AWS access key ID (`SecretStr`; must pair with secret). |
| `SCRAPY_DYNAMODB_AWS_SECRET_ACCESS_KEY` | unset | AWS secret access key (`SecretStr`; must pair with key ID). |
| `SCRAPY_DYNAMODB_ALLOW_UNFENCED_LEGACY_CLEAR` | `false` | High-risk quiesced maintenance override for deleting revisionless legacy rows. |

### Exception boundaries

On the component and connection-manager resolution path, unknown nested fields and unknown flat/environment names under the selected bundled backend prefix fail fast. A bare direct settings-model instance still ignores unmatched prefixed environment variables (pydantic-settings behavior) while rejecting unknown constructor fields. Nearest-name suggestions are emitted only for allowlisted non-sensitive names. Validation failures use `ConfigurationError` (`setting_name`/`setting_value`, redacted) for policy checks, unknown names, boolean/backend-integer scalar grammar, and malformed environment scalar text; plain Pydantic field/type bounds on direct explicit-argument construction remain `pydantic.ValidationError`, as do scalar-grammar failures on float fields (other than Memcached timeouts) and base `Settings` integer fields. Direct public MongoDB validator helpers sanitize their errors to `MongoDB configuration is invalid.` Component and connection-manager startup normalize both families to redacted `ConfigurationError`. Alternate settings validation entry points (`model_validate()`, `model_validate_json()`, and `model_validate_strings()`) rebuild the same redacted errors and do not retain rejected input or raw JSON documents. Programmatic huge-integer overflow is normalized to the same redacted field error (for example `ConfigurationError` for Memcached timeouts) without echoing the rejected digits. See the [runbook diagnostics](../05-runbooks/runbook.md#diagnose-a-configurationerror-at-startup) for symptom-to-cause lookup.

## Examples

```bash
SCRAPY_QUEUE_BACKEND_TYPE=redis
SCRAPY_SET_BACKEND_TYPE=mongodb
SCRAPY_STORAGE_BACKEND_TYPE=elasticsearch
SCRAPY_REDIS_NAMESPACE=my-crawler
```
