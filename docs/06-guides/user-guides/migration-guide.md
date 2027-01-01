# Migration Guide

- **Status:** active
- **Audience:** operators upgrading an existing deployment
- **Owner:** scrapy-extension maintainers
- **Last reviewed:** 2026-12-26
- **Related:** [CHANGELOG](../../../.github/CHANGELOG.md), [runbook](../../05-runbooks/runbook.md), [configuration reference](../../07-reference/configuration.md)

**Stop all old and new workers before moving persisted state.** If workers
write during the move, they can disrupt queue ordering, invalidate
acknowledgements and make it unclear which copy to restore.

## Decision at a glance

- **Settings only.** Validate the new configuration and restart workers
  with consistent values.
- **Stored names, keys, snapshots or wire formats.** Test a backup and
  schedule a window with all writers stopped.
- **Uncertain or mixed data.** Keep writers stopped until you can
  [validate the data or roll back](#validation-and-rollback).

### Migration requirements by change

| Change area | Data migration required? | Start with |
|---|---|---|
| Scalar grammar, secret mutation, pipeline failure policy, Cuckoo/filter APIs, queue strategy contracts, Pulsar/RocketMQ/Kafka/SQS/DynamoDB behavior | No persisted-state or wire migration for the listed changes; update configuration and deploy with coherent settings | [Bundled Settings Scalar Grammar](#bundled-settings-scalar-grammar), [Pipeline failure policy and key isolation](#pipeline-failure-policy-and-key-isolation), [Secret Setting Mutation](#secret-setting-mutation), [Cuckoo Item-Deletion Contract](#cuckoo-item-deletion-contract), [Configuration Changes](#configuration-changes) |
| Mode-scoped topology inputs (Kafka, MongoDB, RabbitMQ, Elasticsearch) | No persisted-state migration; remove or move settings ignored by the selected mode | [Mode-Scoped Topology Settings](#mode-scoped-topology-settings) |
| Redis key layout, connection lifecycle, TLS, or endpoint grammar | Yes for physical key layout (drain or type-preserving copy); connection and policy changes need explicit disconnect/reconnect | [Preflight](#preflight), [Redis Physical-Key Layout](#redis-physical-key-layout), [Redis Connection Generations](#redis-connection-generations), [Redis Deployment Modes and Endpoint Grammar](#redis-deployment-modes-and-endpoint-grammar) |
| Queue and pipeline byte limits | No wire change. Check direct constructor arguments and drain larger requests before lowering the queue limit. | [Per-item byte limits](#per-item-byte-limits) |
| Custom queue identity stamps | No rewrite for valid pairs or omitted stamps. Repair malformed requests before consumption. | [Queue identity stamps](#queue-identity-stamps) |
| Queue wire format, fan-out names, SQS/Kafka physical names, or queue backend semantics | Stop writers and drain or migrate per backend; never mix generations | [Queued-Request Wire Format](#queued-request-wire-format), [Queue Strategy Fan-out Names](#queue-strategy-fan-out-names), [SQS physical queue-name v2 migration](#sqs-physical-queue-name-v2-migration) |
| Stateful queue snapshots | Yes when changing owner/key layout; stop all writers and drain or migrate deliberately | [Strategy Snapshots](#strategy-snapshots) |
| Direct queue, set or storage calls | No rewrite for built-in `bytes`. Check custom conversions and mutable Elasticsearch set inputs. | [Direct backend payloads](#direct-backend-payloads) |
| Storage TTL, DynamoDB revisions, batched close, or clear behavior | No rewrite for normal rows; legacy revisionless/TTL data needs a stopped-writer maintenance pass | [TTL Contract](#ttl-contract), [Batched Storage Close Retry](#batched-storage-close-retry), [Lease and Clear Semantics](#lease-and-clear-semantics) |
| Mixed collections, ambiguous legacy keys, or rollback | Stop all writers; verify and roll back with old workers only | [Validation and Rollback](#validation-and-rollback), [Preflight](#preflight) |

## Contents

| Area | Sections |
|---|---|
| Configuration and validation | [Preflight](#preflight), [Bundled Settings Scalar Grammar](#bundled-settings-scalar-grammar), [Mode-Scoped Topology Settings](#mode-scoped-topology-settings), [Secret Setting Mutation](#secret-setting-mutation), [Configuration Changes](#configuration-changes), [Validation and Rollback](#validation-and-rollback) |
| Component and backend calls | [Per-item byte limits](#per-item-byte-limits), [Direct backend payloads](#direct-backend-payloads), [Queue payloads](#direct-queue-payloads), [Set members](#set-members), [Storage payloads](#storage-payloads) |
| Pipeline, dedup, and storage | [Pipeline failure policy and key isolation](#pipeline-failure-policy-and-key-isolation), [Cuckoo Item-Deletion Contract](#cuckoo-item-deletion-contract), [Cuckoo Sizing and Saturation Metrics](#cuckoo-sizing-and-saturation-metrics), [TTL Contract](#ttl-contract), [Batched Storage Close Retry](#batched-storage-close-retry), [Lease and Clear Semantics](#lease-and-clear-semantics) |
| Brokers and transport | [Pulsar Polling and Teardown Semantics](#pulsar-polling-and-teardown-semantics), [Pulsar TLS Hostname Validation](#pulsar-tls-hostname-validation), [RocketMQ Authenticated TLS](#rocketmq-authenticated-tls), [Remote Plaintext Opt-in](#remote-plaintext-opt-in), [Standalone SQS/DynamoDB Remote HTTP Opt-in](#standalone-sqsdynamodb-remote-http-opt-in), [SQS Private boto3 Sessions](#sqs-private-boto3-sessions) |
| Redis, queue identity, and snapshots | [Redis Physical-Key Layout](#redis-physical-key-layout), [Redis Connection Generations](#redis-connection-generations), [Redis Timeout Retry Policy](#redis-timeout-retry-policy), [Redis Deployment Modes and Endpoint Grammar](#redis-deployment-modes-and-endpoint-grammar), [Queued-Request Wire Format](#queued-request-wire-format), [Queue Strategy Fan-out Names](#queue-strategy-fan-out-names), [Strategy Snapshots](#strategy-snapshots) |
| Lifecycle and settlement | [DupeFilter Lifecycle Admission](#dupefilter-lifecycle-admission), [Pipeline and Spider Lifecycle Cleanup](#pipeline-and-spider-lifecycle-cleanup), [Scheduler Settlement and Provider Deferreds](#scheduler-settlement-and-provider-deferreds), [Connection Manager Retirement](#connection-manager-retirement) |

## Preflight

**Check worker dependencies before rollout.** Use Python 3.11+ and
`Scrapy>=2.20.0,<3` to pick up the [response memory limit fix](https://github.com/advisories/GHSA-h7wm-ph43-c39p).
Update application pins and regenerate downstream lockfiles. If you tuned
`SCRAPER_SLOT_MAX_ACTIVE_SIZE`, review its replacement, `RESPONSE_MAX_ACTIVE_SIZE`,
which covers all responses in memory. This dependency update alone requires no
queue or storage migration.

1. Inventory every Queue, Set, Storage, and strategy-snapshot key used by each
   spider and worker.
2. Record current backend types, component-specific settings, queue strategy,
   spider names, worker IDs, and effective Redis namespace.
3. Stop producers and consumers, then verify no process can write the old or
   new layout.
4. Take a backend-native backup and test restoring it in an isolated service.
5. Prefer draining old work with the old package and re-enqueuing it with the
   current package. Use physical-key copying only when a drain is impossible.

Do not use a rolling dual-write deployment. There is no supported transaction
across the old and new layouts, and message bodies from different codec
generations are not always distinguishable.

## Bundled Settings Scalar Grammar

The eleven bundled settings models now use one canonical scalar grammar before
Pydantic coercion. Programmatic boolean values must be exact `bool` objects.
Environment-variable and dotenv text remains convenient and accepts
case-insensitive `true` / `false` and `1` / `0`; values such as `yes`, `no`,
`on`, `off`, and surrounding whitespace are rejected. Python integers, floats,
strings, and containers are not accepted as programmatic booleans. This applies
to security acknowledgements as well as ordinary feature flags, so a YAML
loader that turns a flag into integer `1` or string `"1"` must be changed to
produce `True` before constructing a settings model.

Exact integer and optional-integer fields accept only Python `int` values from
programmatic model construction or validation. Environment-variable and dotenv
sources additionally accept canonical ASCII base-10 text. Remove leading
zeroes, plus signs, whitespace, decimal points, and exponent notation from those
environment values. Booleans and every float are rejected rather than being
truncated or treated as integers. Negative environment text is accepted only by
a field whose documentation explicitly permits it (currently
`SCRAPY_QUEUE_DELAY_MAX_HELD`, where a value at or below zero disables its
warning); model field bounds still decide the valid numeric range. Semantic
unions such as MongoDB `w: int | str`, enums, and literals retain their dedicated
parsers and meaning.

Float/duration fields continue to accept finite programmatic numeric values and
canonical unsigned decimal text from environment-variable, dotenv, and
`_secrets_dir` secret-file sources.
Programmatic strings, booleans, non-finite values, whitespace, signs, leading
zero variants, and exponent notation are rejected; this includes Memcached
`connect_timeout` and `socket_timeout`. Existing canonical environment
configurations therefore need no change. Audit configuration assembled by
Python, YAML, or generic JSON adapters for implicit scalar conversions before
upgrading. Failures use static redacted messages and do not retain the rejected
value. Malformed environment-sourced scalar text raises `ConfigurationError`
with `setting_name` set to the model field and `setting_value=None`; direct
explicit-argument construction keeps Pydantic `ValidationError` for numeric
field bounds, and scalar-grammar failures on float fields (other than the
Memcached timeouts) and base `Settings` integer fields also surface as redacted
`ValidationError`, while boolean and backend-model integer scalar-grammar
failures raise `ConfigurationError`. Component and connection-manager startup
rebuild both families as redacted `ConfigurationError`. Alternate validation
entry points (`model_validate_json()` and `model_validate_strings()`) use the
same redacted error boundary and do not retain rejected input or raw JSON
documents in error payloads or package traceback frames.

No persisted backend data or wire-format migration is required for this change.
The same strict numeric grammar applies to component and strategy settings
parsed by the factories (`SCRAPY_QUEUE_*`, `SCRAPY_DEDUP_*`, and
`SCRAPY_STORAGE_*` knobs): non-canonical text (leading zeroes, surrounding
whitespace, underscores, or exponent notation), numeric subclasses, and
booleans where a number is required raise `ConfigurationError` naming the
setting; canonical negative text remains accepted where a setting's bounds
allow it. MongoDB `w` and `w_timeout_ms` likewise accept only canonical unsigned decimal
text: `w` trims surrounding whitespace (and also accepts `majority`), while
`w_timeout_ms` rejects surrounding whitespace when supplied as environment
text; `+1`, `01`, underscores, and exponent forms are rejected by both. Programmatic boolean fields,
backend-type settings, and required scalar/model keys accept only exact built-in
values (`bool`, `BackendType` or exact registered `str`, and exact built-in
strings); lookalike classes are rejected without class or protocol dispatch.
A rejected `BackendType` lookup renders only exact primitives and redacts
arbitrary objects without invoking their `repr`/`hash`/equality hooks; Redis
ghost-master detection likewise inspects only exact strings.
Programmatic values whose float
conversion overflows (for example a 400-digit integer supplied to a float field
or Memcached timeout) fail closed as the field's typed redacted error without
retaining or echoing the integer. Queue/set/key names must be exact built-in
`str` values: string subclasses are rejected without invoking overridden
protocol methods, and `max_length` measures the real string length. Identity
helpers likewise accept only exact built-in strings; a subclass-valued project
name falls back to `default` and template/field subclasses raise `ValueError`.

## Mode-Scoped Topology Settings

Kafka, MongoDB, RabbitMQ, and Elasticsearch reject topology inputs that the
selected deployment mode does not consume instead of accepting and silently
ignoring them:

| Backend | Setting | Required mode |
|---|---|---|
| Kafka | `cluster_brokers` / `SCRAPY_KAFKA_CLUSTER_BROKERS` | `cluster` |
| Kafka | `confluent_bootstrap_servers` / `SCRAPY_KAFKA_CONFLUENT_BOOTSTRAP_SERVERS` | `confluent` |
| MongoDB | `replica_set_members` / `SCRAPY_MONGO_REPLICA_SET_MEMBERS` | `replica_set` |
| MongoDB | `mongos_routers` / `SCRAPY_MONGO_MONGOS_ROUTERS` | `sharded_cluster` |
| MongoDB | `replica_set_name` / `SCRAPY_MONGO_REPLICA_SET_NAME` | `replica_set` |
| RabbitMQ | `ha_mode` / `SCRAPY_RABBITMQ_HA_MODE` | `mirrored_queues` |
| RabbitMQ | `ha_params` / `SCRAPY_RABBITMQ_HA_PARAMS` | `mirrored_queues` |
| RabbitMQ | non-default `ha_sync_mode` / `SCRAPY_RABBITMQ_HA_SYNC_MODE` | `mirrored_queues` |
| Elasticsearch | `cloud_id` / `SCRAPY_ELASTICSEARCH_CLOUD_ID` | `cloud` |

Remove the unused setting or select the owning mode before upgrading. An empty
Kafka `confluent_bootstrap_servers` override and empty MongoDB seed lists remain
valid no-ops. The same rules run during connection-snapshot revalidation, so
mutating a settings model after construction cannot bypass them.

## Pipeline failure policy and key isolation

`SCRAPY_PIPELINE_MAX_STORAGE_ERRORS` now has one reliability-safe default across
`Settings`, `BackendPipeline.from_settings`, and direct construction: `10`.
The eleventh consecutive storage failure raises instead of being reported as a
successful item. Set it explicitly to `None` only when best-effort loss is an
intentional, reviewed policy.

**Verify both the physical keys and the [identity stamps](#queue-identity-stamps)
before starting workers.** The default keys are now
`scheduler-queue:{project}:{spider}` and `dupefilter:{project}:{spider}`.
`project` is Scrapy `BOT_NAME` (or `default`). Sharing a physical queue does
not by itself allow a spider to consume another owner's stamped requests.

Identity-template substitution is single-pass: placeholder-looking text inside a
project or spider name is inserted literally and not expanded again. A colon in
a substituted project or spider value is still rejected because it would make
distinct identity pairs collide.

For a legacy deployment, explicitly retain its literal
`SCRAPY_QUEUE_KEY`/`SCRAPY_DUPEFILTER_KEY` while draining. Do not enable
`SCRAPY_QUEUE_ALLOW_CROSS_SPIDER` unless shared consumption is intentional and
externally routed. The preferred migration is to drain the old shared queue,
re-enqueue into namespaced keys, and then remove the legacy overrides.

## Secret Setting Mutation

Assigning a plain `str` to an exact bundled `SecretStr` field now installs a
`SecretStr` wrapper immediately; the equivalent rule applies to `bytes` and
`SecretBytes` fields. Optional secret fields still accept `None`, while required
secret fields and unrelated input types reject the assignment. This is targeted
handling only: settings remain mutable, broad Pydantic `validate_assignment` is
not enabled, and models are not frozen.

Code that mutates credentials can continue to use plain strings, but code that
inspects the field afterward must treat it as a secret wrapper and call
`get_secret_value()` only at the transport boundary. Do not expect
`repr(settings)`, `model_dump()`, or assignment exceptions to return plaintext.
The internal `secret_value()` backend helper still accepts plain strings only
for direct backend and plugin compatibility; bundled model assignment no longer
relies on that fallback.

Connect-time snapshot validation remains active. Mutation is not a way to bypass
cross-field credential, transport, or topology rules: disconnect, apply the
complete coherent settings change, and reconnect so a new validated generation
is published. No persisted backend data or wire-format migration is required.

## Cuckoo Item-Deletion Contract

`CuckooMembershipFilter.remove()` now raises `NotImplementedError` without
mutating the filter. Cuckoo stores truncated fingerprints rather than item
identities, so a never-inserted item can be indistinguishable from a resident
item; deleting that slot could make the resident item a false negative.

Direct callers that need an intentional whole-filter reset should use
`clear()`. Callers that require exact per-item removal should select the
`memory` or `set` strategy instead. `BackendDupeFilter.forget()` needs no caller
change: after a failed queue push it retains the Cuckoo fingerprint and grants
one bounded retry allowance, exactly as it does for Bloom filters. Concurrent
matching requests can consume that allowance only once.

No persisted-state migration or legacy drain is required because Cuckoo state
is process-local. Stop old workers normally; their tables disappear with the
process. Successful inserts, the no-false-negative guarantee for those inserts,
and `FilterFull` behavior are unchanged.

`MemoryMembershipFilter(maxsize=...)`, `BloomMembershipFilter(capacity=...,
error_rate=...)`, `CuckooMembershipFilter(capacity=..., error_rate=...)`, and
`SetMembershipFilter(connection_manager, key)` now validate exact Python types
and reject booleans, subclasses, or non-matching types (`maxsize`: exact `int`
or `None`; `capacity`: exact `int`; `error_rate`: exact `float`; `key`: exact
non-empty `str`; manager: not `None`) instead of coercing. Existing valid
positional calls keep working.

## Cuckoo Sizing and Saturation Metrics

Cuckoo fingerprint sizing now rejects non-finite rates and rates that would need
more than SHA-256's 32-byte digest. Such startup failures are attributed to
`SCRAPY_DEDUP_CUCKOO_ERROR_RATE`; raise that value to a supported rate rather
than relying on the former silent digest truncation. Bloom and Cuckoo both
enforce a 128 MiB allocation budget; oversized capacity/error-rate pairs fail
at construction before allocating the table.

The public `capacity` property keeps its historical meaning: physical bucket
slots. `slot_capacity` is an explicit alias for that physical diagnostic, while
`configured_capacity` records `SCRAPY_DEDUP_CUCKOO_CAPACITY`. Monitoring now
uses the configured target, so `dupefilter/filter_saturation` reaches `1.0` at
the requested item count even when power-of-two bucket rounding created extra
physical slots. Dashboards that directly divide `len(filter) / filter.capacity`
should migrate to `filter.saturation` or `configured_capacity`; dashboards that
inspect physical headroom can use `slot_capacity` without a semantic change.

## Pulsar Polling and Teardown Semantics

Pulsar's Stable queue backend now performs synchronous SDK subscription and
receive calls on one background pump per topic. The first `timeout=0` poll starts
that pump and returns immediately, even when `subscribe()` or `receive()` is
blocked; callers must continue normal scheduler polling to observe a delivery.
Each topic prefetches at most 100 unreturned deliveries in process memory.
Account for that bounded local ownership when sizing worker concurrency and when
observing broker backlog.

A transient subscription or receive failure is surfaced once and the failed
pump is recycled on a later poll. A poll already waiting on that terminal pump
also observes the terminated failure rather than a misleading empty result.
For Exclusive and Failover subscriptions, a replacement is not published until
the old consumer's close has actually finished, including across
disconnect/reconnect. Disconnect waits admitted SDK leases and pending
consumer-close retirements—including a terminal failed pump already detached
from the pump map—before closing the client so the client cannot close beneath
a still-running consumer close. Failed-connect rollback follows the same
ordering; a stale rollback closes only its private candidate or the client its
own generation still owns, never a replacement generation's client. Close and
worker joins have bounded caller
waits, so a defective SDK handle can leave a daemon cleanup task running after
`disconnect()` returns; the shutdown-timeout diagnostic is logged once per
teardown. Retiring a pump clears its legacy tokenless delivery slot, and an
in-flight legacy settlement clears only its own slot, never a replacement
generation's; a legacy settlement also clears that slot only when the message
it settled still owns it. Unreturned buffered messages are dropped locally
without ACK/NACK and remain eligible for broker redelivery. When a stuck consumer
close outlives the bounded teardown wait, client close is deferred until that
consumer retirement exits rather than overlapping it, and a stale waiter woken
from a retired pump cannot remove a replacement pump.

No setting or persisted-data migration is required. During a rolling upgrade,
expect temporary redistribution as old foreground receivers and new bounded
pumps coexist. For the clearest operational boundary, stop old workers, allow
consumer closes to complete, and then start upgraded workers.

## Pulsar TLS Hostname Validation

Pulsar TLS client construction now uses the keyword names accepted by
`pulsar-client` 2.11–3.x. The package-level compatibility settings keep their
existing names:

- `SCRAPY_PULSAR_ALLOW_INSECURE_CONNECTION` maps to
  `tls_allow_insecure_connection`;
- `SCRAPY_PULSAR_TLS_TRUST_CERTS_FILE` maps to
  `tls_trust_certs_file_path`;
- new `SCRAPY_PULSAR_TLS_VALIDATE_HOSTNAME` maps directly to
  `tls_validate_hostname` and defaults to `True` for `pulsar+ssl://` URLs.

Before upgrading a TLS deployment, verify that each broker certificate covers
the hostname used in `SCRAPY_PULSAR_SERVICE_URL`. Replace a mismatched
certificate or service URL rather than disabling validation. Setting
`SCRAPY_PULSAR_TLS_VALIDATE_HOSTNAME=False` is an explicit insecure
compatibility escape hatch for unauthenticated isolated local environments
only. When `SCRAPY_PULSAR_AUTH_TOKEN` is configured, both hostname and
certificate verification are mandatory; `ALLOW_INSECURE_CONNECTION=True` and
`TLS_VALIDATE_HOSTNAME=False` now fail at startup. Blank tokens and URL
userinfo are also rejected without retaining their values. Plain `pulsar://`
deployments do not forward any TLS keyword and are otherwise unchanged.

The Pulsar SDK treats URL schemes as case-sensitive. Settings now lowercase
only the scheme before client construction and reject surrounding whitespace
in `service_url` and its comma-separated endpoints. Cluster discovery uses one
prefix:
`pulsar://broker-one:6650,broker-two:6650`. A repeated form such as
`pulsar://broker-one:6650,pulsar://broker-two:6650` is rejected at startup
because the SDK interprets the second prefix as an invalid hostname.
Malformed or empty endpoint members, nonnumeric/out-of-range ports, URL
userinfo, paths, queries, and fragments now fail at startup; correct the
service URL before upgrading.
Connection setup revalidates one captured settings snapshot and uses it for
both client and later subscription construction. Public startup errors no
longer include raw driver text or the service URL. Large finite `pop()` timeouts
are accepted and sliced across platform condition waits so an otherwise valid
timeout cannot overflow `Condition.wait`; a consumer retirement started through
a low-level fallback thread owns its close and is not re-closed by pump shutdown.

## RocketMQ Authenticated TLS

RocketMQ now exposes `SCRAPY_ROCKETMQ_TLS_ENABLED`. Set it to `True` on both
cloud and authenticated standalone/cluster deployments:

```python
SCRAPY_ROCKETMQ_TLS_ENABLED = True
SCRAPY_ROCKETMQ_ACCESS_KEY = "..."
SCRAPY_ROCKETMQ_SECRET_KEY = "..."
```

The access and secret keys must be supplied together and neither may be empty
or whitespace-only. Cloud mode refuses to start without this complete pair and
TLS. Anonymous standalone/cluster connections are plaintext only on loopback by
default. Remote plaintext requires the explicit trusted-network override below.
The TLS flag targets the RocketMQ 5.x gRPC proxy and is propagated separately
to both SDK client constructors; it is not a `ClientConfiguration` option. The
supported RocketMQ SDK exposes only this TLS on/off switch, not a CA bundle or
hostname-verification control. This backend therefore cannot offer a custom CA
setting; configure proxy trust outside the SDK and do not assume certificate
pinning controls that the client does not implement. `connect()` revalidates
the mutable `consumer_group`, `max_message_size`, and `invisible_duration`
fields from the captured generation settings and raises `ConfigurationError`
with `setting_name` before constructing SDK clients. Large finite `pop()`
timeouts are sliced across receive-condition waits instead of overflowing the
platform wait primitive.

## Remote Plaintext Opt-in

Unauthenticated connections to a non-loopback endpoint now fail at settings
validation unless an operator explicitly accepts the trusted-network risk.
Anonymous direct standalone loopback defaults (`localhost` and literal loopback
IP addresses, including the deprecated primary-only `master_slave` alias)
remain unchanged; Redis Sentinel/Cluster discovery modes require the plaintext
opt-in even when their configured seeds are loopback. Authenticated
`master_slave` loopback connections still require verified TLS. Set the matching
environment variable to exact boolean `true` only when the network boundary is
intentionally private and controlled:

| Backend | Explicit acknowledgement setting | Plaintext condition |
|---|---|---|
| Redis | `SCRAPY_REDIS_ALLOW_REMOTE_PLAINTEXT` | `ssl_enabled=False` with no Redis or Sentinel credentials |
| MongoDB | `SCRAPY_MONGO_ALLOW_REMOTE_PLAINTEXT` | no effective TLS and no MongoDB authentication |
| Elasticsearch | `SCRAPY_ELASTICSEARCH_ALLOW_REMOTE_PLAINTEXT` | unauthenticated remote `http://` host |
| Kafka | `SCRAPY_KAFKA_ALLOW_REMOTE_PLAINTEXT` | unauthenticated `PLAINTEXT` brokers |
| Pulsar | `SCRAPY_PULSAR_ALLOW_REMOTE_PLAINTEXT` | unauthenticated `pulsar://` endpoint |
| RocketMQ | `SCRAPY_ROCKETMQ_ALLOW_REMOTE_PLAINTEXT` | `tls_enabled=False` with no access/secret key pair |

These flags authorize only remote anonymous plaintext; they never weaken
credential or TLS validation. Authenticated plaintext is preserved only for
direct, literal-loopback standalone Redis and MongoDB development connections.
That exception cannot perform topology discovery: Redis Sentinel/Cluster and
MongoDB replica-set/sharded/Atlas deployments are excluded even when their seed
is loopback. The same discovery-nonlocality rule now applies to anonymous
Redis plaintext: loopback Sentinel/Cluster seeds require
`SCRAPY_REDIS_ALLOW_REMOTE_PLAINTEXT=True`. Remote authenticated Redis and
MongoDB connections require verified TLS; Elasticsearch credentials over
`http://` still fail, Kafka `SASL_PLAINTEXT` still fails, Pulsar tokens still
require `pulsar+ssl://`, and authenticated RocketMQ connections still require
`tls_enabled=True`.

Remote TLS now also requires identity verification without regard to whether
credentials are configured: Redis requires hostname checking, Elasticsearch
requires certificate verification, and Pulsar requires both certificate and
hostname verification. Explicit insecure TLS compatibility remains only for
literal-loopback development. TLS CA/certificate/key settings that a selected
MongoDB, Elasticsearch, or Pulsar mode/scheme would ignore now fail validation
instead of silently discarding operator intent. Blank TLS file paths (Kafka
`ssl_*`, Elasticsearch `ca_certs`, Redis and RabbitMQ TLS paths, MongoDB
certificate paths) and blank Elasticsearch `cloud_id` are rejected before any
client can silently drop them. Redis credential validators inspect only exact
built-in `SecretStr`/`str` values and treat custom wrappers as authentication
intent fail-closed without invoking overridden methods.

## Standalone SQS/DynamoDB Remote HTTP Opt-in

Standalone SQS and DynamoDB keep `http://localhost:4566` for LocalStack
without an override. A non-loopback `http://` endpoint now fails unless the
matching exact boolean setting is enabled:

- `SCRAPY_SQS_ALLOW_REMOTE_HTTP=True`
- `SCRAPY_DYNAMODB_ALLOW_REMOTE_HTTP=True`

Use these high-risk compatibility flags only for an isolated trusted network.
They never permit an explicitly configured access-key/secret-key pair over
remote HTTP; use HTTPS for explicit credentials. Cloud-mode custom endpoints
remain HTTPS-only. The endpoint and opt-in are captured together in each
immutable client generation, so changing either requires disconnect/reconnect.

## SQS Private boto3 Sessions

Every new SQS connection generation now creates a private
`boto3.session.Session` and constructs its low-level client from that Session.
It no longer calls the module-level `boto3.client()` alias or inherits the
process-wide Session installed by `boto3.setup_default_session(...)`. This
isolates independent backend instances within one process and ensures an explicit
disconnect/reconnect re-resolves ambient credentials instead of retaining a
credential object cached by an older generation.

No queue data migration is required. Before upgrading, replace any default-
Session credential injection with one of these supported sources:

- botocore's ambient credential provider chain, including credential
  environment variables and `AWS_PROFILE`-selected shared files;
- an IAM role or workload identity available to botocore; or
- the existing explicit SQS access-key and secret-key settings.

The SQS region is not inherited from the profile/default Session; it remains
controlled by `SCRAPY_SQS_REGION_NAME`. A configured SQS access/secret pair is
passed directly to the client and takes precedence over ambient credentials.
A custom endpoint URL can come only from `SCRAPY_SQS_ENDPOINT_URL`: ambient
`AWS_ENDPOINT_URL`, `AWS_ENDPOINT_URL_SQS`, and service endpoints in shared AWS
config are ignored. Migrate those custom URLs to the SQS setting, whose
cloud-mode value must be HTTPS. When that setting is unset, botocore may still
select its standard AWS FIPS or dual-stack endpoint variant.

Custom botocore event hooks registered only on the process-wide default
Session are no longer injected into this backend. If those hooks are required,
provide an explicitly customized backend rather than depending on global boto3
state. Restart workers so every process constructs a new private generation;
the SQS message and receipt formats are unchanged.

## Redis Physical-Key Layout

Redis now maps each logical name into a configured namespace and separates the
Queue, Set, and Storage domains. The default namespace is
`scrapy-extension`; deployments sharing a database must choose distinct values
with `SCRAPY_REDIS_NAMESPACE`.

| Domain | Legacy physical key | Current physical key |
|---|---|---|
| queue items (ZSET) | `<queue>` | `{<namespace>:queue:<queue>}:items` |
| queue payloads (HASH) | `{<queue>}:payload` | `{<namespace>:queue:<queue>}:payload` |
| queue FIFO counter (STRING) | `{<queue>}:counter` | `{<namespace>:queue:<queue>}:counter` |
| set (SET) | `<set>` | `<namespace>:set:<set>` |
| storage (STRING) | `<key>` | `<namespace>:storage:<key>` |

There is intentionally no read fallback to legacy keys. A raw key may belong
to another application, and automatic fallback would make read, delete, and
clear operations cross an ownership boundary.

Recommended procedure:

1. Set a unique namespace in the target configuration and keep it unchanged
   across restarts.
2. Drain queued requests under the old version when possible.
3. Copy Set and Storage values with a tool that preserves Redis types and TTLs.
4. If queues cannot be drained, move all three physical queue keys as one
   maintenance unit and validate ZSET member count against HASH field count.
5. Start one current-version worker, validate queue depth and a sample of
   dedup/storage values, then expand the deployment.
6. Retain the backup and legacy keys until the rollback window closes.

Redis Cluster cannot `RENAME` a key across hash slots. The old three-key queue
layout and the new namespaced hash tag generally occupy different slots, so use
a cluster-aware, type-preserving copy/export-import tool while writers are
stopped. Do not approximate queue migration by copying only the ZSET: its
members reference payloads in the sidecar HASH, and the counter preserves FIFO
ordering among equal priorities.

**Already using namespaced keys?** The stricter clear checks require no
rewrite. Reserve `<namespace>:storage:` for this application. A valid key in
that domain is eligible for deletion even if another tool wrote it. An invalid
logical name, such as one ending in a newline, stops `clear_storage()` before
it deletes that key. Inspect migration leftovers separately; do not use
`FLUSHDB` on a shared database.

Direct Redis queue, set, and storage callers must supply `bytes` for payload and
member arguments. Redis clients can accept text, integers, bytearray, and other
byte-like values, but allowing those values would make the backend silently
choose an encoding or representation for byte-oriented interfaces. Current
versions reject nonbinary queue/set arguments with
`TypeError("item must be bytes")` and nonbinary storage values with
`TypeError("data must be bytes")` before Redis I/O runs. This is an input
contract change only: existing Redis keys, members, values, and TTLs require no
migration.

## Redis Connection Generations

Redis connection settings and the physical-key namespace are now captured in
one immutable generation. Calling `connect()` while a generation is published
is an idempotent no-op; it does not recheck health. After `ping()` fails, use an
explicit `disconnect()` / `connect()` sequence to recover. Code that previously
mutated `RedisSettings` and called `connect()` again must use the same sequence
before expecting a changed connection-used endpoint, credential, TLS policy,
mode, or namespace to take effect.

**Check how direct callers handle `QueueError`.** The polling changes do not
change the namespaced key layout or payload format.

- A timed `pop()` or `pop_with_ack()` that detects teardown stops with
  `QueueError` rather than polling again. Keep a payload returned by an
  in-flight command, even during shutdown: Redis has already removed it.
- A [cleanup-limit error](../../05-runbooks/runbook.md#diagnose-redis-pops)
  means the script removed 16 entries without payloads and more members
  remain. Do not treat it as an empty queue. Check that the queue's sorted
  set and payload hash were migrated together. If you restrict Redis commands
  by role, allow `ZCARD` on the items key for consumers as well as for depth
  checks. The pop script uses it to check for remaining work at the limit.

**Allow admitted commands to drain.** A multi-step `clear_storage()` stays
on one client and namespace, so shutdown can wait for its `SCAN` and `DEL`
commands. Size socket timeouts and maintenance windows accordingly. If a
clear fails, keep writers paused and [verify the remaining keys](../../05-runbooks/runbook.md#clear-redis-data)
before retrying. Reconnecting cannot undo deletions or fix a malformed key.

A new operation started after teardown completes retains lazy connection
compatibility. An operation that overlapped teardown is fenced and cannot
resurrect itself on the replacement. Direct `RedisBackend.pop()` timeout values
must now be finite, non-negative numbers; booleans, negative/non-finite values,
wrong types, and values that overflow a float raise `ValueError` before any
lazy connection attempt, with fixed text that does not echo the input.

Direct callers may still use `RedisBackend.client`, which lazily returns the
current raw redis-py object. That return value is only a point-in-time escape
hatch: it carries no operation lease once the property returns and can be
closed by a concurrent disconnect. Replace retained raw-client and
multi-command usage with the bundled backend methods, or coordinate its entire
lifecycle outside the backend. No Redis data rewrite is required solely for
this lifecycle change.

## Redis Timeout Retry Policy

Redis data-plane commands no longer receive automatic redis-py transport
retries. Supported redis-py releases include timeout errors in their default
retry object even when the deprecated `retry_on_timeout=False` argument is
passed. If a push or pop Lua script committed and only its response was lost,
that default could enqueue a duplicate or consume a second item. Other
apparently idempotent mutations are also unsafe to replay invisibly because a
second result, intervening writer, or refreshed TTL can change their meaning.

`RedisSettings.retry_on_timeout` and
`SCRAPY_REDIS_RETRY_ON_TIMEOUT` remain parseable with their historical default
for Stable configuration compatibility, but are deprecated compatibility
inputs. Both values now select the same zero-replay data policy, and explicit
use emits `FutureWarning` when the backend is constructed. Remove the field
from programmatic, Scrapy, and environment configuration. Do not replace it with
`SCRAPY_RETRY_ATTEMPTS`: that setting retries connection establishment, not a
failed data command.

Zero replay guarantees that the SDK does not secretly resend a data command
after an outcome-ambiguous connection, write, or response failure. A reported
failure may follow a committed first attempt, and no automatic rollback or
reconciliation is possible. Server-confirmed non-execution paths such as
NOSCRIPT and Cluster MOVED/ASK/TRYAGAIN can still continue safely. redis-py
couples ClusterDown/SlotNotCovered recovery to the same outer retry count, so
those two Cluster errors now fail fast. An uncovered slot discovered before
command routing is not guaranteed to refresh on another ordinary call; use an
explicit `disconnect()` / `connect()` to build a fresh topology generation.
Do not blindly repeat queue push/pop operations; use an application operation
ID, deduplication, or domain-specific reconciliation where loss/duplication is
unacceptable.

The separate `sentinel_retry_on_timeout` setting remains active only for
read-only Sentinel discovery. When true, it permits at most one immediate SDK
retry after a timeout for each control request; it does not retry
authentication failures. Sentinel may still continue discovery against another
configured endpoint, and the setting does not limit ConnectionManager
connection attempts. No Redis key migration is required for this policy
change.

## Redis Deployment Modes and Endpoint Grammar

Redis configuration now distinguishes three effective topologies from the
deprecated `master_slave` compatibility alias:

| Previous configuration | Current contract | Migration action |
|------------------------|------------------|------------------|
| `mode="master_slave"` with no effective replica routing | primary-only deprecated alias | Change to `standalone` for the same primary-only behavior; authenticated `master_slave` loopback connections still require verified TLS. |
| non-empty `replicas` or `read_from_replicas=True` | rejected unsupported intent | Remove both fields. Use Sentinel for primary discovery/failover; true eventual-consistency replica reads require a custom backend/policy. |
| Cluster `db > 0` | rejected; Redis Cluster supports DB0 only | Set `db=0` and isolate with `namespace` or a separate Cluster. The old backend already discarded the configured DB and used DB0, so do not assume data exists in DB N. |
| URI/userinfo node such as `redis://user:pass@host:6379` | rejected without echoing the value | Put the bare host/port and `username`/`password` in separate fields. Use `[IPv6]:port` in endpoint lists. |
| CA/certificate/key with `ssl_enabled=False` | rejected | Enable TLS explicitly or remove the unused material; the backend never auto-enables a protocol. |
| `masters` input | rejected tombstone instead of ignored/echoed | Replace it with `cluster_startup_nodes` and select `mode="cluster"`. |
| topology nodes or non-default controls for a different selected mode | rejected instead of ignored | Remove them or select the matching `sentinel` / `cluster` mode. |
| `cluster_max_redirects > 100` | rejected | Reduce it to 100 or less and diagnose persistent redirection/topology churn instead of masking it with an unbounded loop. |
| scalar port as bool/float/bytes/signed/whitespace text | rejected | Use an integer or unsigned ASCII decimal text from 1 through 65535. |
| legacy numeric IPv4 such as `127.1`, `0177.0.0.1`, `2130706433`, `0x7f.0.0.1`, or bare `0x` labels such as `0x.1` | rejected | Write the canonical dotted quad, for example `127.0.0.1`. |

Active endpoint lists (`sentinels` and `cluster_startup_nodes`) accept ASCII
DNS/IPv4 `host:port` or `[IPv6]:port`, with a port from 1 through 65535. The
deprecated `replicas` field rejects every non-empty value because replica
routing is unsupported. Scalar `host` accepts a bare DNS name, canonical IPv4,
or IPv6 address. Schemes, userinfo, paths, queries, fragments,
whitespace/control characters, raw Unicode hostnames, and non-ASCII port
digits fail during model construction and are rechecked before SDK I/O after
mutation.

The same endpoint grammar applies to Kafka/RocketMQ broker lists, RabbitMQ
nodes, Memcached hosts, Pulsar service URLs, and SQS/DynamoDB endpoints: legacy
numeric IPv4 lookalikes—including shorter forms, octal/decimal forms, hex
forms, and bare `0x` labels such as `0x.1`—are rejected before any DNS or
socket interpretation. MongoDB `replica_set_members`, `mongos_routers`, and URI
authorities use the strict MongoDB seed grammar and reject the same numeric
lookalikes; canonical dotted-quad IPv4, DNS names, and bracketed IPv6 remain
valid.

`cluster_max_redirects` remains active: 0 means no protocol follow-up after the
initial command, and N permits at most N MOVED/ASK/TRYAGAIN continuations. It
does not alter the zero-replay transport Retry object. Cluster and Sentinel
SDK failures now surface through the existing package exception types; callers
that caught raw `RedisClusterException` should catch `BackendError` (or the
specific `QueueError`, `BackendConnectionError`, or `StorageError`) instead.
Public terminal operation errors rebuild the exception without its original
chain (`__cause__`/`__context__` are unset), so use protected diagnostics if
you need the underlying driver detail; treat a full protected traceback as
sensitive.

Sentinel control credentials (`sentinel_username` / `sentinel_password`) never
fall back to data-plane `username` / `password`; configure both pairs when the
same identity is required on both planes. `max_connections` is a per-pool cap:
S Sentinel endpoints create S control pools plus one discovered-master data
pool. No Redis key or wire-data migration is required solely for these mode,
endpoint, error, or binary-decoding changes.

The generation lease and naming regressions are deterministic unit contracts;
this repository does not claim that a mocked SDK proves broker-specific
redelivery, response-loss, or topic-creation behavior. Validate Kafka, Pulsar,
and RocketMQ reconnect/redelivery and physical-name acceptance against the
versions and proxy/broker topology used in production before rollout.

## DupeFilter Lifecycle Admission

`BackendDupeFilter` now publishes an explicit lifecycle state:

```text
NEW → OPENING → OPEN ⇄ CLEARING → CLOSING → CLOSED
```

Only `NEW` and `OPEN` admit new duplicate checks. `open()`, `clear()`, and
`close()` never hold the lifecycle lock while calling a membership filter,
manager, or monitor callback. `clear()` and `close()` first stop admission and
wait for already-admitted filter calls; a clear/close request cannot overtake a
blocked `add()`, `remove()`, or `clear()` call. The scheduler preserves a request
when admission is temporarily unavailable instead of treating that lifecycle
race as a duplicate or a dropped request.

Transactional reservations and the legacy `request_seen()` compensation path
carry an epoch fence. A receipt from a retired epoch is a no-op, so a late
`commit_reservation()` or `forget()` cannot add or remove a marker belonging to
a replacement generation. Direct pre-open `request_seen()` remains compatible;
call `consume_reservation()` after handing a successful decision to the queue,
or call `forget()` after a failed push. If `consume_reservation()` raises a
queue/backend error, the scheduler compensates the already-recorded fingerprint
with `forget()` before its fallback enqueue so a transient failure does not
leave a permanent ghost marker. Retry-allowance slots are owned by exact
invocation/receipt identity, so an interruption during a legacy marker write
restores only that invocation's slot and cannot consume a sibling's allowance.
A failed `clear()` does not advance the epoch and remains retryable. An
interruption during `open()` rolls back the `OPENING` state so opening can be
retried, and key-template configuration rejection surfaces as a redacted
`ConfigurationError`. In a
running reactor, scheduler-owned dupefilter open/release and direct mixin
dupefilter close use authoritative worker Deferreds; use
`BackendSpiderMixin.get_queue_async()` rather than constructing a queue on the
reactor thread. Non-reactor direct callers retain synchronous compatibility.

A `forget()` that arrives while a `clear()` is in progress waits for the clear
boundary instead of dropping its recovery receipt. If the clear fails, the
delayed forget removes the retained marker; if the clear succeeds, the
old-generation forget becomes a stale no-op and cannot delete a marker written
in the new generation. An interruption while admitting `forget()` releases its
settling receipt so the same request can be retried, and an interruption during
clear cleanup restores the `open` lifecycle so `clear()` can be retried. A
close waiting behind an active clear stays in `closing` if the clear wait fails
or a retried close overlaps that clear; ending the clear never reopens admission
while close is pending. Retry-allowance slots are owned in a ledger keyed by
exact operation/receipt object identity rather than a mutable counter flag.
Consuming an allowance installs its owner slot before removing the allowance
and restores it on interruption, while a duplicate admission releases its
pre-admission slot before telemetry and an interrupted `forget()` settlement
clears its settling flag.

`BackendDupeFilter.from_settings()` always owns and releases a manager lease it
acquires internally, including on factory rollback, even when called with
`owns_connection_manager=False`; that flag governs only a caller-supplied
manager. `BackendSpiderMixin` close waits that fail validation surface the
failure instead of releasing the manager under an active construction, and a
failed queue/scheduler construction restores its consumer-queue claim so a retry
may use a different literal name.

## Per-item byte limits

**Keep valid limits and existing records.** The wire format is unchanged.
Both limits still default to 1 MiB (`1048576` bytes). Review the paths you use:

- **Direct Python calls:** pass a positive built-in `int` for `max_item_bytes`
  on `BackendQueue` and `BackendPipeline`, or `queue_max_item_bytes` on
  `BackendScheduler`. For example, replace `max_item_bytes="1048576"` with
  `max_item_bytes=1_048_576`. Strings, booleans, floats, integer subclasses and
  nonpositive integers now raise `ValueError` before setup.
- **Scrapy settings:** `SCRAPY_QUEUE_MAX_ITEM_BYTES` and
  `SCRAPY_PIPELINE_MAX_ITEM_BYTES` still accept canonical decimal text. The
  pipeline limit applies to each serialized item independently of the queue.
- **Custom serializers and strategies:** return plain `bytes`. The queue and
  pipeline measure the underlying data, not a subclass's reported length or
  custom buffer export. Serialize the intended content explicitly.

**Changing the queue limit?** Check the complete serialized request, not just
its body. Before lowering the limit, stop larger submissions and drain larger
requests with the old limit. Before raising it, update every consumer first.
A worker can acknowledge an oversized delivery before checking which spider
owns it. See [the runbook](../../05-runbooks/runbook.md#the-per-item-byte-cap)
for failure handling and counters.

## Direct backend payloads

**No rewrite is needed for built-in `bytes`.** Queue names, member IDs and
stored value formats are unchanged by these payload checks. If you call a
backend directly, check what your writer passes:

| Input | What to do |
|---|---|
| A `bytes` subclass that changes its length or exported content | Serialize the intended value to plain `bytes` yourself. Bundled queues and storage backends use the underlying bytes, as do Redis set operations. |
| A MongoDB value with a BSON subtype | Keep passing `bson.binary.Binary` to `push()` or `store()`. For UUIDs or custom subclasses, [check the reader and writer guidance](#mongodb-rollout). Set members still require built-in `bytes`. |
| Text, structured data or a mutable buffer | Check the [queue](#direct-queue-payloads), [set](#set-members) or [storage](#storage-payloads) rules below. |

**Check earlier writes only for affected callers.** For example, a custom
length could prevent Redis from sending a command, while an alternate buffer
export could change the bytes a driver received. Compare records with a trusted
source before repairing them. Confirm whether a message was delivered before
replaying it to avoid duplicates.

### Direct queue payloads

**Serialize before `push()`.** Match the producer's encoding to the consumer:

- For text, use the encoding the consumer expects, for example
  `backend.push("jobs", text.encode("utf-8"))`.
- For a `bytearray` or `memoryview`, use `backend.push("jobs", bytes(buffer))`.
  Unlike `push()`, direct [Memcached and DynamoDB storage writes](#storage-payloads)
  still accept these buffers.
- For structured data, use the serializer paired with the consumer's decoder.

`TypeError("item must be bytes")` means the backend rejected the item before
broker setup. Fix the input rather than retrying the connection. If `QueueError`
reports a size violation, check the serialized bytes: SQS accepts 1–786,432
raw bytes before base64 encoding; RocketMQ uses the `max_message_size` captured
when the connection opened. Both measure the bytes they send, even if a `bytes`
subclass reports a different length.

### Set members

**Use the same serialized bytes for `add()`, `contains()` and `remove()`.**
Redis treats a `bytes` subclass and its underlying bytes as the same member.
MongoDB requires built-in `bytes`. If a disconnected client raises
`TypeError("item must be bytes")`, fix the argument before reconnecting.

Elasticsearch now hashes and encodes one snapshot. If a writer previously
changed a buffer during `add()` or supplied a custom exporter, check that the
decoded `item` matches the intended member and that its SHA-256 hex digest
matches `item_hash` and the suffix of the document ID. With writers stopped
and a backup in hand, rebuild only incorrect members from the original source.

### Storage payloads

**Pass `bytes` to `store()` for portability.** Encode text explicitly (for
example, `store(key, text.encode("utf-8"))`) or use the serializer that matches
your reader. Direct Memcached and DynamoDB writes still accept `bytearray`
and `memoryview`, including slices. Other nonbinary inputs raise `TypeError`
before either backend can replace a value.

**Custom buffer exporters:** on Python 3.12 and later, a subclass can export
alternate contents through `__buffer__`. Elasticsearch, Memcached and DynamoDB
use the underlying contents of `bytes` and `bytearray` subclasses. If you want
an alternate representation, pass it explicitly as plain `bytes`.

**Check only entries written by affected callers.** Memcached may have stored
an object's text representation. DynamoDB may contain a nonbinary `value`
that raises `StorageError` on retrieval. The upgrade cannot recover the
original data; rebuild affected entries from the source of truth.

## Queued-Request Wire Format

### Queue identity stamps

**Fix custom writers before consumers read the backlog.** Write both
`_scrapy_extension_project` and `_scrapy_extension_spider` as nonempty strings
identifying the intended owner. Existing valid pairs and legacy requests that
omit both fields need no rewrite for this check.

With identity checks enabled, a partial pair, `null`, an empty string or a
non-string value makes the request malformed. A worker can drop it on the first
pop. With workers stopped, inspect a backup, verify ownership against the
original source and rebuild affected requests for the correct queue. Set aside
requests whose owner cannot be established. Do not strip the stamps or enable
cross-spider consumption as a workaround.

### Legacy request bodies

Current request dictionaries mark bodies with
`_scrapy_extension_body_codec="base64-v1"`. Legacy dictionaries have no marker
and may contain raw UTF-8 text. The reader can recover an unmarked body that is
not valid Base64, but an old raw string that also happens to be valid Base64 is
inherently ambiguous and may decode to different bytes.

The safe migration is therefore:

1. Stop new producers.
2. Drain legacy queues using the old package.
3. Re-create and enqueue each outstanding request using the current package.
4. Start current consumers only after the old queue is empty.

Do not rely on mixed readers to rewrite the backlog. On a malformed delivery,
the queue attempts to acknowledge the broker token rather than request a retry.
If acknowledgement fails, the broker may redeliver the same bytes. Monitor
`scheduler/queue/poison_dropped`,
`scheduler/queue/empty_payload_dropped`, and
`scheduler/queue/replacement_poison_dropped` during migration.

Legacy unmarked body migration emits its `DeprecationWarning` best-effort: a
warnings-as-errors policy no longer rejects a valid legacy body or turns it into
a poison deserialization failure. Unsupported wire codec values, non-string
body values, and malformed priority remain deterministic poison.

### Request fields and validation

**Check existing payloads before the upgrade.** Push rejects callback and
errback names beginning with `__` before enqueueing. Pop validates those names
after dequeue or claim but before callback lookup. An invalid name follows the
poison path: the queue attempts to acknowledge a deferred delivery rather than
retry it. Do not rely on redelivery to recover those requests.

Deserialized request meta cannot smuggle `_backend_ack_token`: any serialized
copy is removed and only the authoritative token returned by `pop_with_ack()`
is installed.

The Redis, MongoDB, and ElasticSearch `push()` methods validate `priority` as a
finite non-boolean number before I/O (`ValueError`) and accept the public
`item=` keyword. Queue request validation classifies numeric-subclass conversion
hook failures as invalid delay/priority and terminates an inherited source
replacement rather than leaking the hook exception; serialized priority
conversion failures take the deterministic poison path.

`BackendQueue.push()` also validates the serialized request fields before any
queue mutation with the same wire contract used on pop: boolean or out-of-range
priorities, non-boolean `dont_filter`, non-string flags, malformed cookies,
empty or dunder callback/errback names, and other wire-invalid fields fail
without enqueueing. Push consumes and removes `delay` and `source` from the
live `request.meta` and strips them from the serialized envelope, so a retry
does not re-apply the original delay/routing; code that reads those keys from
`request.meta` after push will find them absent.

Elasticsearch logical names (queue, set, storage key, and clear prefix) are
capped at 256 UTF-8 bytes before I/O; shorten longer names or migrate them to a
new namespace before upgrading. New index creation supplies explicit mappings
(`queue_name`/`set_name`/`key` as `text` with `keyword` subfields at
`ignore_above: 256`, `priority` as `double`, and date fields), and an integer
queue priority is serialized as a float. Existing indices are not rewritten by
index setup, so an older dynamically mapped index keeps its prior field types
until migrated; setup probes existing mappings best-effort and logs a warning
when logical-name, priority, or date mappings drift. MongoDB set adds now also wrap BSON encoding failures
(including `DocumentTooLarge`) as `BackendConnectionError`, so the dupefilter
takes its normal degradation path instead of crashing.

### Retries, duplicate filtering and durability

For a single retry, set `request.meta["skip_dupefilter_once"] = True` rather
than `dont_filter=True`. `BackendScheduler` consumes the key before enqueueing,
so later redirects and copies go through normal duplicate filtering unless
`dont_filter` is set independently.

Retry, redirect, and user-errback replacement requests retain the source
delivery until the replacement queue commit. An errback iterable is one commit
group: every returned request must be accepted before the source is acked. The
replacement publish and source ACK cannot be atomic across brokers, so a crash
between them can still redeliver the source and create a duplicate; retain
deduplication or make `dont_filter=True` replacements idempotent.

The bundled scheduler now checks dedup membership, durably pushes, and only
then publishes a persistent marker. This closes the failed-push ghost-marker
window but intentionally changes concurrent admission: two workers that both
observe a fresh fingerprint may enqueue it before either marker is visible.
Treat callbacks and item writes as idempotent under at-least-once replay. Queue
strategies that accept only into process-local state use a bounded local dedup
shadow instead of publishing a persistent marker.

Custom `QueueStrategy.is_push_durable(*, delay, source)` claims are no longer
accepted as durable commit evidence. They are evaluated before the item is
serialized and cannot bind a later route or backend generation to the actual
push. The hook remains callable for compatibility, but inherited, missing, and
literal-`True` implementations are all treated as volatile by the bundled
scheduler unless the strategy participates in its private operation-bound
prepared route. Ordinary requests use the bundled dupefilter's lifecycle-local
shadow; requests carrying an unacknowledged source token fail closed before
plugin-local mutation. Prefer a bundled backend-delegating strategy for those
transfers; private receipt APIs have no compatibility promise.

Third-party `QueueBackend` implementations remain source compatible because
the new push operation has a concrete default. Ordinary pushes still call the
existing public `push()` once, but receive a volatile receipt; a
durability-required source transfer is rejected before `push()` mutates the
backend. Custom queue objects keep their public return contract, and `False`,
`True`, `None`, or another truthy return value is ignored for durability.

A replacement carrying an unacknowledged source token is now rejected before
it enters volatile `delay`/`time_wheel` holding state (positive effective
delay), `round_robin`, or `ring_buffer`. Migrate those flows to a
backend-durable strategy/path; a zero effective delay remains a direct backend
push.

If `ring_buffer` uses `full_policy=drop_oldest`, the overwritten request's
volatile dedup shadow is intentionally retained until bounded-shadow eviction
or lifecycle end. Upgrading does not turn that explicitly lossy policy into an
automatic retry mechanism; use `reject` or a durable strategy when dropped work
must be resubmitted.

JSON is a wire format, not encryption. Queue payloads can contain request
bodies, metadata, callback arguments, cookies, tokens, or personal data. Use
authenticated TLS, least-privilege topic/key/index ACLs, and encryption at rest
or application-layer encryption before copying a backlog or snapshot.

## Queue Strategy Fan-out Names

`priority` and `work_stealing` now default to versioned `v2` physical names:
`scrapyext-v2-<namespace>-<digest>`. The digest is derived from the complete
strategy namespace, logical queue name, and bucket or worker discriminator, so a
fan-out destination cannot alias another fan-out strategy or a literal
`passthrough` queue using a name such as `jobs:p0`. The old colon-delimited
names are migration-only and are not dual-read. Physical-name digests encode
parts with UTF-8 `surrogatepass`, so arbitrary Python string identities
(including lone surrogates) map deterministically to v2 names instead of raising
`UnicodeEncodeError`; the legacy Kafka direct-topic mapping rejects identities
it cannot directly represent.

To migrate an existing priority/work-stealing backlog, stop every producer and
consumer that can touch it. Set `SCRAPY_QUEUE_NAME_GENERATION="legacy_v1"` in
the drain crawlers' settings — this validated knob selects the old colon
layout for fan-out physical names; the default is `v2`, and any other value
fails fast with a `ConfigurationError` — and run a bounded drain until the old
physical queues reach the agreed empty state. Stop the drainers, remove the
setting (or set it back to `"v2"`), and then start the full worker group with
the default `v2` generation. Do not mix generations: a mixed fleet splits one
logical backlog across two physical namespaces. A colon-bearing worker ID also
changes destination under v2 — and `legacy_v1` does not restore the colon
layout for it — so keep worker IDs stable after the migration.

The drain knob deliberately does not reach every pre-upgrade name; two
surfaces are excluded and need explicit operator action:

- Strict topic/queue-name backends such as SQS are not in the legacy-colon
  set (redis, mongodb, elasticsearch, pulsar, rabbitmq), so `legacy_v1` is a
  no-op on them: the strategy keeps reading and writing the new `v2` names,
  and the package logs a one-time warning when `legacy_v1` is requested on
  such a backend.
- Pre-flip hash names — the `scrapyext-<ns>-<blake2s16>` format, including
  the `scrapyext-worker-<digest>` names that colon-bearing discriminator
  identities already hashed to before the flip — are unreachable under both
  knob values (`v2` publishes `scrapyext-v2-<ns>-<digest>`, and `legacy_v1`
  still routes colon-bearing discriminators to the v2 digest). Locate and
  drain those queues manually by the old name format.

## Strategy Snapshots

**Drain named projects with the old configuration before upgrading.** Verify
ownership first. Named projects leave unscoped checkpoints untouched, but the
`default` namespace can still read them. Isolate its storage from old named
projects. Check the full key size before restarting workers.

- **Elasticsearch:** the repository now rejects keys over 256 UTF-8 bytes
  before writing any chunks. Prior attempts with 257–512 bytes could leave
  chunks without a manifest. Those chunks alone do not prove a commit.
- **Custom strategies and storage plugins:** return built-in `bytes` for
  binary state. The repository uses a `bytes` subclass's underlying contents,
  not a replacement from `__bytes__` or `__buffer__`. Serialize explicitly if
  the replacement was intentional. Mutable storage replies remain invalid.

### Check storage and identity

Only strategies with in-process state produce snapshots. Redis, MongoDB, and
Elasticsearch queues use their own storage capability. A Kafka, RabbitMQ,
Pulsar, SQS, or RocketMQ queue can instead use the configured
`SCRAPY_STORAGE_BACKEND_*` component for snapshots; this scheduler-owned
acquire is independent of whether the item pipeline is enabled. A legacy
queue-only global configuration with no storage component can still start, but
a nonempty stateful strategy now refuses clean close unless storage is configured
or the operator explicitly selects lossy `BackendScheduler.abort(reason)`.

Named projects use v4 keys. An omitted owner has length zero. Changing any
component selects a different checkpoint.

```text
queue:snapshot:v4:<project-length>:<project>:<owner-length>:<owner>:<spider-length>:<spider>:<queue-length>:<queue>
```

If a strategy cannot restore a nonempty checkpoint, normal close cannot
replace it. Restore the original strategy or use `reset_snapshot()` only
when you intend to discard the saved state.

The `default` namespace retains v3 keys without an owner:

```text
queue:snapshot:v3:<spider-length>:<spider>:<queue-length>:<queue>
```

In `default`, with `SCRAPY_QUEUE_SNAPSHOT_OWNER=<owner>` (or the
`SCRAPY_QUEUE_WORKER_ID` fallback), the logical key becomes a length-prefixed
v2 identity:

```text
queue:snapshot:v2:<owner-length>:<owner>:<spider-length>:<spider>:<queue>
```

Count the entire UTF-8 key, including separators and decimal length fields.
The limits are **250 bytes for Memcached**, **256 for Elasticsearch** and
**2,048 for DynamoDB**. These limits are independent of the payload and chunk
sizes. For legacy migration without an owner or spider and with no `:` in the
queue name, also allow for the `queue:snapshot-tombstone:` prefix: it adds
10 bytes compared with `queue:snapshot:`.

Every worker using a stateful queue strategy should have a stable, unique owner.
Enabling an owner does not consume an old unowned snapshot automatically; decide
while workers are stopped whether to drain, transform, or discard that state.

### Recognize a committed checkpoint

The v3/v2 strings above remain the logical keys. New writes place a v7
manifest at that key and immutable generation chunks under the bounded
`queue:snapshot-chunk:v2:<logical-sha256>:<generation>:<index>` namespace. The
logical-key digest prevents v2/v3 identities from aliasing; explicit generation
and index fields make offline orphan inspection possible without exposing the
logical identity. Chunk keys require a canonical 32-hex generation and a decimal
index without leading zeroes. The manifest is written last and includes schema
version, logical length, chunk geometry, SHA-256, and a strict `state`
discriminator. `state="none"` is an authoritative clean checkpoint, while
`state="bytes"` means a bytes payload is present and may have zero length.
Legacy v6 manifests retain that discriminator; v5 and v4 retain their historical
zero-length meaning (`None`), and raw payloads already stored at either logical
key remain readable. No offline rewrite is required: the next successful clean
close rewrites any recovered old format as v7. Stop old writers before upgrading
so a v5 writer cannot erase the distinction after a v7 writer has committed
empty bytes. Manifest-marker classification handles leading whitespace and
escaped strings; an oversized schema-only object is rejected as an invalid
manifest rather than restored.

The package automatically checks the old `queue:snapshot:<queue>` raw form only
when there is no named spider and the queue name contains no `:`. After a legacy
checkpoint is intentionally drained to empty, the separate tombstone is stored
before the v7 empty manifest; it remains a fence until the old value and marker
are retired. A successful manifest commit becomes authoritative before that old
key and the tombstone are deleted. Any failure before manifest publication leaves
the old manifest/raw value authoritative while the tombstone prevents stale
legacy replay; any legacy cleanup failure leaves the new v7 manifest authoritative
and cleanup is retried after a later close. Configure the symmetric logical and
chunk limits with `SCRAPY_QUEUE_SNAPSHOT_MAX_BYTES`
(default 128 MiB) and `SCRAPY_QUEUE_SNAPSHOT_CHUNK_BYTES` (default 256 KiB).
The configured chunk size cannot exceed the universal backend-safe 256 KiB cap.

Do not rely on automatic recovery of old named-spider keys such as
`queue:snapshot:<spider>:<queue>`, or of any old key with `:` in its unscoped
queue name. The old delimiter format cannot distinguish a named `(spider,
queue)` pair from an unscoped queue named `<spider>:<queue>` (and colon-bearing
components add more possible splits). To avoid restoring or deleting another
queue's checkpoint, the upgrade deliberately leaves those ambiguous keys
untouched. While all workers are stopped, drain them with the old package or
perform an explicit, operator-verified migration to the intended v3/v2 key.

### Handle a failed restore or close

A successful restore retains its committed manifest until a later clean close
publishes the current or empty generation. A crash during that interval replays
the prior checkpoint: completed work can repeat, but pending work is not lost.
Keep callbacks idempotent and alert on checkpoint failures, which extend the
duplicate-replay window. A failed close is retryable: no destructive strategy
cleanup or scheduler manager release occurs, and concurrent close callers receive
a failure for that attempt. Snapshot retirement is delete-confirmed: every
snapshot, legacy, and tombstone delete is verified by one read-back confirming
the key is absent, even when the driver reports a truthy delete, and an
unconfirmed or unreadable deletion keeps the legacy key/tombstone fence and
close retryable. Oversized or truncated manifest-shaped values (including a
truncated `"schema` key) are fenced as invalid manifests rather than
restored as legacy raw state. If startup could not read an eligible legacy
checkpoint and no replacement state exists, close removes only the empty-state
tombstone so the legacy value remains reachable; an unconfirmed tombstone delete
or unavailable storage leaves close retryable.

If a current-format manifest or chunk read fails at startup, persistence is
fenced. Normal close cannot overwrite the authoritative checkpoint. Repairing
storage alone does not lift that fence. Call `BackendQueue.reset_snapshot()`
only if you have verified that the in-memory state should replace the stored
checkpoint. Use lossy abort only when discarding held state is acceptable.

`BackendSpiderMixin.close_backend()` follows the same retryable ownership
contract. Direct callers must handle a surfaced component, snapshot-lease, or
manager close error and invoke `close_backend()` again after the provider is
healthy; the failed reference remains owned and the manager is not released
prematurely. The spider signal adapter still logs and swallows ordinary close
errors so Scrapy's remaining `spider_closed` handlers run. The mixin has no
lossy abort method; use `BackendQueue.close(lossy=True)` or
`BackendScheduler.abort(reason)` only when those lower-level objects are owned
by the caller.

### Inspect unreferenced chunks offline

**Do not clear an Elasticsearch index to remove suspected orphan chunks.**
The repository never collects old generations automatically. Stop **all**
writers sharing the namespace and verify the generation referenced by the
manifest. Never delete the manifest first.

`SnapshotRepository.gc(..., quiescent=True)` requires a plugin with bounded
`list_storage_keys`. No bundled backend provides it. The flag confirms you
stopped writers; it does not lock out another worker. See the
[offline maintenance procedure](../../05-runbooks/runbook.md#inspect-orphan-chunks)
for eligibility and deletion checks.

## TTL Contract

Direct `StorageBackend.store(key, data, ttl=...)` calls now accept only:

- `None` for no expiry;
- a positive integer number of seconds.

Zero, negative values, floats, and booleans raise `ValueError`. TTL values too
large for the driver/time representation become redacted
`StorageError(operation="store", key=...)` failures rather than leaking
`OverflowError`/`ValueError`. For Memcached, a relative TTL above 30 days is
converted to an absolute Unix expiry and that value must fit the unsigned
32-bit `exptime` field (`2**32 - 1`); larger values are rejected before I/O as
a redacted `StorageError(operation="store")`. `ttl()` returns
a non-negative integer or `None`; backend-specific missing/no-expiry sentinels
are no longer exposed. At the Scrapy pipeline boundary only,
`SCRAPY_PIPELINE_TTL=0` remains a permanent-value shorthand and is normalized
to `None` before storage.

Audit direct API callers separately from pipeline settings. Code that used
`ttl=0` directly must change to `ttl=None`.

## Configuration Changes

The adapter now rejects unknown nested fields and unknown environment/flat keys
under the selected bundled backend prefix. Correct common legacy spellings:

| Old or unsafe form | Current form |
|---|---|
| Redis `startup_nodes` | `cluster_startup_nodes` / `SCRAPY_REDIS_CLUSTER_STARTUP_NODES` |
| Redis `ssl` | `ssl_enabled` / `SCRAPY_REDIS_SSL_ENABLED` |
| Redis `ssl_cert_reqs` | explicit `ssl_cafile`, `ssl_certfile`, `ssl_keyfile`, `ssl_check_hostname` |
| MongoDB URI with userinfo, uppercase scheme, auth/TLS query options, or malformed query/database path | exact lowercase `mongodb://` or `mongodb+srv://` scheme, strict seed authorities, and no userinfo, fragments, or auth/TLS query options |
| RabbitMQ URL userinfo or remote `amqp://` | credential-free `amqps://` URL plus explicit username/password fields |
| Elasticsearch host with query, fragment, backslash, zero/empty port, or Unicode form | plain `http(s)://` authority with any explicit port nonzero, no userinfo/query/fragment/backslash |
| SQS/DynamoDB endpoint with empty/zero port or control/Unicode characters | valid HTTP(S) URL with any explicit port nonzero |
| AWS standalone mode without an endpoint | LocalStack-compatible `endpoint_url`; use cloud mode for the AWS endpoint/credential chain |
| comma-separated environment value for a list | JSON array, for example `'["https://es1:9200"]'` |

Direct explicit-argument settings-model construction raises
`pydantic.ValidationError` for Pydantic schema/bound/enum failures (such as a
negative bound), and scalar-grammar failures on float fields (other than the
Memcached timeouts) and base `Settings` integer fields also surface as redacted
`ValidationError`; unknown adapter settings, unsupported capabilities, boolean
and backend-integer scalar-grammar failures, malformed environment scalar text,
and project cross-field constraints raise `ConfigurationError`.
Environment-scalar failures name the model field in
`setting_name` with `setting_value=None`. Component and connection-manager
startup rebuilds both families as `ConfigurationError` with redacted diagnostics.

Removed RabbitMQ/MongoDB settings such as `cluster_node_type` and
`atlas_cluster_name` (dead-config cleanup) are rejected on the
component/connection-manager path: unknown nested entries and unknown prefixed
environment variables such as `SCRAPY_RABBITMQ_CLUSTER_NODE_TYPE` or
`SCRAPY_MONGO_ATLAS_CLUSTER_NAME` raise `ConfigurationError`. A bare direct
`RabbitMQSettings()`/`MongoDBSettings()` call still ignores unmatched prefixed
environment variables (pydantic-settings behavior) while rejecting unknown
constructor fields. Clean up those environment variables during the upgrade so
stale values cannot mislead operators.

Several timeout settings now reject non-finite values and are capped at 86400 s
(24 h), so a deployment carrying `SCRAPY_REDIS_SOCKET_TIMEOUT=inf`,
`SCRAPY_REDIS_SOCKET_CONNECT_TIMEOUT=inf`, or `SCRAPY_ELASTICSEARCH_REQUEST_TIMEOUT=inf`
(or any huge finite value above 86400 s) now fails at config load: malformed
environment scalar text raises `ConfigurationError` with `setting_name`
preserved as the model field, while direct explicit-argument validation still
raises `pydantic.ValidationError` for resulting field bounds. Component
startup reports a redacted `ConfigurationError`. Previously `Field(ge=0)`
accepted `inf`, which made
the underlying driver call `socket.settimeout(inf)` and raise an `OverflowError`
(an `ArithmeticError`, not an `OSError`) that escaped the driver's `OSError`
trap and wedged connect retries. Pick a finite value ≤ 86400 s (the defaults —
Redis 30 s / 5 s, ElasticSearch 30 s — are unaffected). The RabbitMQ
`SCRAPY_RABBITMQ_HEARTBEAT` cap (≤ 65535, the AMQP `Tune-Ok` unsigned-short
bound) is enforced the same way; malformed environment text is attributed to
`heartbeat`, and direct value bounds surface as `ValidationError`.

For Redis Sentinel, `ssl_enabled=True` now applies to Sentinel discovery as
well as the discovered master. Verify every Sentinel endpoint presents a
certificate trusted by `ssl_cafile` and covered by hostname validation. mTLS
requires both `ssl_certfile` and `ssl_keyfile`; a partial pair now fails before
network I/O. Deployments that intentionally mixed plaintext Sentinel with a
TLS data plane must align the control plane with TLS before upgrading.

RabbitMQ plaintext is now a loopback-only development path. Remove credentials
from `SCRAPY_RABBITMQ_URL`, set them through
`SCRAPY_RABBITMQ_USERNAME`/`SCRAPY_RABBITMQ_PASSWORD`, and use `amqps://` (or
`SCRAPY_RABBITMQ_SSL_ENABLED=True`) when the primary or any cluster node is
remote. TLS always enforces `CERT_REQUIRED` and hostname matching; optional
client authentication requires both certificate and key files. An explicit
`ssl_enabled=False` can no longer downgrade an `amqps://` URL, and the `guest`
user is accepted only for an all-loopback endpoint set.

Queue-only backends must be bound with `SCRAPY_QUEUE_BACKEND_TYPE`; retain a
set-capable backend for the default distributed dedup filter and a
storage-capable backend for the item pipeline. `priority` and `work_stealing`
are rejected with Kafka and RocketMQ.

## Lease and Clear Semantics

SQS and RocketMQ deliveries have finite visibility/invisibility leases and the
extension does not renew them. Set the lease above the maximum time from pop to
Scrapy downloader response. SQS nack makes a message immediately visible;
RocketMQ nack uses its 10-second minimum delay.

**Return each Kafka token to the `KafkaBackend` instance that issued it.**
Direct `pop_with_ack()` callers must keep the exact token, not reconstruct it
from topic, partition and offset. Another instance ignores it even when those
coordinates match. This change needs no migration of queued requests.

Within an instance, tokens identify the consumer generation, partition-assignment
epoch and delivery attempt. Nacking an assigned record seeks it for retry
and permanently retires that attempt; a subsequent delivery of the same offset
gets a distinct token. Rebalance callbacks and subscription changes fence all
prior tokens before the new assignment can be settled. An ack commit failure
(ordinary exception or process-control interruption) restores the uncommitted
offset for the exact owning generation/assignment/attempt cohort, so the same
token can be retried; reconnect/rebalance still retires old tokens. A lazy
consumer-only graph left by pop-before-connect is detached before `connect()`
publishes a producer/admin generation; admin/topic metadata calls are
serialized per generation because `KafkaAdminClient` wraps a non-thread-safe
client. Pop-timeout validation,
including direct poll helpers, now reports the fixed message
`timeout must be a finite non-negative number` without echoing the rejected
value or invoking hostile numeric subclass methods.

Pulsar tokens now allow exactly one successful terminal action across ACK and
NACK, including concurrent calls. A client exception leaves the same token
retryable. `pop_with_ack()` no longer also populates the legacy tokenless slot,
so direct integrations must retain and settle the returned token; code that
intentionally uses tokenless settlement must continue to call `pop()`.

RocketMQ receive pumps that exit before disconnect joins them clear their own
captured stop reference; if thread start raises ambiguously after launch, the
pump remains owned so disconnect can still join it. A stale pump shutdown
clears the stop event only when it still matches that pump's captured event, so
a replacement generation's stop event is preserved.

Kafka physical topic naming is now explicit. The default
`SCRAPY_KAFKA_TOPIC_NAME_GENERATION=auto` preserves the historical
`scrapy-<queue>` topic only when that complete name is a valid Kafka topic;
logical names containing `:`, Unicode or lone-surrogate text, or exceeding the
Kafka byte limit resolve to a deterministic `scrapyext-v2-<digest>` topic.
Digests use UTF-8 `surrogatepass`, so lone-surrogate Python strings hash
deterministically instead of raising; the legacy mapping rejects identities it
cannot directly represent. `v2` opts every queue into the
hashed mapping and `legacy` is retained only while draining representable old
topics. There is no automatic dual-read or migration: stop producers, drain the
old physical topic, then switch the setting and verify the new destination.
The logical queue identity and scheduler key do not change.

Kafka `clear_queue()` now raises `QueueError`. The previous
delete-and-immediately-recreate sequence was not a completion barrier: topic
deletion propagates asynchronously, newly accepted records can race the old
delete, and a reused consumer group can carry incompatible offsets into the
replacement topic. Stop all producers and consumers, drain or delete the topic
with Kafka's operator tooling, verify cluster metadata convergence, and choose
an intentional consumer-group offset policy before restarting.

Kafka send response loss is now surfaced as `QueueOutcomeIndeterminateError`.
The producer may have committed the record, so no durability receipt is issued;
retry is at-least-once and may duplicate. Reconcile with an application-level
idempotency key before retrying. `request_timeout_ms` controls the Kafka future
wait instead of a hard-coded ten-second deadline.

Kafka SASL validation is now mechanism-specific. `SASL_*` without a mechanism,
incomplete or blank PLAIN/SCRAM credentials, GSSAPI combined with ignored
PLAIN fields, and blank Confluent keys/secrets all fail before SDK I/O.
GSSAPI continues to use the ambient Kerberos context. OAUTHBEARER configurations
must migrate to a supported mechanism or a separately managed client because
this backend does not expose kafka-python-ng's required token-provider object.
Confluent mode also rejects an empty, whitespace-only, or case-insensitive
`localhost:9092` `bootstrap_servers` value when `confluent_bootstrap_servers`
is unset.

Kafka `acks=0` is no longer accepted: it completes after a socket-buffer write
and cannot satisfy the queue commit boundary. Select `acks=1` or preferably
`"all"`; booleans and non-integer numeric values are rejected rather than
coerced. `num_partitions` and `max_priority_partitions` must now be equal, and
`min_insync_replicas` cannot exceed `replication_factor`. These retention and
minimum-ISR values are applied when the extension creates a topic; it does not
alter an existing topic. Existing partition, replication, retention, and
minimum-ISR policy is verified, and a mismatch blocks publication until it is
reconciled with broker tooling.

Kafka `queue_len()` now returns consumer-group lag from committed offsets, not
the current process's fetched position. It can therefore be larger while
records are in flight and not yet acknowledged. Fresh groups use
`auto_offset_reset`: `earliest` includes existing backlog, `latest` starts at
the end, and `none` raises `QueueError` when no committed offset exists. Callers
must not convert that error to zero; scheduler pending detection deliberately
stays conservative.

Pulsar and RocketMQ `queue_len()` now raise `NotImplementedError` instead of
returning a false zero. Broker-side depth requires the Pulsar admin API or a
RocketMQ depth RPC that these clients do not expose, so a number could not be
reported honestly. The `queue/depth` Scrapy stat no longer emits for these two
backends, and depth-based backpressure (`SCRAPY_MONITOR_BACKPRESSURE_THRESHOLD`)
is skipped per poll — scheduler pending and idle detection deliberately stay
conservative. Monitor load via pop-rate and broker-native tooling, and catch
`NotImplementedError` wherever `queue_len()` is called directly.

### MongoDB rollout

**Keep valid scalar records. Check key spelling and unique indexes before
restarting writers.** If the collections use simple collation and callers
already use consistent names and binary payloads, these identity checks
require no data rewrite.

**If you use BSON UUID subtypes, upgrade readers first.** No data rewrite is
needed. The backend now reads subtypes 3 and 4 as the original bytes, even
when the URI requests UUID conversion. This preserves legacy byte order.

| What you use | Rollout action |
|---|---|
| Ordinary `bytes` or a URI with no UUID conversion | No codec change needed. |
| UUID-tagged queue items and `uuidRepresentation=standard` or a legacy mode | Pause older consumers before resuming the queue with upgraded workers. [Reconcile earlier pop failures](../../05-runbooks/runbook.md#diagnose-mongodb-pops) before replaying work. |
| A `Binary` subclass that overrides the subtype or byte export | Pass the intended bytes and subtype explicitly, for example `Binary(data, subtype=128)`. Check earlier writes against the producer's records. |

**Review automatic retries after deletion errors.** The new reply checks do
not change the schema, indexes or deletion scope. `remove()` and `delete()`
no longer treat a missing count as a miss. Clear methods also require an
acknowledged count. [Check what remains](../../05-runbooks/runbook.md#verify-mongodb-deletions)
before retrying: a second delete can remove documents created after the
first attempt.

**Sets and storage:** check both the application and the database.

1. Compare the exact `set_name` and `key` strings used by all workers with
   the stored spellings. Check for arrays in either field or in `item_hash`.
   A scalar lookup no longer matches an array element.
2. Inspect the unique indexes on `(set_name, item_hash)` and `key`, including
   any additional constraints. Index creation still inherits the collection
   default. A case-insensitive index can reject a second spelling even though
   a read cannot see the first. If both spellings must coexist, use separate
   destination collections with simple collation and migrate the affected
   records under a write pause after taking a backup. Leave the ownership
   markers in place. Adding a second index does not remove the first constraint.
3. Allow for one primary lookup per duplicate insert, even with a secondary
   read preference. [Investigate unconfirmed conflicts](../../05-runbooks/runbook.md#diagnose-mongodb-write-conflicts)
   rather than counting them as duplicates. Direct `store()` callers must
   supply bytes; nonbinary values now raise `TypeError` before replacement.

**Queues:** keep existing records that meet the
[delivery criteria](../../05-runbooks/runbook.md#diagnose-mongodb-pops).

- Compare queue names byte for byte across producers, consumers and existing
  records. If you relied on case-insensitive matching, account for each spelling
  before switching workers. Update all consumers before resuming a shared queue.
- Direct `push()` callers must supply bytes. Nonbinary items now raise
  `TypeError` before insertion. Check custom importers for array-valued
  fields and out-of-range dates; these records no longer count as active work.
- On collections with a non-simple default collation, check the queue query
  plan. Counts, pops and clears use `simple` collation; an index with a
  different collation may not support the queue-name comparison. The upgrade
  does not replace existing indexes.

MongoDB `w=0` and negative write concerns are no longer accepted because an
unacknowledged PyMongo result cannot satisfy queue, set, or storage mutation
success. Use a positive integer or `"majority"`; custom replica-set tag names
are outside this backend's supported settings surface. Boolean values are not
treated as integers. `w_timeout_ms` must be a non-negative integer when set;
`w` accepts canonical unsigned decimal text (trimming surrounding whitespace)
or `"majority"`, while `w_timeout_ms` takes an integer or canonical unsigned
environment text without surrounding whitespace; both reject `+1`, `01`,
underscores, and exponent forms.
These rules are rechecked immediately before client construction, so code that
mutates a settings model after construction must update it to a supported value
before reconnecting. Direct callers of the public `validate_mongodb_*` helpers
receive a fixed redacted `ConfigurationError` message (`MongoDB configuration
is invalid.`) instead of validator detail; component/manager startup reports
the fixed manager configuration boundary.

MongoDB queue, set, and storage collection names must now be pairwise distinct.
Before upgrading a deployment that reused one collection, stop every writer,
back up the database, classify the mixed documents by their capability schema,
and create three empty destination collections. Do not rename or reuse the old
mixed collection: its queue, set-uniqueness, storage-key, and TTL indexes stay
attached and can reject otherwise valid documents from a different domain.
Configure
`SCRAPY_MONGO_QUEUE_COLLECTION`, `SCRAPY_MONGO_SET_COLLECTION`, and
`SCRAPY_MONGO_STORAGE_COLLECTION` with the new distinct names, let the backend
install each marker and the domain-specific indexes before importing business
documents, then import only the corresponding queue, set (including dedup
fingerprints), or storage documents and verify the resulting indexes before
opening writers. Do not run
`clear_storage(None)` against the old mixed collection: it preserves only the
reserved capability-domain marker and would also remove queue and set
documents. Keep the marker in each new collection; deleting it removes the
cross-component/process ownership fence until the next successful connection.

### Broker delivery tokens and reconnects

**RabbitMQ: check direct callers, not stored messages.** No data migration
is needed. If you use the backend directly:

- **Keep the token when deliveries overlap.** Use `pop_with_ack()` and pass
  `token=` to `ack()` or `nack()`. A tokenless call targets only the latest
  legacy delivery across the backend. Do not replay it after a reconnect.
- **Move clearing out of delivery callbacks.** [Settle the target queue’s
  deliveries](../../05-runbooks/runbook.md#clear-a-rabbitmq-queue) before
  `clear_queue()`. A conflicting same-queue callback now raises `QueueError`
  instead of bypassing the purge check.
- **Review timing assumptions.** [Polling retries](../../05-runbooks/runbook.md#diagnose-rabbitmq-polls)
  now spend the remaining timeout on channel contention and event waits.
  The first probe still serializes with purge, even at zero timeout.

Push failures from both `push()` and the scheduler's direct durability-receipt
path use a fixed redacted `QueueError` (no driver or input text, no chained
cause); only the internal durability-policy rejection is passed through as a
non-failure that leaves the source token replayable.

RabbitMQ no longer treats repeated `connect()` as an implicit session
replacement. A healthy call is idempotent, and queue durability, auto-delete,
exclusivity, maximum-priority, and delivery-mode values stay fixed for that
connection generation. Code that mutates `RabbitMQSettings` after startup must
call `disconnect()` and then `connect()` before expecting the new policy. Teardown
immediately invalidates the published session and any private candidate; an
old acknowledgement token becomes a local no-op, and a timed pop interrupted
by reconnect raises `QueueError` rather than consuming from the new channel.
Budget for closing the old Pika channel/connection when explicitly replacing
an unhealthy generation because that close is the broker redelivery boundary.

RocketMQ delivery tokens now serialize ack and nack across the broker call.
After either action succeeds, every later settlement for that token is a no-op;
if the client call raises, the token remains locally pending and may be retried.
`pop_with_ack()` no longer populates the legacy `pop()`/`ack(token=None)` slot,
so callers must retain its returned token. Direct callers must not interpret a
concurrent no-op as a second broker outcome.

SQS no longer treats repeated `connect()` as an implicit client replacement.
A live connection is idempotent, and endpoint, region, queue prefix, physical
queue-name generation, visibility timeout, QueueUrl caches, and receipt tokens
remain fixed to that generation. Code that mutates `SqsSettings` after startup
must explicitly call `disconnect()` and then `connect()` before expecting new
values. Disconnect is now a drain barrier: operations admitted first finish on
the old client, while operations arriving after teardown begins raise
`QueueError`. A receipt token from the retired client becomes stale and is never
acknowledged through the replacement; SQS visibility timeout/redrive provides
its at-least-once retry. Allow shutdown enough time for an admitted long poll,
SDK retry, or 60-second purge barrier. `clear_queue()` itself is refused on the
reactor thread and retires local delivery tokens for that queue before purging.

### SQS physical queue-name v2 migration

`SCRAPY_SQS_QUEUE_NAME_GENERATION` now defaults to `v2`. V2 hashes every
length-prefixed `(queue_name_prefix, logical_queue_name)` tuple into the single
`scrapyext-v2-*` namespace. The digest encodes parts with UTF-8 `surrogatepass`,
so lone-surrogate identities map deterministically instead of raising. This
removes prefix-boundary aliases within v2. The
output is always a valid 53-character SQS Standard queue name. Because a legacy
direct queue can still deliberately have that same name, each v2 queue is also
bound to the full tuple with the package tag
`scrapy-extension:queue-owner=scrapy-extension:sqs:v2:<40-hex-digest>`.
Existing v2 QueueUrls are accepted and cached only after that exact owner is
read back. A missing, different, malformed, or unreadable owner fails closed
before push, pop, depth inspection, or clear; `legacy_v1` preserves its old
untagged behavior. Grant v2 workers `sqs:ListQueueTags` and permission to tag a
new queue as part of `CreateQueue`. Message bodies and receipt handles are
unchanged.

V2 deliberately does **not** auto-read the old queue. Existing deployments must
migrate without concurrent generations:

1. **Stop all producers** that can write the affected logical queues. Keep their
   configuration recorded; do not start v2 producers yet.
2. Start only drain workers with
   `SCRAPY_SQS_QUEUE_NAME_GENERATION=legacy_v1`. This deprecated mode reproduces
   the previous direct-or-hash mapping exactly. Drain every old physical queue,
   including invisible/delayed messages and any dead-letter/redrive workflow,
   until the broker and application agree that no work remains. Do not run v2
   workers or producers during this drain.
3. Stop the legacy workers. Change producers and workers to
   `SCRAPY_SQS_QUEUE_NAME_GENERATION=v2` (or remove the setting to use the safe
   default), then **atomically switch the whole worker group**. Resume producers
   only after all active workers select v2.

A mixed `legacy_v1`/`v2` fleet splits one logical queue across two physical
queues; the backend will not dual-read or reconcile them. Rollback therefore
uses the same boundary in reverse: stop producers and workers, drain the active
v2 queue with v2 workers, and only then atomically restore legacy workers. Never
use `legacy_v1` for a new deployment.

If the v2 physical name already exists without the expected owner (including a
legacy direct-name alias), keep every producer and consumer stopped and choose
one explicit maintenance path:

- **Drain/delete/recreate (preferred):** drain the existing queue with the
  configuration that owns it, delete it, wait until SQS reports the name absent
  and the post-delete reuse delay has elapsed, then let one v2 worker create the
  tagged replacement before reopening traffic.
- **Ownership adoption:** only after independently proving that the existing
  queue and its redrive/dead-letter policy belong exclusively to the intended
  full `(queue_name_prefix, logical_queue_name)` tuple, attach the exact owner
  tag with trusted operator tooling and read it back. The `<40-hex-digest>` is
  the suffix of the expected `scrapyext-v2-<40-hex-digest>` physical name. Never
  adopt a non-empty ambiguous queue merely to bypass the check.

A connection configured for `legacy_v1` emits its deprecation warning only
after that validated client generation is connected. Constructing settings or
a backend does not warn; an explicit disconnect/reconnect after changing the
setting warns for the newly selected legacy generation.

**SQS: update maintenance and polling assumptions, not message formats.**
An empty pop can now mean the caller ran out of time waiting for queue lookup
or a purge. Do not use one empty poll as a drain check. The remaining broker
wait still rounds up to whole seconds, capped at 20.

Before clearing, pause all producers and finish work you need to keep. Amazon
SQS purges in-flight messages too; it cannot cancel application code already
running. Budget for admitted calls to finish, the purge request, then at least
60 seconds before resuming sends. Old local receipts cannot settle after the
clear, even if the response was lost. Follow the
[SQS clearing procedure](../../05-runbooks/runbook.md#clear-an-sqs-queue).

Memcached cannot enumerate keys for prefix deletion. Prefix clear is always
unsupported, and global `clear_storage(None)` is disabled unless
`SCRAPY_MEMCACHED_ALLOW_FLUSH_ALL=True`. That flag issues server-wide
`flush_all`; enable it only for a dedicated Memcached instance.

Memcached has no authenticated or encrypted transport in this backend. A
non-loopback `SCRAPY_MEMCACHED_HOST` now fails unless
`SCRAPY_MEMCACHED_ALLOW_REMOTE_PLAINTEXT=True` explicitly acknowledges an
isolated trusted-network deployment. Loopback hosts remain unchanged. Before
upgrading a remote deployment, verify network isolation/firewall policy and add
the opt-in; otherwise migrate the storage role to a TLS-capable backend.

All Memcached mutations now wait for a server reply. This can add one response
read to `store`, `delete`, and `clear_storage`, but prevents pymemcache's default
`noreply` mode from reporting an unconfirmed command as successful. Revisit
latency budgets rather than restoring noreply: the StorageBackend contract uses
the return boundary as the write result.

Memcached transactions no longer serialize on one shared socket. Each
operating thread owns a pymemcache client built lazily from the validated
connection snapshot, so transactions run concurrently on their own sockets.
Re-entrancy and while-disconnecting guards are unchanged, and disconnect still
drains in-flight transactions before closing every distinct client exactly
once. During that drain the generation snapshot and per-thread client map stay
readable, so an admitted `clear_storage()` completes against its captured
generation; clients are deduplicated by identity rather than driver equality,
and a process-control interruption during the drain is re-raised after every
distinct client closes. Thread clients are held until disconnect, bounded by
the crawl's thread count. `allow_flush_all` now accepts only a real boolean (or
canonical `true`/`false` environment text), is captured at connect, and cannot
be enabled by mutating settings afterward. A false flush reply is an error
rather than successful completion.

DynamoDB no longer treats repeated `connect()` as an implicit table/client
replacement. A live call is idempotent, and endpoint, region, table name, and
credential configuration/source selection remain fixed for that connection
generation; ambient providers may still refresh temporary credentials. Code
that mutates `DynamoDBSettings` after startup must call `disconnect()` and then
`connect()` before expecting new values. Every candidate now owns a private
boto3 Session. Data-plane calls (`put_item`, `get_item`, `delete_item`, `scan`,
the clear-fence deletes, and the `DescribeTable` health check) run on the
generation's thread-safe low-level client, while table lifecycle stays on the
Resource under the connect lock. Shared backend instances allow independent
data-plane calls to overlap. The complete paginated clear remains exclusive,
and disconnect drains all admitted operations before closing the client; budget
for concurrent data-plane work rather than one in-flight operation per
generation. Clear/store ordering remains serialized at the clear barrier. Local
clear/store ordering is now linearized.
Package stores generate `_scrapy_revision` with `uuid.uuid4().hex`; the required
stored grammar is exactly 32 lowercase hexadecimal characters. This per-write
revision fences cross-process same-key replacements from stale clear deletes;
DynamoDB Scan still has no cross-page snapshot isolation for newly inserted
keys.

DynamoDB custom endpoints must now be configured with
`SCRAPY_DYNAMODB_ENDPOINT_URL`. The backend intentionally ignores
`AWS_ENDPOINT_URL`, `AWS_ENDPOINT_URL_DYNAMODB`, and shared-config custom
endpoints so an ambient URL cannot bypass cloud-mode transport validation.
Ambient credentials continue to work; only endpoint routing is isolated.

DynamoDB package writes now include the reserved `_scrapy_revision` string
attribute generated with `uuid.uuid4().hex`. Its value is exactly 32 lowercase
hexadecimal characters (32 bytes), and its value and attribute name count toward
the 400 KiB item limit, so payloads that sat exactly at the previous maximum
must shrink by 48 bytes. Revision-fenced rows need no migration and normal clear
safely fences each observed revision. A legacy row without the attribute is
different: default clear preserves it and raises
`StorageError(operation="clear_storage", key=None)` because identical-value ABA
cannot be detected from its attributes.

Migrate revisionless rows only in a stopped-writer window. Prefer reading each
legacy item and rewriting it through the current package with a smaller payload
where necessary, which installs a fresh revision. For rows that cannot be
enlarged—especially pre-existing exact-400-KiB items—start one maintenance
generation with
`SCRAPY_DYNAMODB_ALLOW_UNFENCED_LEGACY_CLEAR=True`, run the intended clear while
all writers remain stopped, then disable the setting and reconnect before
resuming work. This high-risk override conditionally deletes the observed legacy
attributes directly, so it does not add bytes, but identical-value ABA remains
indistinguishable and is safe only because writers are quiesced. Applications
writing directly to the table must set `_scrapy_revision` to a freshly generated
`uuid.uuid4().hex` on every replacement—exactly 32 lowercase hexadecimal
characters; preserving a prior revision defeats replacement detection.

Clear now uses one conditional `DeleteItem(ALL_OLD)` per observed row and
validates the returned old-item identity. The old key-only BatchWrite path and
its application-level `UnprocessedItems` retry budget were removed because
BatchWrite cannot express conditions. Botocore's configured retries/timeouts
still apply to each delete RPC. A condition loss, Scan/delete failure, malformed
response, legacy fail-closed stop, or repeated cursor raises the typed
partial-result error instead of claiming success. Earlier deletes may already
be committed, no rollback occurs, and retrying starts a new convergent clear.
Operators requiring an empty result must still stop all external writers for the
whole operation because Scan cannot fence newly inserted, unobserved keys.

The shared SQS/DynamoDB region check now accepts multi-label region identifiers
used across AWS partitions, such as `us-gov-west-1`, `us-iso-east-1`, and
`eusc-de-east-1`. Deployments previously blocked by the old three-label regex
can remove workarounds. This remains structural validation, not an availability
allowlist; a same-shaped typo or unsupported service/region pair still fails at
the SDK/service boundary.

DynamoDB `delete()` now validates the `DeleteItem(ALL_OLD)` result. Missing
`Attributes` still means the item did not exist and returns `False`; a complete
old item with the requested partition key returns `True`. Non-standard mocks,
proxies, or emulators that return malformed or mismatched `Attributes` now
raise `StorageError(operation="delete", key=...)` instead of producing a bare
shape error or an unreliable boolean. Update test doubles to reproduce the AWS
envelope (`{"Attributes": {"pk": requested_key, ...}}`).
SDK-call failures also stop copying driver diagnostics into
`str(StorageError)` and discard the original exception chain; use protected
telemetry if provider diagnostics are required. Code that parsed provider text
from the public message must switch to typed operation/key handling.

## Batched Storage Close Retry

Batched manual flush and shutdown now expose a strict durability result. A
direct `BatchedStorageStrategy.flush()` whose drain lock remains busy through
the bounded wait raises a fixed `StorageError` and retains its pending records;
it no longer returns as though the flush completed. Update callers that treated
`flush()` as non-raising to catch the typed failure and retry or fail the unit
of work.

A normal `BackendPipeline.close_spider()` failure now leaves the pipeline in a
distinct retry-only closing state. New `process_item()` and `open_spider()`
calls are rejected rather than returning success-shaped items while the failed
batch remains volatile. Items admitted before close are allowed to finish their
ordered stores; close waits for active stores and any pending async item
admissions before draining the tail. The manager acquire is intentionally
retained. Shutdown integrations must keep that pipeline instance and retry
`close_spider()` until it returns normally; only that successful durability
barrier releases the manager. Do not manually close the manager between
attempts. If manager release itself raises after the batch drained, its outcome
is ambiguous and the pipeline is terminal, so retrying would risk a duplicate
release.

Before upgrading, audit custom Scrapy shutdown wrappers and tests for
best-effort one-shot close behavior. During rollback, drain all retained batches
with the version that created them before replacing workers; the retry buffer is
in-process and cannot be migrated across a restart.

## Pipeline and Spider Lifecycle Cleanup

**Stop submitting items as soon as shutdown starts.** If `close_spider()` is
waiting for an async open, both `process_item()` and `open_spider()` reject
new work, even after the worker returns but before the reactor delivers its
completion. Already admitted items can finish. Wait for close to complete
rather than using another open to probe readiness.

While `BackendPipeline.open_spider()` is in progress, another open raises
`RuntimeError`. Once open, calling it again for the same spider is idempotent
(the async path returns a settled Deferred); a different spider raises
`RuntimeError`. `spider_opened` does not connect while a close owns the
manager. In synchronous mode a close waiting
on an in-progress open receives the single teardown transaction; if that open
fails, rollback keeps the opening fence until its close completes before waking
the close waiter. A close waiting on an async operation that cannot be observed
(or whose fence cannot be established) fails the close and releases close
ownership for retry instead of tearing down beneath an active construction.

`BackendSpiderMixin.setup_backend()` retains its exact signal lease when
registration fails partway; a retry reconnects only the missing handler rather
than assuming a surviving sibling lease covers the pair. Connecting exact
signal leases disconnects a stale aggregate manager, and close disconnects both
exact leases and any legacy aggregate manager. Orphan cleanup that cannot attach
an observer to a lease-release operation still attempts the manager candidate
and retains the failed lease for a later retry; an immediate candidate success
releases its captured lease. A factory cleanup attachment failure releases the
construction reservation or keeps the unpublished scheduler candidate reachable
for retry.

## Scheduler Settlement and Provider Deferreds

Provider Deferreds may reject callback registration. Lifecycle chains,
download-failure errbacks, and replacement-settlement groups retry one rejected
attachment. If both observer registrations fail, the public operation or close
fails, or the source delivery is conservatively nacked for redelivery, and the
settlement group retires without issuing a second broker transition. A
synchronous or asynchronous settlement-admission failure before broker
acceptance keeps the group retryable. Settled tracked
workers whose completion observer was rejected are reclaimed on the next
tracking call or close barrier, and the barrier harvests workers that settle
while it waits; a paused operation remains retained until resumed. After an
off-reactor queue close, close re-drains any authoritative settlement accepted
while that queue close was in flight before releasing the dupefilter or
managers. A public
timeout, timer-submission failure, cancellation, or other public-view failure
(including a backend error) of an acknowledgement's diagnostic view never erases
a confirmed authoritative settlement; the claim and token are released only
when the worker actually settles or fails. A rejected
fallback errback consumer on queue close or warm-up keeps the lifecycle
retryable. The MQ ack-bypass warning resolves `pop_with_ack` through the method
resolution order, so a strategy inheriting a backend-threading override is not
misdiagnosed. A scheduler adopting a bundled dupefilter in `from_crawler()`
authorizes its stable release-owner token, and a failing post-commit marker hook
during exception unwinding is treated as uncommitted so the reservation is
rolled back rather than becoming a ghost duplicate.

## Connection Manager Retirement

Manager construction and publication claims, pending-release retries, and
pending-release backlog clear/recovery reconcile inside one lock section with
bounded retry: a control-flow interruption must not leave a single-flight gate
owned, a retired manager unrepairable, or a release-retry thread id claimed.
`clear_registry()` also drains captured pending release records and clears the
one-shot warnings. Generation drains wait for another thread's in-progress
deferred handle finalizer. Like the dupefilter, a queue-manager lease acquired
by `BackendScheduler.from_settings()` is always owned and released by the
scheduler, even when `owns_connection_manager=False`; that flag applies only to
a caller-supplied manager. The deferred-ack plugin adapter retries settlement
cleanup lock acquisition once, so an interruption after a broker hook returns
cannot leave an acknowledgement token permanently reserved; a failed body still
re-raises its original error and keeps the token retryable.

## Validation and Rollback

Before opening traffic, verify:

- effective component backend types and normalized settings;
- queue counts, payload sidecar counts, and a sample request round trip;
- dedup membership and Storage values/TTLs;
- unique snapshot owner per worker;
- broker TLS, ACL, and at-rest controls;
- poison-drop, ack/nack, queue-depth, and storage-error stats;
- SQS/RocketMQ lease duration against the slowest request path.

For rollback, stop all current workers first. Restore the backend backup or
reverse the type-aware key mapping, then start only old-version workers. Never
point an old and current process at the same live backlog during rollback.
