# Backend matrix

- **Status:** active
- **Owner:** scrapy-extension maintainers
- **Last reviewed:** 2026-12-26
- **Related:** [backend interfaces](../03-api/backend-interfaces.md), [package surface](../03-api/package-surface.md)

**Choose a service for each role, then check how it removes requests.**
An atomic pop removes the request immediately. A broker with deferred
acknowledgement gives the worker a token to settle the delivery later.

## At a glance

- **Coverage:** ten bundled backends across three capability families — Redis,
  MongoDB, and ElasticSearch implement queue, set, and storage; Kafka,
  RabbitMQ, RocketMQ, Pulsar, and SQS are queue-only; Memcached and DynamoDB
  are storage-only.
- **Delivery:** Redis, MongoDB, and ElasticSearch use atomic pop; the five
  message queues use deferred acknowledgement with per-message tokens and all
  declared concurrent-ack support.

### Which deployments are supported?

- **Modes:** each backend supports the deployment modes in the table below
  (`standalone`, `cluster`, `sentinel`, `cloud`, and backend-specific modes).
  Mode-scoped topology inputs (for example Kafka `cluster_brokers` or MongoDB
  `replica_set_members`) are rejected outside their owning mode.
- **Limits and errors:** queue-only backends cannot be selected for set or
  storage components; a mismatched capability fails at config time with
  `ConfigurationError`; `clear_queue()` bounds and deferred-ack limitations are
  described below.

| Backend key | Class | Optional extra | Queue | Set / dedup | Storage | Modes | Delivery semantics |
| --- | --- | --- |:---:|:---:|:---:| --- | --- |
| `redis` | `RedisBackend` | `redis` | ✓ | ✓ | ✓ | `standalone`, `master_slave` (deprecated), `sentinel`, `cluster` | Atomic pop; priority supported; [bounded stale-entry cleanup](../05-runbooks/runbook.md#diagnose-redis-pops) |
| `mongodb` | `MongoDBBackend` | `mongodb` | ✓ | ✓ | ✓ | `standalone`, `replica_set`, `sharded_cluster`, `atlas` | Atomic pop; priority supported; [one probe, no wait for arrivals](../03-api/backend-interfaces.md#mongodb-direct-callers). UUID-tagged payloads retain their byte order. |
| `elasticsearch` | `ElasticSearchBackend` | `elasticsearch` | ✓ | ✓ | ✓ | `standalone`, `cloud` | Atomic pop; priority supported |
| `kafka` | `KafkaBackend` | `kafka` | ✓ | — | — | `standalone`, `cluster`, `confluent` | Deferred ack; priority is partition-based |
| `rabbitmq` | `RabbitMQBackend` | `rabbitmq` | ✓ | — | — | `standalone`, `cluster`, `mirrored_queues` | Deferred ack; priority supported |
| `rocketmq` | `RocketMQBackend` | `rocketmq` | ✓ | — | — | `standalone`, `cluster`, `cloud` | Deferred ack; priority stored in message keys, not reordered |
| `pulsar` | `PulsarBackend` | `pulsar` | ✓ | — | — | `standalone`, `cluster` | Deferred ack; priority ignored |
| `sqs` | `SqsBackend` | `sqs` | ✓ | — | — | `standalone` (LocalStack), `cloud` | Deferred ack; priority ignored |
| `memcached` | `MemcachedBackend` | `memcached` | — | — | ✓ | `standalone` | KV with TTL; no queue or set |
| `dynamodb` | `DynamoDBBackend` | `dynamodb` | — | — | ✓ | `standalone` (LocalStack), `cloud` | KV with application-level TTL |

Install only what the deployment uses. From a source checkout use
`pip install -e '.[redis]'`; from a GitHub Release install the downloaded wheel
with the desired extra, where supported (for example,
`pip install './scrapy_extension-<version>-py3-none-any.whl[redis]'`). This
project does not publish to PyPI; `all` installs every optional adapter. Core
imports do not load optional dependencies. Queue-only backends cannot be
selected for set or storage components; bind them with
`SCRAPY_QUEUE_BACKEND_TYPE`.

All bundled queue backends declare concurrent-ack support. A third-party deferred-ack backend must explicitly declare this capability when `CONCURRENT_REQUESTS > 1`.

## Before clearing data

| Backend | What to check |
|---|---|
| Redis | [Confirm the connected namespace and prefix](../05-runbooks/runbook.md#clear-redis-data). A storage clear stops at an unexpected key without undoing earlier deletions. |
| MongoDB | [Inspect skipped queue records](../05-runbooks/runbook.md#diagnose-mongodb-pops). Clears can delete more than the reported length. [Verify the target after a failed delete](../05-runbooks/runbook.md#verify-mongodb-deletions); `clear_storage(None)` removes every non-marker document. |
| Kafka, Pulsar, RocketMQ | `clear_queue()` raises `QueueError`. Use broker administration or drain the queue. |
| RabbitMQ | [Settle deliveries before clearing](../05-runbooks/runbook.md#clear-a-rabbitmq-queue). Purge removes only ready messages. This backend refuses while any local delivery on the target queue remains unsettled. |
| Amazon SQS | [Pause writers and drain needed work](../05-runbooks/runbook.md#clear-an-sqs-queue). Purge includes in-flight messages. Run off the reactor and allow 60 seconds after the request. |
| Elasticsearch | A normal queue pop can quarantine up to 32 structurally identified corrupt records per call. See [safe clearing](../05-runbooks/runbook.md#safe-clearing) for ambiguous delete-by-query failures. |
| Memcached | Server-wide `clear_storage(None)` requires `SCRAPY_MEMCACHED_ALLOW_FLUSH_ALL`. |

## Examples

```bash
pip install -e '.[redis,mongodb,elasticsearch]'
```
