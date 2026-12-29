# Scrapy Extension Examples

**Run `quotes_redis` to check all three roles with one service.**
The [Scrapy extension](https://github.com/azwpayne/scrapy-extension) uses Redis
for scheduling, duplicate filtering and item storage. If the crawl fails,
try [the plain spiders](#plain-scrapy-spiders) to isolate Scrapy or site issues.

## Summary

- [Run the example project](#prerequisites) or [find a spider](#example-inventory) for your services.
- [Configure the Scrapy components](#how-configuration-is-split) separately from direct spider access.
- [Troubleshoot startup](#troubleshooting) if a setting has no effect or a backend rejects a role.

## Prerequisites

Use Python 3.11+ and [uv](https://docs.astral.sh/uv/). From the repository root,
install dependencies and check discovery. Listing spiders does not start a
crawl or require a running backend.

```bash
uv sync
cd examples
uv run --no-sync scrapy list
```

Run the remaining commands from `examples/`. A live crawl needs access to
`quotes.toscrape.com` and the services in the [inventory](#example-inventory).
For the default spider, start Redis if it isn't already running:

> **Local development only:** The Docker commands in this guide bind services
> to loopback; do not use them on shared, cloud, or production hosts.

```bash
docker run -d --name scrapy-redis -p 127.0.0.1:6379:6379 redis:7-alpine
uv run --no-sync scrapy crawl quotes_redis
```

## Example Inventory

| Goal | Spider and recipe | Required services |
| --- | --- | --- |
| Check Scrapy without the extension | [`quotes`, `quotes_crawl`](#plain-scrapy-spiders) | None |
| Use one backend for all three roles | [`quotes_redis`](#redis-quotes_redis) | Redis |
| Use MongoDB for all roles | [`quotes_mongodb`](#mongodb-quotes_mongodb) | MongoDB |
| Use Elasticsearch for all roles | [`quotes_elasticsearch`](#elasticsearch-quotes_elasticsearch) | Elasticsearch |
| Send requests through Kafka | [`quotes_kafka`](#kafka-quotes_kafka) | Kafka and Redis for set/storage |
| Send requests through RabbitMQ | [`quotes_rabbitmq`](#rabbitmq-quotes_rabbitmq) | RabbitMQ and Redis for set/storage |
| Select a Redis deployment mode | [`quotes_multi_mode`](#redis-multi-mode-quotes_multi_mode) | Redis Sentinel or Cluster |
| Configure the spider mixin | [`quotes_programmatic`](#programmatic-mixin-configuration-quotes_programmatic) | Redis |
| Manage connections directly | [`quotes_connection_manager`](#low-level-connectionmanager-quotes_connection_manager) | Redis |

The [RocketMQ recipe](#rocketmq-recipe) provides settings, not a bundled spider.

## Configuration and capabilities

### How Configuration Is Split

To change where requests or items go, edit [project settings](examples/settings.py)
or a spider's `custom_settings`. The mixin alone does not change those routes.

| What you want to configure | Where to set it |
| --- | --- |
| Scheduler, duplicate filter and pipeline | `SCRAPY_QUEUE_BACKEND_*`, `SCRAPY_SET_BACKEND_*` and `SCRAPY_STORAGE_BACKEND_*`, respectively |
| The spider's direct `ConnectionManager` access | `BackendSpiderMixin.backend_type` and `backend_settings` |

Scrapy calls the mixin's idempotent setup from `from_crawler()`. Calling
`setup_backend()` in `__init__` is tolerated but unnecessary: `from_crawler()`
finishes setup after attaching the crawler. See [direct construction](#programmatic-mixin-configuration-quotes_programmatic)
for spiders created outside Scrapy.

Backend type precedence for components is:

```text
Scrapy component setting > Scrapy global setting >
environment component setting > environment global setting > redis
```

For backend fields, an explicit nested Scrapy dictionary wins over flat Scrapy
settings, which win over environment variables and model defaults. Thus an
environment variable does not override a value already present in
`settings.py`, `custom_settings`, or a `-s` command-line setting.

### Backend Capabilities

Use the [backend matrix](https://github.com/azwpayne/scrapy-extension/blob/main/docs/07-reference/backend-matrix.md)
to check roles, deployment modes and delivery semantics. Unsupported roles raise
`ConfigurationError` at startup.

- **All roles:** Redis, MongoDB and Elasticsearch.
- **Queue only:** Kafka, RabbitMQ, RocketMQ, Pulsar and SQS. Pulsar and RocketMQ
  cannot report queue depth; SQS reports an approximation.
- **Storage only:** Memcached and DynamoDB. Memcached cannot prefix-clear keys.
  Its server-wide clear requires `SCRAPY_MEMCACHED_ALLOW_FLUSH_ALL=True`.

For a queue-only broker, keep Redis for distributed duplicate filtering and
item storage, as the Kafka and RabbitMQ spiders do:

```python
SCRAPY_QUEUE_BACKEND_TYPE = "kafka"  # or rabbitmq/pulsar/sqs/rocketmq
SCRAPY_SET_BACKEND_TYPE = "redis"
SCRAPY_STORAGE_BACKEND_TYPE = "redis"
```

A local `memory`, `bloom`, or `cuckoo` dedup strategy can run without a Set
backend, but it does not deduplicate across workers.

## Backend Recipes

### Redis (`quotes_redis`)

Use the [first crawl](#prerequisites) with these settings to isolate local data:

```python
SCRAPY_REDIS_MODE = "standalone"
SCRAPY_REDIS_HOST = "localhost"
SCRAPY_REDIS_PORT = 6379
SCRAPY_REDIS_DB = 0
SCRAPY_REDIS_NAMESPACE = "quotes-dev"
# SCRAPY_REDIS_USERNAME = "crawler"
# SCRAPY_REDIS_PASSWORD = "secret"
```

Every deployment sharing a Redis database should have a distinct namespace.
The default is `scrapy-extension`; it separates queue/set/storage domains but
does not distinguish two applications. New namespaced keys do not fall back to
the legacy unnamespaced layout. Drain or migrate persistent deployments before
upgrading; see the
[migration guide](https://github.com/azwpayne/scrapy-extension/blob/main/docs/06-guides/user-guides/migration-guide.md).

Deployment modes:

Standalone (one static primary; the old `master_slave` spelling is a
deprecated primary-only alias and does not support replica reads):

```python
SCRAPY_REDIS_MODE = "standalone"
SCRAPY_REDIS_HOST = "primary.redis.internal"
SCRAPY_REDIS_SSL_ENABLED = True
SCRAPY_REDIS_SSL_CAFILE = "/etc/ssl/redis-ca.pem"
SCRAPY_REDIS_SSL_CHECK_HOSTNAME = True
```

Sentinel:

```python
SCRAPY_REDIS_MODE = "sentinel"
SCRAPY_REDIS_SENTINELS = ["sentinel1:26379", "sentinel2:26379"]
SCRAPY_REDIS_SENTINEL_MASTER_NAME = "mymaster"
SCRAPY_REDIS_SSL_ENABLED = True
SCRAPY_REDIS_SSL_CAFILE = "/etc/ssl/redis-ca.pem"
SCRAPY_REDIS_SSL_CHECK_HOSTNAME = True
```

Cluster (Redis Cluster supports DB0 only):

```python
SCRAPY_REDIS_MODE = "cluster"
SCRAPY_REDIS_CLUSTER_STARTUP_NODES = ["node1:7000", "node2:7000"]
SCRAPY_REDIS_DB = 0
SCRAPY_REDIS_CLUSTER_MAX_REDIRECTS = 5
SCRAPY_REDIS_SSL_ENABLED = True
SCRAPY_REDIS_SSL_CAFILE = "/etc/ssl/redis-ca.pem"
SCRAPY_REDIS_SSL_CHECK_HOSTNAME = True
```

TLS fields use these exact names: `SCRAPY_REDIS_SSL_ENABLED`,
`SCRAPY_REDIS_SSL_CAFILE`, and `SCRAPY_REDIS_SSL_CHECK_HOSTNAME`. Redis
addresses must be bare scalar hosts or `host:port` / `[IPv6]:port` list
entries; put credentials in their dedicated fields. TLS certificate material
requires `SSL_ENABLED=True`. Remote authenticated connections require verified
TLS; unauthenticated connections to non-loopback addresses are rejected unless
`SCRAPY_REDIS_SSL_ENABLED=True` with a CA file or
`SCRAPY_REDIS_ALLOW_REMOTE_PLAINTEXT=True` on a trusted private network.
Sentinel and Cluster discovery can return non-loopback masters/shards, so
loopback seed lists do not prove locality: `SCRAPY_REDIS_ALLOW_REMOTE_PLAINTEXT=True`
is required for anonymous plaintext even with loopback seeds. Direct standalone
(and its deprecated primary-only `master_slave` alias) keeps the anonymous
loopback exception; authenticated `master_slave` loopback connections still
require verified TLS. Sentinel control credentials are independent from the discovered Redis master's
credentials, so configure both when necessary.

The mixin spider needs only the backend declaration:

```python
class QuotesRedisSpider(QuotesParsingMixin, BackendSpiderMixin, scrapy.Spider):
    name = "quotes_redis"
    backend_type = BackendType.REDIS
```

### MongoDB (`quotes_mongodb`)

```bash
docker run -d --name scrapy-mongo -p 127.0.0.1:27017:27017 mongo:7
uv run --no-sync scrapy crawl quotes_mongodb
```

The spider's `custom_settings` sets `SCRAPY_BACKEND_TYPE=mongodb`, so Queue,
Set, and Storage all use MongoDB. Configure modes through Scrapy settings, not
ad-hoc spider attributes:

```python
SCRAPY_MONGO_MODE = "standalone"
SCRAPY_MONGO_URI = "mongodb://localhost:27017"
SCRAPY_MONGO_DATABASE = "scrapy_quotes"
```

Replica set:

```python
SCRAPY_MONGO_MODE = "replica_set"
SCRAPY_MONGO_URI = "mongodb://rs1:27017,rs2:27017,rs3:27017"
SCRAPY_MONGO_REPLICA_SET_NAME = "crawler-rs"
SCRAPY_MONGO_READ_PREFERENCE = "secondary"
SCRAPY_MONGO_TLS_ENABLED = True
```

Sharded cluster:

```python
SCRAPY_MONGO_MODE = "sharded_cluster"
SCRAPY_MONGO_MONGOS_ROUTERS = ["mongos1:27017", "mongos2:27017"]
SCRAPY_MONGO_TLS_ENABLED = True
```

Atlas requires an explicit SRV URI:

```python
SCRAPY_MONGO_MODE = "atlas"
SCRAPY_MONGO_URI = "mongodb+srv://cluster.example.net"
```

Configure credentials with `SCRAPY_MONGO_USERNAME` and
`SCRAPY_MONGO_PASSWORD`; MongoDB URIs reject userinfo, fragments, and
authentication/TLS query options. Never log the full URI. Unauthenticated
connections to non-loopback endpoints require TLS (`tls_enabled=True`, or
Atlas) or `SCRAPY_MONGO_ALLOW_REMOTE_PLAINTEXT=True` on a trusted private
network.

### Kafka (`quotes_kafka`)

Kafka is queue-only. The example selects Kafka only for the queue and uses
Redis for Set and Storage:

```bash
uv run --no-sync scrapy crawl quotes_kafka
```

```python
SCRAPY_QUEUE_BACKEND_TYPE = "kafka"
SCRAPY_KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
SCRAPY_KAFKA_GROUP_ID = "scrapy-extension"
SCRAPY_SET_BACKEND_TYPE = "redis"
SCRAPY_STORAGE_BACKEND_TYPE = "redis"
```

Confluent Cloud uses SASL/SSL settings:

```python
SCRAPY_KAFKA_MODE = "confluent"
SCRAPY_KAFKA_CONFLUENT_BOOTSTRAP_SERVERS = "pkc.example:9092"
SCRAPY_KAFKA_CONFLUENT_API_KEY = "api-key"
SCRAPY_KAFKA_CONFLUENT_API_SECRET = "api-secret"
```

Do not select `priority` or `work_stealing` with Kafka; both strategies are
rejected because one logical queue fans out to physical topics that the
consumer cannot isolate safely.

### RabbitMQ (`quotes_rabbitmq`)

RabbitMQ is queue-only. The example uses its queue with Redis Set/Storage:

```bash
docker run -d --name scrapy-rabbit -p 127.0.0.1:5672:5672 -p 127.0.0.1:15672:15672 rabbitmq:3-management
uv run --no-sync scrapy crawl quotes_rabbitmq
```

Use a credential-free URL plus the required username/password fields:

```python
SCRAPY_QUEUE_BACKEND_TYPE = "rabbitmq"
SCRAPY_RABBITMQ_URL = "amqp://localhost:5672/"
SCRAPY_RABBITMQ_USERNAME = "guest"
SCRAPY_RABBITMQ_PASSWORD = "guest"

SCRAPY_SET_BACKEND_TYPE = "redis"
SCRAPY_STORAGE_BACKEND_TYPE = "redis"
```

Plaintext is limited to loopback. Use `amqps://` and non-guest credentials for
a remote broker; URL userinfo is rejected.

Mirrored queue settings use real Scrapy keys:

```python
SCRAPY_RABBITMQ_MODE = "mirrored_queues"
SCRAPY_RABBITMQ_URL = "amqps://rabbit1:5671/"
SCRAPY_RABBITMQ_USERNAME = "crawler"
SCRAPY_RABBITMQ_PASSWORD = "secret"
SCRAPY_RABBITMQ_CLUSTER_NODES = ["rabbit2:5671", "rabbit3:5671"]
SCRAPY_RABBITMQ_SSL_CAFILE = "/etc/ssl/rabbit-ca.pem"
SCRAPY_RABBITMQ_HA_MODE = "all"
```

Publishing uses confirms plus mandatory routing. An unroutable or negatively
acknowledged publish raises instead of returning success.

### RocketMQ Recipe

RocketMQ is queue-only and connects to a RocketMQ 5 gRPC proxy, not the legacy
NameServer protocol port:

```python
SCRAPY_QUEUE_BACKEND_TYPE = "rocketmq"
SCRAPY_ROCKETMQ_NAMESRV_ADDRESS = "localhost:8081"
SCRAPY_ROCKETMQ_INVISIBLE_DURATION = 300
SCRAPY_SET_BACKEND_TYPE = "redis"
SCRAPY_STORAGE_BACKEND_TYPE = "redis"
```

`invisible_duration` is 10..43200 seconds. The extension does not renew the
lease; set it above the maximum time from queue pop to downloader response.
Nack uses RocketMQ's 10-second minimum. Queue depth is unavailable, so
depth-driven backpressure and queue-depth metrics cannot operate. `priority`
and `work_stealing` are rejected for the same consumer-isolation reason as
Kafka.

### ElasticSearch (`quotes_elasticsearch`)

```bash
docker run -d --name scrapy-elastic -p 127.0.0.1:9200:9200 \
  -e discovery.type=single-node \
  -e xpack.security.enabled=false \
  docker.elastic.co/elasticsearch/elasticsearch:9.6.0
uv run --no-sync scrapy crawl quotes_elasticsearch
```

```python
SCRAPY_ELASTICSEARCH_MODE = "standalone"
SCRAPY_ELASTICSEARCH_HOSTS = ["http://localhost:9200"]
```

Pydantic list environment values must be JSON, not comma-separated text:

```bash
export SCRAPY_ELASTICSEARCH_HOSTS='["https://es1.example:9200","https://es2.example:9200"]'
```

Cloud mode:

```python
SCRAPY_ELASTICSEARCH_MODE = "cloud"
SCRAPY_ELASTICSEARCH_CLOUD_ID = "deployment:encoded-value"
SCRAPY_ELASTICSEARCH_API_KEY = "api-key"
```

Credential-bearing standalone connections over cleartext `http://` fail
configuration validation. Use HTTPS and certificate verification.

### Programmatic Mixin Configuration (`quotes_programmatic`)

`backend_settings` configures direct mixin access. It does not replace the
project's Scheduler/DupeFilter/Pipeline settings.

```python
class TenantSpider(BackendSpiderMixin, scrapy.Spider):
    name = "tenant"
    backend_type = BackendType.REDIS
    backend_settings = {
        "host": "redis.internal",
        "port": 6379,
        "db": 0,
        "namespace": "tenant-a",
        "ssl_enabled": True,
        "ssl_cafile": "/etc/ssl/redis-ca.pem",
    }
```

Scrapy-created spiders initialize this automatically. Direct construction is a
different lifecycle and must be explicit:

```python
spider = TenantSpider()
try:
    manager = spider.setup_backend()
    storage = manager.get_storage_backend()
    storage.store("probe", b"ok")
finally:
    spider.close_backend()
```

Do not reuse a namespace between tenants. A Redis database number alone is not
portable isolation for Cluster deployments.

### Redis Multi-Mode (`quotes_multi_mode`)

Start a Sentinel or Cluster deployment first. The standalone Redis container
in [Prerequisites](#prerequisites) cannot provide discovery. The spider uses
Sentinel at `127.0.0.1:26379` by default, or Cluster at `127.0.0.1:7000`:

```bash
SCRAPY_EXAMPLE_REDIS_MODE=sentinel uv run --no-sync scrapy crawl quotes_multi_mode
SCRAPY_EXAMPLE_REDIS_MODE=cluster uv run --no-sync scrapy crawl quotes_multi_mode
```

The [spider](examples/spiders/quotes_multi_mode.py) applies the selected
configuration to both the mixin and `SCRAPY_BACKEND_SETTINGS`.

- **Discovery:** Set `SCRAPY_EXAMPLE_REDIS_SENTINELS` (comma-separated
  `host:port` values) and `SCRAPY_EXAMPLE_REDIS_SENTINEL_MASTER`, or set
  `SCRAPY_EXAMPLE_REDIS_CLUSTER_NODES`. The Cluster settings field is
  `cluster_startup_nodes`, not `startup_nodes`.
- **Authentication:** Set `REDIS_PASSWORD` and, for Sentinel control access,
  `REDIS_SENTINEL_PASSWORD`. Enable `ssl_enabled=True` and configure a CA file
  in the spider for authenticated discovery, even with loopback seeds.
- **Local development:** The default seed lists opt in to anonymous plaintext.
  Overriding the endpoints removes that opt-in. Use verified TLS or explicitly
  set `SCRAPY_EXAMPLE_REDIS_ALLOW_REMOTE_PLAINTEXT=true` only on a trusted
  development network without credentials.

### Low-Level ConnectionManager (`quotes_connection_manager`)

Each successful registry acquisition owns exactly one release:

```python
manager = ConnectionManager.get_manager(
    backend_type=BackendType.REDIS,
    settings={"host": "localhost", "port": 6379, "namespace": "manual"},
)
try:
    queue = manager.get_queue_backend()
    seen = manager.get_set_backend()
    storage = manager.get_storage_backend()
finally:
    manager.close()
```

Managers with the same backend type and normalized settings share a raw
connection through reference counting. Calling `close()` twice for one
acquisition can release another holder's reference; pair each acquisition with
exactly one `close()`, normally in `finally`. Accessing an unsupported
capability raises `NotImplementedError`; configuration-time component binding
normally catches the same mismatch earlier as `ConfigurationError`.

The example spider wires its own close signal because it acquires the manager
directly. The mixin already performs that signal wiring and should not be wired
again.

### Plain Scrapy Spiders

`quotes` and `quotes_crawl` override the example project's global components:

```bash
uv run --no-sync scrapy crawl quotes -O quotes.json
uv run --no-sync scrapy crawl quotes_crawl -O quotes-crawl.json
```

They use Scrapy's standard scheduler and `RFPDupeFilter` and disable the
extension item pipeline. They are useful controls when diagnosing whether a
failure is in the target site, Scrapy, or a backend integration.

## Troubleshooting

### Backend did not change after exporting an environment variable

Inspect the spider's `custom_settings` and project `settings.py`. Explicit
Scrapy values have higher precedence. Override them with Scrapy's command-line
priority, for example:

```bash
uv run --no-sync scrapy crawl quotes_redis \
  -s SCRAPY_REDIS_NAMESPACE=one-off-test
```

### Queue-only backend fails capability validation

Bind only `SCRAPY_QUEUE_BACKEND_TYPE` to Kafka, RabbitMQ, Pulsar, SQS, or
RocketMQ. Keep a set-capable backend for the default distributed dedup strategy
and a storage-capable backend for the pipeline, or replace/disable those
components intentionally.

### `ValidationError` versus `ConfigurationError`

Direct explicit-argument construction raises Pydantic `ValidationError` for
field type, range, enum, and extra-field failures; scalar-grammar failures on
float fields (other than Memcached timeouts) and base `Settings` integer fields
also surface as redacted `ValidationError`. Unknown adapter keys, unsupported
component capabilities, project cross-field constraints, boolean/backend-integer
scalar-grammar failures, and malformed environment scalar text raise
`ConfigurationError`. Component and connection-manager startup rebuilds both
families as redacted `ConfigurationError`.

### A renamed Redis deployment starts empty

The current namespace layout intentionally does not read old unnamespaced keys.
Do not use `FLUSHDB` as a migration tool on a shared database. Follow the
[migration guide](https://github.com/azwpayne/scrapy-extension/blob/main/docs/06-guides/user-guides/migration-guide.md).

### Spider not found

Run commands from the example Scrapy project:

```bash
cd examples
uv run --no-sync scrapy list
```
