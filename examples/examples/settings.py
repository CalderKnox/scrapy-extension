# Scrapy settings for examples project
#
# This configuration demonstrates scrapy-extension with Redis as the default
# backend. Uncomment alternative backend blocks to switch to MongoDB,
# ElasticSearch, or a queue-only backend configured per component.
#
#     https://docs.scrapy.org/en/latest/topics/settings.html
#     https://docs.scrapy.org/en/latest/topics/downloader-middleware.html
#     https://docs.scrapy.org/en/latest/topics/spider-middleware.html

BOT_NAME = "examples"

SPIDER_MODULES = ["examples.spiders"]
NEWSPIDER_MODULE = "examples.spiders"

ADDONS = {}

# Crawl responsibly by identifying yourself (and your website) on the user-agent
# USER_AGENT = "examples (+http://www.yourdomain.com)"

# Obey robots.txt rules
ROBOTSTXT_OBEY = True

# Concurrency and throttling settings
CONCURRENT_REQUESTS_PER_DOMAIN = 1
DOWNLOAD_DELAY = 1

# Disable cookies (enabled by default)
# COOKIES_ENABLED = False

# Disable Telnet Console (enabled by default)
# TELNETCONSOLE_ENABLED = False

# Set settings whose default value is deprecated to a future-proof value
FEED_EXPORT_ENCODING = "utf-8"

# =============================================================================
# scrapy-extension: Backend Configuration
# =============================================================================

# --- Scheduler & DupeFilter (required for distributed crawling) ---
SCHEDULER = "scrapy_extension.schedule.scheduler.BackendScheduler"
DUPEFILTER_CLASS = "scrapy_extension.dupefilter.dupefilter.BackendDupeFilter"

# --- Item Pipeline (stores items in backend storage) ---
ITEM_PIPELINES = {
    "scrapy_extension.pipeline.pipeline.BackendPipeline": 300,
}

# --- Pipeline options ---
SCRAPY_PIPELINE_KEY_PREFIX = "items"
# SCRAPY_PIPELINE_TTL = 3600  # Optional: items expire after 1 hour (seconds)

# =============================================================================
# Backend Selection (redis | mongodb | kafka | rabbitmq | elasticsearch |
#                   rocketmq | pulsar | sqs | memcached | dynamodb)
# =============================================================================

SCRAPY_BACKEND_TYPE = "redis"

# =============================================================================
# Redis Configuration (Default)
# =============================================================================
# Effective modes: standalone (default), sentinel, cluster.
# master_slave is a deprecated primary-only alias with no replica routing.

SCRAPY_REDIS_HOST = "localhost"
SCRAPY_REDIS_PORT = 6379
SCRAPY_REDIS_DB = 0
# SCRAPY_REDIS_PASSWORD = "secret"  # Optional

# For one static primary, keep standalone and set HOST/PORT. Use Sentinel for
# discovery/failover; replica-read configuration is intentionally unsupported.

# --- Redis Sentinel Mode (High Availability) ---
# Authenticated non-standalone connections require verified TLS.
# SCRAPY_REDIS_MODE = "sentinel"
# SCRAPY_REDIS_SENTINELS = ["sentinel1:26379", "sentinel2:26379", "sentinel3:26379"]
# SCRAPY_REDIS_SENTINEL_MASTER_NAME = "mymaster"
# SCRAPY_REDIS_SENTINEL_PASSWORD = "sentinel_secret"
# SCRAPY_REDIS_PASSWORD = "redis_secret"
# SCRAPY_REDIS_SSL_ENABLED = True
# SCRAPY_REDIS_SSL_CAFILE = "/path/to/redis-ca.pem"

# --- Redis Cluster Mode ---
# SCRAPY_REDIS_MODE = "cluster"
# SCRAPY_REDIS_CLUSTER_STARTUP_NODES = ["node1:7000", "node2:7000", "node3:7000"]
# SCRAPY_REDIS_DB = 0  # Cluster supports DB0 only; use namespace for isolation
# SCRAPY_REDIS_CLUSTER_MAX_REDIRECTS = 5
# SCRAPY_REDIS_SSL_ENABLED = True
# SCRAPY_REDIS_SSL_CAFILE = "/path/to/redis-ca.pem"

# =============================================================================
# MongoDB Configuration (Uncomment to use)
# =============================================================================
# Supports modes: standalone (default), replica_set, sharded_cluster, atlas

# SCRAPY_BACKEND_TYPE = "mongodb"
# SCRAPY_MONGO_URI = "mongodb://localhost:27017"
# SCRAPY_MONGO_DATABASE = "scrapy"

# --- MongoDB Replica Set ---
# SCRAPY_MONGO_MODE = "replica_set"
# SCRAPY_MONGO_REPLICA_SET_NAME = "myReplicaSet"
# SCRAPY_MONGO_REPLICA_SET_MEMBERS = ["host1:27017", "host2:27017", "host3:27017"]
# SCRAPY_MONGO_TLS_ENABLED = True

# --- MongoDB Sharded Cluster ---
# SCRAPY_MONGO_MODE = "sharded_cluster"
# SCRAPY_MONGO_MONGOS_ROUTERS = ["mongos1:27017", "mongos2:27017"]
# SCRAPY_MONGO_TLS_ENABLED = True

# --- MongoDB Atlas (Cloud) ---
# SCRAPY_MONGO_MODE = "atlas"
# SCRAPY_MONGO_URI = "mongodb+srv://cluster0.xxxxx.mongodb.net"
# SCRAPY_MONGO_DATABASE = "scrapy"
# SCRAPY_MONGO_USERNAME = "user"
# SCRAPY_MONGO_PASSWORD = "set-via-secret-manager"

# =============================================================================
# Kafka Configuration (Uncomment to use)
# =============================================================================
# Note: Kafka only supports Queue operations (no Set/Storage for dedup/storage).
# Keep Redis for the set and storage components in a hybrid deployment.

# SCRAPY_QUEUE_BACKEND_TYPE = "kafka"
# SCRAPY_SET_BACKEND_TYPE = "redis"
# SCRAPY_STORAGE_BACKEND_TYPE = "redis"
# SCRAPY_KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
# SCRAPY_KAFKA_GROUP_ID = "scrapy-spiders"

# --- Kafka Cluster ---
# SCRAPY_KAFKA_MODE = "cluster"
# SCRAPY_KAFKA_CLUSTER_BROKERS = ["localhost:9092", "localhost:9093", "localhost:9094"]
# SCRAPY_KAFKA_REPLICATION_FACTOR = 3

# --- Confluent Cloud ---
# SCRAPY_KAFKA_MODE = "confluent"
# SCRAPY_KAFKA_CONFLUENT_BOOTSTRAP_SERVERS = "pkc-xxx.us-east-1.aws.confluent.cloud:9092"
# SCRAPY_KAFKA_CONFLUENT_API_KEY = "API_KEY"
# SCRAPY_KAFKA_CONFLUENT_API_SECRET = "API_SECRET"

# =============================================================================
# RabbitMQ Configuration (Uncomment to use)
# =============================================================================
# Note: RabbitMQ only supports Queue operations (no Set/Storage for dedup/storage).
# Keep Redis for the set and storage components in a hybrid deployment.

# SCRAPY_QUEUE_BACKEND_TYPE = "rabbitmq"
# SCRAPY_SET_BACKEND_TYPE = "redis"
# SCRAPY_STORAGE_BACKEND_TYPE = "redis"
# SCRAPY_RABBITMQ_URL = "amqp://localhost:5672/"
# SCRAPY_RABBITMQ_USERNAME = "guest"
# SCRAPY_RABBITMQ_PASSWORD = "guest"

# --- RabbitMQ Cluster ---
# Remote brokers require TLS and a non-guest account.
# SCRAPY_RABBITMQ_MODE = "cluster"
# SCRAPY_RABBITMQ_URL = "amqps://rabbit1:5671/"
# SCRAPY_RABBITMQ_USERNAME = "crawler"
# SCRAPY_RABBITMQ_PASSWORD = "secret"
# SCRAPY_RABBITMQ_CLUSTER_NODES = ["rabbit2:5671", "rabbit3:5671"]
# SCRAPY_RABBITMQ_SSL_CAFILE = "/path/to/ca.pem"

# --- RabbitMQ Mirrored Queues (HA) ---
# SCRAPY_RABBITMQ_MODE = "mirrored_queues"
# SCRAPY_RABBITMQ_HA_MODE = "exactly"
# SCRAPY_RABBITMQ_HA_PARAMS = "2"
# SCRAPY_RABBITMQ_HA_SYNC_MODE = "automatic"

# --- RabbitMQ SSL/TLS ---
# SCRAPY_RABBITMQ_SSL_ENABLED = True
# SCRAPY_RABBITMQ_SSL_CAFILE = "/path/to/ca.pem"
# SCRAPY_RABBITMQ_SSL_CERTFILE = "/path/to/cert.pem"
# SCRAPY_RABBITMQ_SSL_KEYFILE = "/path/to/key.pem"

# =============================================================================
# ElasticSearch Configuration (Uncomment to use)
# =============================================================================
# Supports modes: standalone (default), cloud

# SCRAPY_BACKEND_TYPE = "elasticsearch"
# SCRAPY_ELASTICSEARCH_HOSTS = ["http://localhost:9200"]

# --- ElasticSearch with Auth ---
# Credentialed standalone connections require https://.
# SCRAPY_ELASTICSEARCH_HOSTS = ["https://localhost:9200"]
# SCRAPY_ELASTICSEARCH_USERNAME = "elastic"
# SCRAPY_ELASTICSEARCH_PASSWORD = "set-via-secret-manager"

# --- ElasticSearch with API Key ---
# API-key connections over standalone hosts also require https://.
# SCRAPY_ELASTICSEARCH_HOSTS = ["https://localhost:9200"]
# SCRAPY_ELASTICSEARCH_API_KEY = "your-api-key"

# --- Elastic Cloud ---
# SCRAPY_ELASTICSEARCH_MODE = "cloud"
# SCRAPY_ELASTICSEARCH_CLOUD_ID = "your-cloud-id"
# SCRAPY_ELASTICSEARCH_API_KEY = "your-api-key"

# --- Custom Index Names ---
# SCRAPY_ELASTICSEARCH_QUEUE_INDEX = "scrapy_queue"
# SCRAPY_ELASTICSEARCH_SET_INDEX = "scrapy_set"
# SCRAPY_ELASTICSEARCH_STORAGE_INDEX = "scrapy_storage"

# =============================================================================
# RocketMQ Configuration (Uncomment to use)
# =============================================================================
# Note: RocketMQ only supports Queue operations (no Set/Storage for dedup/storage).
# Keep Redis for the set and storage components in a hybrid deployment.

# SCRAPY_QUEUE_BACKEND_TYPE = "rocketmq"
# SCRAPY_SET_BACKEND_TYPE = "redis"
# SCRAPY_STORAGE_BACKEND_TYPE = "redis"
# SCRAPY_ROCKETMQ_NAMESRV_ADDRESS = "localhost:8081"

# --- RocketMQ Cluster ---
# SCRAPY_ROCKETMQ_MODE = "cluster"
# SCRAPY_ROCKETMQ_NAMESRV_ADDRESS = "10.0.0.11:8081;10.0.0.12:8081"
# SCRAPY_ROCKETMQ_TLS_ENABLED = True

# --- Alibaba Cloud RocketMQ ---
# SCRAPY_ROCKETMQ_MODE = "cloud"
# SCRAPY_ROCKETMQ_NAMESRV_ADDRESS = "your-namesrv.addr.aliyun.com:8080"
# SCRAPY_ROCKETMQ_ACCESS_KEY = "your_access_key"
# SCRAPY_ROCKETMQ_SECRET_KEY = "your_secret_key"
# SCRAPY_ROCKETMQ_TLS_ENABLED = True

# --- RocketMQ Consumer/Producer Settings ---
# SCRAPY_ROCKETMQ_CONSUMER_GROUP = "scrapy-extension-consumer"
# SCRAPY_ROCKETMQ_SEND_TIMEOUT = 3000
