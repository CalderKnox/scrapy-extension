"""Shared safe rendering boundary for Pydantic settings validation errors."""

from __future__ import annotations

import math
import re
from collections.abc import Mapping
from importlib import import_module
from typing import Annotated, Any, NoReturn, Self, cast, get_args, get_origin

from pydantic import SecretBytes, SecretStr, ValidationError, model_validator
from pydantic.config import ExtraValues
from pydantic_core import InitErrorDetails
from pydantic_settings import (
    BaseSettings,
    PydanticBaseSettingsSource,
    SettingsError,
)

from scrapy_extension.exceptions import sanitize_configuration_error
from scrapy_extension.exceptions.base import (
    ConfigurationError,
    _register_trusted_static_messages,
)
from scrapy_extension.settings._aws import _AWS_SAFE_CONFIGURATION_MESSAGES
from scrapy_extension.settings._broker_endpoints import (
    KAFKA_BROKER_ENDPOINTS_ERROR,
    ROCKETMQ_NAMESRV_ENDPOINTS_ERROR,
)

_SAFE_SETTINGS_ERROR_NAMES: frozenset[str] = frozenset(
    {
        "SCRAPY_BACKEND_TYPE",
        "collection_names",
    }
)
_SAFE_SETTINGS_CONFIGURATION_MESSAGES: frozenset[str] = frozenset(
    {
        "api_key and basic-auth (username/password) are mutually exclusive; remove one authentication method.",
        "basic authentication requires both username and password; set 'password'.",
        "basic authentication requires both username and password; set 'username'.",
        "api_key must not be blank when supplied.",
        "password must not be blank when supplied.",
        "Authenticated Pulsar connections require 'pulsar+ssl://' transport.",
        "CLOUD mode requires SDK certificate verification.",
        "ElasticSearch cloud_id requires mode='cloud'.",
        "ElasticSearch CLOUD mode requires 'cloud_id' to be set.",
        "ElasticSearch CLOUD mode requires an auth method: set 'api_key' or both 'username' and 'password'. Elastic Cloud always rejects an anonymous client (401), so a no-auth config would surface as an opaque health-check failure at connect() rather than here.",
        "Kafka CONFLUENT mode requires 'confluent_api_key' to be set. Without them the client could fall back to an unauthenticated SDK transport.",
        "Kafka CONFLUENT mode requires 'confluent_api_key and confluent_api_secret' to be set. Without them the client could fall back to an unauthenticated SDK transport.",
        "Kafka CONFLUENT mode requires 'confluent_api_secret' to be set. Without them the client could fall back to an unauthenticated SDK transport.",
        (
            "Kafka CONFLUENT mode does not accept TLS material "
            "(ssl_cafile / ssl_certfile / ssl_keyfile) because the backend builds "
            "a fixed SASL_SSL client that drops it; a private-CA pin would "
            "silently never reach the SDK."
        ),
        (
            "Kafka CONFLUENT mode does not accept an explicit security_protocol "
            "because the backend builds a fixed SASL_SSL client that overrides "
            "it; leave security_protocol unset (recommended) — an explicit "
            "'SASL_SSL' additionally requires full SASL material "
            "(sasl_mechanism and sasl_username/sasl_password) that the fixed "
            "client overrides anyway, and is not recommended."
        ),
        "Kafka TLS connections require ssl_check_hostname=True.",
        "Kafka TLS setting 'ssl_cafile' cannot be blank.",
        "Kafka TLS setting 'ssl_certfile' cannot be blank.",
        "Kafka TLS setting 'ssl_keyfile' cannot be blank.",
        "Kafka TLS setting 'ssl_cafile' requires a TLS security_protocol (SSL or SASL_SSL).",
        "Kafka TLS setting 'ssl_certfile' requires a TLS security_protocol (SSL or SASL_SSL).",
        "Kafka TLS setting 'ssl_keyfile' requires a TLS security_protocol (SSL or SASL_SSL).",
        "Kafka TLS client authentication requires both certificate and key files.",
        "Kafka cluster_brokers requires mode='cluster'.",
        "Kafka confluent_bootstrap_servers requires mode='confluent'.",
        KAFKA_BROKER_ENDPOINTS_ERROR,
        "min_pool_size must be <= max_pool_size — an inverted pair makes the connection pool unable to satisfy any checkout (deadlock under load).",
        "MongoDB mongos_routers require mode='sharded_cluster'.",
        "MongoDB replica_set_members require mode='replica_set'.",
        "MongoDB replica_set_name requires mode='replica_set'.",
        "MongoDB ATLAS mode requires an explicit 'mongodb+srv://' uri. atlas_cluster_name cannot replace uri because the backend uses uri verbatim and a complete Atlas SRV hostname cannot be derived from a cluster display name.",
        "MongoDB REPLICA_SET mode requires 'replica_set_name' to be set, or a uri that already carries a '?replicaSet=...' query.",
        "MongoDB TLS uses a single combined certificate+key file (tlsCertificateKeyFile); set tls_cert_file OR tls_key_file, not both -- setting both silently drops the key.",
        "MongoDB TLS certificate settings require tls_enabled=True or mode='atlas'.",
        "MongoDB TLS certificate paths must be non-empty when set.",
        "Pulsar cluster service_url must use a single scheme followed by a comma-separated endpoint list.",
        "Redis SENTINEL mode requires 'sentinel_master_name' to be set. No endpoint or credential values are included in this error.",
        "Redis SENTINEL mode requires 'sentinels' to be set. No endpoint or credential values are included in this error.",
        "Redis SENTINEL mode requires 'sentinels and sentinel_master_name' to be set. No endpoint or credential values are included in this error.",
        ROCKETMQ_NAMESRV_ENDPOINTS_ERROR,
        "SASL credentials (sasl_username / sasl_password / sasl_mechanism) require a 'SASL_'-prefixed security_protocol ('SASL_SSL'); the Kafka client silently ignores the SASL fields otherwise (auth never attempted).",
        "ssl_enabled=True requires 'ssl_cafile' to be set (path to a CA certificate bundle).",
        "username must not be blank when supplied.",
        "A SASL security_protocol requires an explicit sasl_mechanism.",
        "An amqps:// URL cannot be downgraded with ssl_enabled=False.",
        "allow_remote_http must be a boolean.",
        "Authenticated MongoDB connections require verified TLS unless they are direct standalone loopback development connections.",
        "Authenticated Pulsar connections require certificate verification.",
        "Authenticated Pulsar connections require hostname verification.",
        "Remote Pulsar TLS connections require certificate verification.",
        "Remote Pulsar TLS connections require hostname verification.",
        "Remote Redis TLS connections require ssl_check_hostname=True.",
        "Remote standalone HTTP endpoints require allow_remote_http=True. Use this override only for an explicitly trusted private network.",
        (
            "Remote unauthenticated plaintext Elasticsearch connections require "
            "allow_remote_plaintext=True. Enable TLS or use this override only "
            "for a trusted private network."
        ),
        (
            "Remote unauthenticated plaintext Kafka connections require "
            "allow_remote_plaintext=True. Enable TLS or use this override only "
            "for a trusted private network."
        ),
        (
            "Remote unauthenticated plaintext MongoDB connections require "
            "allow_remote_plaintext=True. Enable TLS or use this override only "
            "for a trusted private network."
        ),
        (
            "Remote unauthenticated plaintext Pulsar connections require "
            "allow_remote_plaintext=True. Enable TLS or use this override only "
            "for a trusted private network."
        ),
        (
            "Remote unauthenticated plaintext Redis connections require "
            "allow_remote_plaintext=True. Enable TLS or use this override only "
            "for a trusted private network."
        ),
        (
            "Remote unauthenticated plaintext RocketMQ connections require "
            "allow_remote_plaintext=True. Enable TLS or use this override only "
            "for a trusted private network."
        ),
        "Remote or authenticated Elasticsearch TLS requires verify_certs=True.",
        "Authenticated RocketMQ connections require tls_enabled=True.",
        "Cloud mode requires access_key and secret_key.",
        "Confluent API credentials require mode='confluent'; other modes ignore them.",
        "Credentials over http:// (cleartext) are not permitted; use https:// for any authenticated host or remove the credentials.",
        "Each Pulsar endpoint must be a host with an optional valid port.",
        "Explicit AWS credentials cannot be sent to a remote HTTP endpoint; use HTTPS or a loopback LocalStack endpoint.",
        "allow_insecure_connection applies only to pulsar+ssl://.",
        "ca_certs is unsupported in CLOUD mode because this backend does not pass it to the SDK.",
        "ca_certs requires every standalone Elasticsearch host to use https://.",
        "Elasticsearch TLS setting 'ca_certs' cannot be blank.",
        "Elasticsearch TLS setting 'ca_certs' requires verify_certs=True.",
        "GSSAPI uses ambient Kerberos credentials; sasl_username and sasl_password would be ignored.",
        "Kafka CONFLUENT mode requires a real Confluent Cloud endpoint: set 'confluent_bootstrap_servers' (e.g. pkc-xxx.us-east-1.aws.confluent.cloud:9092) or override 'bootstrap_servers' with a real endpoint. An empty, whitespace, or localhost:9092 (the STANDALONE default) value cannot reach Confluent Cloud.",
        "Kafka QueueBackend requires acks=1 or acks='all'; acks=0 cannot confirm broker acceptance.",
        "Kafka acks must be 1 or 'all', not a boolean.",
        "Kafka acks must be 1 or 'all'.",
        "Kafka group_id must be a non-empty string.",
        (
            "KafkaBackend requires enable_auto_commit=False because queue "
            "delivery completion is controlled by QueueBackend.ack(); enabling "
            "Kafka auto-commit can commit a request before Scrapy processes it."
        ),
        "PLAIN authentication requires sasl_username.",
        "PLAIN authentication requires sasl_password.",
        "SCRAM-SHA-256 authentication requires sasl_username.",
        "SCRAM-SHA-256 authentication requires sasl_password.",
        "SCRAM-SHA-512 authentication requires sasl_username.",
        "SCRAM-SHA-512 authentication requires sasl_password.",
        "confluent_api_key must be a string when explicitly configured.",
        "confluent_api_key must be non-empty when explicitly configured.",
        "confluent_api_secret must be a string when explicitly configured.",
        "confluent_api_secret must be non-empty when explicitly configured.",
        "sasl_username must be a string when explicitly configured.",
        "sasl_username must be non-empty when explicitly configured.",
        "sasl_password must be a string when explicitly configured.",
        "sasl_password must be non-empty when explicitly configured.",
        "max_priority_partitions must be an integer greater than or equal to 1.",
        "num_partitions must be an integer greater than or equal to 1.",
        "replication_factor must be an integer greater than or equal to 1.",
        "retention_ms must be an integer greater than or equal to 0.",
        "min_insync_replicas must be an integer greater than or equal to 1.",
        "Memcached host must be a bare hostname or IP address.",
        "Memcached host must be a non-empty hostname or IP address.",
        "Memcached host must be a valid DNS name, IPv4 address, or IPv6 address.",
        "Memcached host must not include a port or URL scheme.",
        "Memcached port must be between 1 and 65535.",
        "Memcached timeout must be finite, greater than 0, and at most 86400 seconds.",
        "MongoDB 'auth_source' must be a non-empty string.",
        "MongoDB 'database' name must be a non-empty string.",
        "MongoDB 'database' name contains unsupported characters.",
        "MongoDB 'database' name must be a non-empty string of at most 63 UTF-8 bytes.",
        "MongoDB 'database' name must be at most 63 UTF-8 bytes.",
        "MongoDB 'database' name must be valid UTF-8 and at most 63 bytes.",
        "MongoDB 'password' must be a string or SecretStr.",
        "MongoDB 'password' must be non-empty.",
        "MongoDB 'replica_set_name' must be a non-empty string when set.",
        "MongoDB 'username' must be non-empty.",
        "MongoDB GSSAPI authentication requires a username.",
        "MongoDB MONGODB-AWS username and password must be configured together.",
        "MongoDB MONGODB-X509 authentication does not support a password.",
        "MongoDB URI is malformed.",
        "MongoDB URI must contain valid server endpoint authorities.",
        "MongoDB URI must include at least one server endpoint.",
        "MongoDB URI must not contain authentication, credential, or TLS query options; configure dedicated settings instead.",
        "MongoDB URI must not contain fragments.",
        "MongoDB URI must not contain proxy query options.",
        (
            "MongoDB URI must not contain write-concern query options; "
            "configure w, journal, and w_timeout_ms settings instead."
        ),
        "MongoDB URI must not contain userinfo; configure username/password settings instead.",
        "MongoDB URI must not contain whitespace or control characters.",
        "MongoDB URI must not disable TLS certificate or hostname verification.",
        "MongoDB auth_mechanism is unsupported.",
        "MongoDB capability collection names must be built-in strings.",
        "MongoDB capability collection names must be non-empty.",
        "MongoDB capability collection names must not use '$', NUL, or the reserved 'system.' namespace.",
        "MongoDB external authentication requires auth_source='$external'.",
        "MongoDB mode is unsupported.",
        "MongoDB mutations require an acknowledged write concern (w >= 1).",
        "MongoDB password authentication requires username and password.",
        "MongoDB queue, set, and storage capability domains must use distinct physical collection names.",
        "MongoDB seed endpoints must be a list or tuple of endpoint strings.",
        "MongoDB seed endpoints must be host, host:port, or '[IPv6]:port' values.",
        "MongoDB tls_allow_invalid_certificates must be a boolean.",
        "MongoDB tls_enabled must be a boolean.",
        "tls_allow_invalid_certificates requires an SDK TLS mode.",
        "MongoDB username and password must be configured together.",
        "MongoDB w must be a positive integer or 'majority', not a boolean.",
        "MongoDB w must be a positive integer or 'majority'.",
        "MongoDB w_timeout_ms must be a non-negative integer or None.",
        "OAUTHBEARER is unsupported because this backend does not expose the token-provider object required by the Kafka client.",
        "Pulsar service_url must not contain URL userinfo; configure auth_token separately.",
        "Pulsar subscription_name must use 1-255 ASCII name characters.",
        "tls_trust_certs_file requires a pulsar+ssl:// service_url.",
        "tls_validate_hostname applies only to pulsar+ssl:// and must remain true for plaintext.",
        "verify_certs=False is invalid when every Elasticsearch host uses http://.",
        "RabbitMQ CLUSTER mode requires 'cluster_nodes' to be set (a non-empty list of host:port). Without it the client connects to a single host:port, losing cluster topology.",
        (
            "RabbitMQ cluster_nodes require mode='cluster' or "
            "mode='mirrored_queues'. STANDALONE mode connects to a single "
            "host:port and would silently ignore the configured nodes, so they "
            "are rejected rather than ignored — remove cluster_nodes or switch "
            "the mode."
        ),
        "RabbitMQ IPv6 cluster nodes with a port must use '[IPv6]:port'.",
        "RabbitMQ HA settings require mode='mirrored_queues'.",
        "RabbitMQ MIRRORED_QUEUES mode requires 'ha_mode' to be set (one of: all, exactly, nodes). Without it the connect path silently skips HA policy setup — the queue is non-mirrored despite the mode name.",
        "RabbitMQ TLS client authentication requires both certificate and key files.",
        "RabbitMQ TLS requires CERT_REQUIRED certificate and hostname verification.",
        "RabbitMQ TLS setting 'ssl_cafile' cannot be blank.",
        "RabbitMQ TLS setting 'ssl_certfile' cannot be blank.",
        "RabbitMQ TLS setting 'ssl_keyfile' cannot be blank.",
        "RabbitMQ TLS setting 'ssl_cafile' requires ssl_enabled=True.",
        "RabbitMQ TLS setting 'ssl_certfile' requires ssl_enabled=True.",
        "RabbitMQ TLS setting 'ssl_keyfile' requires ssl_enabled=True.",
        "RabbitMQ URL must include a host.",
        "RabbitMQ URL must contain a valid DNS or IP host.",
        "RabbitMQ URL must not contain a query or fragment.",
        "RabbitMQ URL port must be between 1 and 65535.",
        "RabbitMQ URL userinfo is not allowed; use explicit credential settings.",
        "RabbitMQ URL virtual host contains an invalid percent escape.",
        "RabbitMQ cluster node has an invalid bracketed IPv6 host.",
        "RabbitMQ cluster node must use '[IPv6]:port' syntax.",
        "RabbitMQ cluster node port cannot be empty.",
        "RabbitMQ cluster node port must be an integer.",
        "RabbitMQ cluster node port must be between 1 and 65535.",
        "RabbitMQ cluster nodes must be non-empty host or host:port values.",
        "RabbitMQ cluster nodes must be a list or tuple of host:port values.",
        "RabbitMQ cluster nodes must be valid host or host:port values.",
        "RabbitMQ connections outside loopback require verified TLS.",
        "RabbitMQ host must be a non-empty hostname or IP address.",
        "RabbitMQ host must be a valid DNS name, IPv4 address, or IPv6 address.",
        "RabbitMQ does not implement byte-based prefetch; prefetch_size must be 0. A nonzero value is rejected by the broker and closes the channel at connect.",
        "RabbitMQ password must be explicitly set and cannot be blank.",
        "RabbitMQ port must be between 1 and 65535.",
        "RabbitMQ ssl_enabled must be a boolean.",
        "RabbitMQ username must be explicitly set and cannot be blank.",
        "RabbitMQ virtual_host must be a non-empty value without whitespace or controls.",
        "RabbitMQ's guest user is restricted to loopback endpoints.",
        "Redis Cluster supports only database 0; use namespace for isolation.",
        "Redis TLS certificate settings require ssl_enabled=True.",
        "Redis TLS client authentication requires both certificate and key files.",
        "Redis TLS setting 'ssl_cafile' cannot be blank.",
        "Redis TLS setting 'ssl_certfile' cannot be blank.",
        "Redis TLS setting 'ssl_keyfile' cannot be blank.",
        "Redis 'password' must be non-empty.",
        "Redis 'sentinel_password' must be non-empty.",
        "Redis 'sentinel_username' must be non-empty.",
        "Redis 'username' must be non-empty.",
        "Redis authentication outside a direct literal-loopback standalone connection requires ssl_check_hostname=True.",
        "Redis authentication outside a direct literal-loopback standalone connection requires ssl_enabled=True.",
        "Redis cluster_startup_nodes require mode='cluster'.",
        "Redis setting 'cluster_max_redirects' requires mode='cluster'.",
        "Redis setting 'cluster_skip_full_coverage_check' requires mode='cluster'.",
        "Redis setting 'min_other_sentinels' requires mode='sentinel'.",
        "Redis setting 'sentinel_master_name' requires mode='sentinel'.",
        "Redis setting 'sentinel_password' requires mode='sentinel'.",
        "Redis setting 'sentinel_retry_on_timeout' requires mode='sentinel'.",
        "Redis setting 'sentinel_username' requires mode='sentinel'.",
        "Redis replica routing is unsupported; read_from_replicas must be false.",
        "Redis replica routing is unsupported; replicas must remain empty.",
        "Redis sentinels require mode='sentinel'.",
        "Redis setting 'masters' is unsupported; use cluster_startup_nodes.",
        "Redis setting 'cluster_startup_nodes' contains an invalid address.",
        "Redis setting 'host' contains an invalid address.",
        "Redis setting 'port' contains an invalid address.",
        "Redis setting 'replicas' contains an invalid address.",
        "Redis setting 'sentinels' contains an invalid address.",
        "Redis setting 'transport_endpoint' contains an invalid address.",
        "Redis setting 'cluster_startup_nodes' must be a JSON endpoint list.",
        "Redis setting 'replicas' must be a JSON endpoint list.",
        "Redis setting 'sentinels' must be a JSON endpoint list.",
        "Redis setting 'cluster_startup_nodes' must be a list of endpoints.",
        "Redis setting 'replicas' must be a list of endpoints.",
        "Redis setting 'sentinels' must be a list of endpoints.",
        "Remote Memcached uses an unauthenticated plaintext protocol. Set allow_remote_plaintext=True only for an explicitly trusted private network.",
        "RocketMQ 'consumer_group' must be non-empty.",
        "RocketMQ topic_prefix must use 1-127 ASCII topic characters.",
        "access_key must be a string when explicitly configured.",
        "access_key must be non-empty when explicitly configured.",
        "secret_key must be a string when explicitly configured.",
        "secret_key must be non-empty when explicitly configured.",
        "SASL credentials require SASL_SSL; SASL_PLAINTEXT transmits them without TLS.",
        "STANDALONE mode requires at least one 'hosts' entry (e.g. http://host:9200 or https://host:9200). Got hosts=[]. CLOUD mode uses 'cloud_id' and does not require hosts.",
        "Selected backend type is not a registered backend type.",
        "Unsupported Memcached mode.",
        "Unsupported RocketMQ mode.",
        "access_key is required when secret_key is configured.",
        "allow_flush_all must be a boolean.",
        "allow_insecure_connection must be a boolean.",
        "allow_remote_plaintext must be a boolean.",
        "auth_token must be a string when explicitly configured.",
        "auth_token must be non-empty when explicitly configured.",
        "backpressure_pause_at must be >= 0.",
        "backpressure_resume_at must be <= backpressure_pause_at (otherwise the resume condition can never be reached once paused).",
        "backpressure_resume_at must be >= 0.",
        "each hosts entry must be a non-empty http:// or https:// endpoint.",
        "each hosts entry must be an http:// or https:// endpoint without userinfo, query, or fragment.",
        "each hosts entry must contain a valid network authority.",
        "hosts entries must not contain whitespace or control characters.",
        "min_insync_replicas cannot exceed replication_factor.",
        "num_partitions and max_priority_partitions must match because Kafka priority values map directly to physical partitions.",
        "queue_index, set_index, and storage_index must be pairwise distinct so a capability clear cannot delete another capability's data.",
        "Elasticsearch index names must start with a lowercase letter or digit and contain only lowercase letters, digits, dots, underscores, or hyphens.",
        "DynamoDB table_name must be 3-255 letters, digits, dots, hyphens, or underscores.",
        "sasl_mechanism must be supported by this Kafka backend.",
        "secret_key is required when access_key is configured.",
        "security_protocol must be a supported Kafka protocol.",
        "service_url must be a string.",
        "service_url must contain one or more non-empty Pulsar endpoints.",
        "service_url must start with 'pulsar://' or 'pulsar+ssl://'.",
        "tls_allow_invalid_certificates=True is not permitted for remote or production-tier MongoDB connections.",
        "tls_enabled must be a boolean.",
        "tls_trust_certs_file must be a non-empty path when configured.",
        "tls_validate_hostname must be a boolean.",
        "uri must start with 'mongodb://' or 'mongodb+srv://'.",
        "url must be a valid 'amqp://' or 'amqps://' connection URL.",
        "url must use an ASCII AMQP authority without whitespace or controls.",
        "verify_certs must be enabled for authenticated standalone connections.",
        "AWS credential policy flag must be a boolean.",
        "Bundled scalar setting has an invalid value.",
        "Settings contain an invalid configuration value.",
        "Settings source contains an invalid configuration value.",
        "AWS endpoint policy flags must be booleans.",
        "Elasticsearch mode is unsupported.",
        "Kafka mode is unsupported.",
        "RabbitMQ cluster nodes must be a list of host or host:port values.",
        "RabbitMQ mode is unsupported.",
        "Redis db must be an integer.",
        "Redis mode is unsupported.",
        "Redis read_from_replicas must be a boolean.",
        "Redis sentinel_master_name must be a string.",
        "Redis ssl_check_hostname must be a boolean.",
        "Redis ssl_enabled must be a boolean.",
        "api_key must be a string when explicitly configured.",
        "backpressure_pause_at must be an integer or None.",
        "backpressure_resume_at must be an integer or None.",
        "cloud_id must be a string when explicitly configured.",
        "hosts must be a list of endpoint strings.",
        "max_pool_size must be a positive integer.",
        "min_pool_size must be a non-negative integer.",
        "password must be a string when explicitly configured.",
        "username must be a string when explicitly configured.",
        "verify_certs must be a boolean.",
    }
    | _AWS_SAFE_CONFIGURATION_MESSAGES
)
# These fixed diagnostics are package-authored text.  Trusting them by exact
# value keeps their documentation URLs intact through ConfigurationError's
# heuristic message redaction, so the allowlist check below can still
# recognise them at the settings boundary.
_register_trusted_static_messages(_SAFE_SETTINGS_CONFIGURATION_MESSAGES)
# R141-F15: the Redis address validator appends an ``enumerate()`` position
# (`` at index {n}``) to its otherwise-static message, so those variants
# cannot be enumerated exactly. They are matched with anchored patterns whose
# only non-static parts are the validator's hardcoded field names and a bare
# non-negative decimal index — never caller input — so a match carries the
# same safety guarantee as exact membership above; every other message still
# collapses to the generic placeholder.
_SAFE_SETTINGS_CONFIGURATION_MESSAGE_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(
        r"Redis setting "
        r"'(?:cluster_startup_nodes|replicas|sentinels)' "
        r"contains an invalid address at index (?:0|[1-9][0-9]*)\."
    ),
)


def _settings_message_is_safe(message: object) -> bool:
    """Return whether a validator message may cross the redaction boundary."""
    if type(message) is not str:
        return False
    if message in _SAFE_SETTINGS_CONFIGURATION_MESSAGES:
        return True
    return any(
        pattern.fullmatch(message)
        for pattern in _SAFE_SETTINGS_CONFIGURATION_MESSAGE_PATTERNS
    )


_TRUSTED_SETTINGS_CLASSES: frozenset[tuple[str, str]] = frozenset(
    {
        ("scrapy_extension.settings.base", "Settings"),
        ("scrapy_extension.settings.dynamodb", "DynamoDBSettings"),
        ("scrapy_extension.settings.elasticsearch", "ElasticSearchSettings"),
        ("scrapy_extension.settings.kafka", "KafkaSettings"),
        ("scrapy_extension.settings.memcached", "MemcachedSettings"),
        ("scrapy_extension.settings.mongodb", "MongoDBSettings"),
        ("scrapy_extension.settings.pulsar", "PulsarSettings"),
        ("scrapy_extension.settings.rabbitmq", "RabbitMQSettings"),
        ("scrapy_extension.settings.redis", "RedisSettings"),
        ("scrapy_extension.settings.rocketmq", "RocketMQSettings"),
        ("scrapy_extension.settings.sqs", "SqsSettings"),
    }
)


def _safe_location(value: object, field_names: frozenset[str]) -> tuple[str | int, ...]:
    """Keep a verified top-level field location without retaining raw keys.

    Pydantic locations are trusted only as exact built-in containers holding
    exact built-in ``str``/``int`` path components.  Subclasses can override
    protocol methods (``__hash__``/``__eq__``/``__repr__``); probing them from
    the redaction rebuild would execute untrusted code or leak diagnostics.
    """
    if type(value) not in (list, tuple) or not value:
        return ("configuration",)
    container = cast("list[object] | tuple[object, ...]", value)
    first = container[0]
    if type(first) is not str or first not in field_names:
        return ("configuration",)
    location: list[str | int] = [first]
    for part in container[1:]:
        location.append(part if type(part) is int else "value")
    return tuple(location)


def _redacted_validation_error(
    error: ValidationError, field_names: frozenset[str]
) -> ValidationError:
    """Rebuild a typed Pydantic error without input or validator diagnostics."""
    safe_lines: list[InitErrorDetails] = []
    if type(error) is ValidationError:
        try:
            details = error.errors()
            for detail in details:
                location = detail.get("loc") if type(detail) is dict else None
                safe_lines.append(
                    {
                        "type": "value_error",
                        "loc": _safe_location(location, field_names),
                        "input": None,
                        "ctx": {"error": ValueError("Invalid configuration value.")},
                    }
                )
        except Exception:  # noqa: BLE001 - malformed core error metadata fails closed
            safe_lines.clear()
    if not safe_lines:
        safe_lines.append(
            {
                "type": "value_error",
                "loc": ("configuration",),
                "input": None,
                "ctx": {"error": ValueError("Invalid configuration value.")},
            }
        )
    return ValidationError.from_exception_data("Settings", safe_lines)


def _trusted_settings_fields(
    settings_type: type[BaseSettings],
) -> Mapping[str, Any] | None:
    """Return model fields only for the extension's exact bundled models."""
    try:
        module_name = settings_type.__module__
        qualified_name = settings_type.__qualname__
        if (
            type(module_name) is not str
            or type(qualified_name) is not str
            or (module_name, qualified_name) not in _TRUSTED_SETTINGS_CLASSES
        ):
            return None
        module = import_module(module_name)
        if getattr(module, qualified_name, None) is not settings_type:
            return None
        fields = settings_type.model_fields
    except Exception:  # noqa: BLE001 - third-party metadata is not trusted
        return None
    return fields if type(fields) is dict else None


def _trusted_settings_field_names(instance: BaseSettings) -> frozenset[str]:
    """Return field names only for the extension's exact bundled models."""
    fields = _trusted_settings_fields(type(instance))
    if fields is None:
        return frozenset()
    return frozenset(name for name in fields if type(name) is str)


def _secret_annotation_kind(
    annotation: object,
) -> tuple[type[SecretStr] | type[SecretBytes], bool] | None:
    """Identify exact secret and optional-secret annotations, including Annotated."""
    while get_origin(annotation) is Annotated:
        annotation = get_args(annotation)[0]
    if annotation is SecretStr:
        return SecretStr, False
    if annotation is SecretBytes:
        return SecretBytes, False
    args = get_args(annotation)
    if len(args) != 2 or not any(arg is type(None) for arg in args):
        return None
    inner = args[0] if args[1] is type(None) else args[1]
    while get_origin(inner) is Annotated:
        inner = get_args(inner)[0]
    if inner is SecretStr:
        return SecretStr, True
    if inner is SecretBytes:
        return SecretBytes, True
    return None


def _scalar_annotation_kind(annotation: object) -> tuple[type[object], bool] | None:
    """Identify exact scalar and optional-scalar annotations, including Annotated."""
    while get_origin(annotation) is Annotated:
        annotation = get_args(annotation)[0]
    if annotation is bool or annotation is int or annotation is float:
        return annotation, False
    args = get_args(annotation)
    if len(args) != 2 or not any(arg is type(None) for arg in args):
        return None
    inner = args[0] if args[1] is type(None) else args[1]
    while get_origin(inner) is Annotated:
        inner = get_args(inner)[0]
    if inner is bool or inner is int or inner is float:
        return inner, True
    return None


def _canonical_unsigned_decimal(value: str) -> bool:
    """Return whether text is canonical, unsigned ASCII base-10 notation."""
    return value == "0" or (
        bool(value) and "1" <= value[0] <= "9" and value.isascii() and value.isdecimal()
    )


def _canonical_negative_decimal(value: str) -> bool:
    """Return whether text is canonical negative ASCII base-10 notation."""
    return (
        value.startswith("-")
        and _canonical_unsigned_decimal(value[1:])
        and value[1] != "0"
    )


def _canonical_float_text(value: str) -> bool:
    """Return whether text is unambiguous finite unsigned decimal notation."""
    integer, separator, fraction = value.partition(".")
    return _canonical_unsigned_decimal(integer) and (
        not separator
        or (bool(fraction) and fraction.isascii() and fraction.isdecimal())
    )


_NEGATIVE_TEXT_FIELDS: frozenset[tuple[str, str, str]] = frozenset(
    {
        (
            "scrapy_extension.settings.base",
            "Settings",
            "queue_delay_max_held",
        )
    }
)


def _raise_invalid_bundled_scalar(
    settings_type: type[BaseSettings],
    field_name: str,
    scalar_type: type[object],
    *,
    field_scoped: bool = False,
) -> NoReturn:
    """Raise the established typed, redacted error for one invalid scalar."""
    if (
        settings_type.__module__ == "scrapy_extension.settings.memcached"
        and settings_type.__qualname__ == "MemcachedSettings"
        and field_name in {"connect_timeout", "socket_timeout"}
    ):
        raise ConfigurationError(
            "Memcached timeout must be finite, greater than 0, and at most 86400 seconds.",
            setting_name=field_name,
        )
    if scalar_type is float or (
        scalar_type is int
        and settings_type.__module__ == "scrapy_extension.settings.base"
        and settings_type.__qualname__ == "Settings"
    ):
        if field_scoped:
            raise ValidationError.from_exception_data(
                "Settings",
                [
                    {
                        "type": "value_error",
                        "loc": (field_name,),
                        "input": None,
                        "ctx": {
                            "error": ValueError(
                                "Bundled numeric setting has an invalid value."
                            )
                        },
                    }
                ],
            )
        raise ValueError("Bundled numeric setting has an invalid value.")
    raise ConfigurationError(
        "Bundled scalar setting has an invalid value.",
        setting_name=field_name,
    )


def _normalize_bundled_environment_scalar(
    settings_type: type[BaseSettings],
    field_name: str,
    annotation: object,
    value: object,
) -> object:
    """Normalize canonical text supplied by an environment settings source."""
    scalar = _scalar_annotation_kind(annotation)
    if scalar is None:
        return value
    scalar_type, optional = scalar
    if value is None and optional:
        return None
    if type(value) is not str:
        _raise_invalid_bundled_scalar(settings_type, field_name, scalar_type)
    text = value
    if scalar_type is bool:
        normalized = text.lower()
        if normalized in {"true", "1"}:
            return True
        if normalized in {"false", "0"}:
            return False
    elif scalar_type is int:
        negative_allowed = (
            settings_type.__module__,
            settings_type.__qualname__,
            field_name,
        ) in _NEGATIVE_TEXT_FIELDS
        if _canonical_unsigned_decimal(text) or (
            negative_allowed and _canonical_negative_decimal(text)
        ):
            try:
                return int(text, 10)
            except ValueError:
                pass
    elif scalar_type is float and _canonical_float_text(text):
        normalized_float = float(text)
        if math.isfinite(normalized_float):
            return normalized_float
    _raise_invalid_bundled_scalar(settings_type, field_name, scalar_type)


def _enforce_bundled_programmatic_scalar(
    settings_type: type[BaseSettings],
    field_name: str,
    annotation: object,
    value: object,
) -> object:
    """Require exact programmatic scalar types after settings sources merge."""
    scalar = _scalar_annotation_kind(annotation)
    if scalar is None:
        return value
    scalar_type, optional = scalar
    if value is None and optional:
        return None
    if scalar_type is bool and type(value) is bool:
        return value
    if scalar_type is int and type(value) is int:
        return value
    if scalar_type is float and type(value) in (int, float):
        try:
            normalized_float = float(cast("int | float", value))
        except (OverflowError, TypeError, ValueError):
            normalized_float = math.inf
        if math.isfinite(normalized_float):
            return normalized_float
    _raise_invalid_bundled_scalar(
        settings_type, field_name, scalar_type, field_scoped=True
    )


class _CanonicalScalarEnvironmentSource(PydanticBaseSettingsSource):
    """Normalize only text originating from environment-style sources."""

    def __init__(
        self,
        settings_cls: type[BaseSettings],
        source: PydanticBaseSettingsSource,
    ) -> None:
        super().__init__(settings_cls)
        self._source = source

    def get_field_value(self, field: Any, field_name: str) -> tuple[Any, str, bool]:
        """Delegate field lookup to the wrapped source."""
        return self._source.get_field_value(field, field_name)

    def __call__(self) -> dict[str, Any]:
        """Return source values with canonical bundled scalar text normalized."""
        _sync_wrapped_source_state(
            self._source, self.current_state, self.settings_sources_data
        )
        values = _call_wrapped_source_skipping_shadowed(
            self._source, self.current_state
        )
        fields = _trusted_settings_fields(self.settings_cls)
        if fields is None or not issubclass(type(values), Mapping):
            return values
        normalized = dict(cast("Mapping[str, Any]", values))
        for field_name, field in fields.items():
            if (
                type(field_name) is str
                and field_name in normalized
                and field_name not in self.current_state
            ):
                try:
                    normalized[field_name] = _normalize_bundled_environment_scalar(
                        self.settings_cls,
                        field_name,
                        getattr(field, "annotation", None),
                        normalized[field_name],
                    )
                except ValueError:
                    # Float and base-Settings integer grammar failures surface
                    # through Pydantic as field-level ValidationErrors for direct
                    # construction, but a source-raised ValueError would lose its
                    # field attribution in model_validate/__init__. Convert it to
                    # the typed settings error so setting_name stays actionable.
                    raise ConfigurationError(
                        "Bundled scalar setting has an invalid value.",
                        setting_name=field_name,
                    ) from None
        return normalized


def _call_wrapped_source_skipping_shadowed(
    source: PydanticBaseSettingsSource,
    current_state: Mapping[str, Any],
) -> dict[str, Any]:
    """Read a source without parsing fields already supplied by higher sources.

    pydantic-settings merges sources after calling each one, so a malformed
    lower-priority complex value raises while that source is read even when a
    higher-priority source has already provided the field. Skipping the field
    lookup/preparation for shadowed keys keeps source precedence uniform for
    JSON-decoded complex fields as well as scalar text. The built-in
    environment-style sources are ordinary objects; any delegate that refuses
    temporary instance method wrappers falls back to an unmodified call.
    """
    shadowed = frozenset(current_state)
    if not shadowed:
        return source()
    state = getattr(source, "__dict__", None)
    original_get = getattr(source, "get_field_value", None)
    original_prepare = getattr(source, "prepare_field_value", None)
    if (
        type(state) is not dict
        or not callable(original_get)
        or not callable(original_prepare)
    ):
        return source()

    def _get_field_value(field: Any, field_name: str) -> tuple[Any, str, bool]:
        if field_name in shadowed:
            return None, field_name, False
        return original_get(field, field_name)

    def _prepare_field_value(
        field_name: str,
        field: Any,
        value: Any,
        value_is_complex: bool,
    ) -> Any:
        if field_name in shadowed:
            return None
        return original_prepare(field_name, field, value, value_is_complex)

    previous = {
        name: state[name]
        for name in ("get_field_value", "prepare_field_value")
        if name in state
    }
    try:
        state["get_field_value"] = _get_field_value
        state["prepare_field_value"] = _prepare_field_value
        return source()
    finally:
        for name in ("get_field_value", "prepare_field_value"):
            if name in previous:
                state[name] = previous[name]
            else:
                state.pop(name, None)


def _sync_wrapped_source_state(
    source: PydanticBaseSettingsSource,
    current_state: dict[str, Any],
    settings_sources_data: Any,
) -> None:
    """Forward delegation state into the wrapped pydantic-settings source.

    This is the single façade over the pydantic-settings private delegation
    surface (``_set_current_state`` / ``_set_settings_sources_data``); the
    package pins the dependency tightly and pins the surface with an import
    smoke test, so an upstream rename fails here with a named contract
    violation instead of an opaque ``AttributeError`` deep inside ``__call__``.
    """
    for attribute, value in (
        ("_set_current_state", current_state),
        ("_set_settings_sources_data", settings_sources_data),
    ):
        setter = getattr(source, attribute, None)
        if not callable(setter):
            raise RuntimeError(
                "pydantic-settings no longer provides the private delegation "
                f"method {attribute!r} on {type(source).__name__!r}; the "
                "pydantic-settings pin must be updated together with "
                "_sync_wrapped_source_state in settings/_redacted.py."
            )
        setter(value)


def _sanitize_settings_failure(
    cls: type[BaseSettings],
    *,
    validation_error: ValidationError | None,
    source_error: SettingsError | None,
    configuration_error: ConfigurationError | None,
    unexpected_failure: bool,
) -> ValidationError | ConfigurationError:
    """Build the redacted replacement for one failed settings validation."""
    fields = _trusted_settings_fields(cls)
    field_names = (
        frozenset(name for name in fields if type(name) is str)
        if fields is not None
        else frozenset()
    )
    if validation_error is not None:
        return _redacted_validation_error(validation_error, field_names)
    if source_error is not None:
        return ConfigurationError(
            "Settings source contains an invalid configuration value.",
            setting_name="settings",
        )
    if configuration_error is not None:
        if type(configuration_error) is ConfigurationError:
            original_message = (
                configuration_error.args[0] if configuration_error.args else None
            )
            sanitized_error = sanitize_configuration_error(
                configuration_error,
                field_names | _SAFE_SETTINGS_ERROR_NAMES,
                message=(
                    original_message
                    if (
                        field_names
                        and type(original_message) is str
                        and _settings_message_is_safe(original_message)
                    )
                    else "Settings contain an invalid configuration value."
                ),
                fallback_setting_name="settings",
            )
            del original_message
            return sanitized_error
        return ConfigurationError(
            "Settings contain an invalid configuration value.",
            setting_name="settings",
        )
    assert unexpected_failure
    return ConfigurationError(
        "Settings contain an invalid configuration value.",
        setting_name="settings",
    )


def _from_attributes_enabled(
    settings_type: type[BaseSettings],
    from_attributes: bool | None,
) -> bool:
    """Return whether ``model_validate`` will read attributes from its input."""
    if from_attributes is True:
        return True
    if from_attributes is not None:
        return False
    config = getattr(settings_type, "model_config", None)
    return type(config) is dict and config.get("from_attributes") is True


def _enforce_bundled_attribute_scalars(
    settings_type: type[BaseSettings],
    fields: Mapping[str, Any],
    source: object,
) -> None:
    """Apply the programmatic scalar grammar to ``from_attributes`` inputs.

    Pydantic invokes a before model validator with the source object (not a
    mapping) for ``from_attributes=True``, which bypasses the mapping branch
    of :meth:`RedactedBaseSettings._enforce_bundled_scalar_grammar`.  Reading
    only the trusted scalar fields preserves the same exact-type contract.
    """
    if issubclass(type(source), Mapping):
        return
    for field_name, field in fields.items():
        if type(field_name) is not str:
            continue
        annotation = getattr(field, "annotation", None)
        if _scalar_annotation_kind(annotation) is None:
            continue
        try:
            value = getattr(source, field_name)
        except AttributeError:
            continue
        _enforce_bundled_programmatic_scalar(
            settings_type, field_name, annotation, value
        )


class RedactedBaseSettings(BaseSettings):
    """Base settings that retain typed errors without retaining raw input.

    ``hide_input_in_errors`` only affects Pydantic's human-readable rendering;
    its ``errors()`` and ``json()`` APIs otherwise retain the original input.
    This boundary rebuilds any Pydantic validation failure with verified field
    locations and ``input=None`` after the original handler exits.
    """

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        """Normalize canonical scalar text only in environment-style sources."""
        if _trusted_settings_fields(settings_cls) is None:
            return init_settings, env_settings, dotenv_settings, file_secret_settings
        return (
            init_settings,
            _CanonicalScalarEnvironmentSource(settings_cls, env_settings),
            _CanonicalScalarEnvironmentSource(settings_cls, dotenv_settings),
            _CanonicalScalarEnvironmentSource(settings_cls, file_secret_settings),
        )

    @model_validator(mode="before")
    @classmethod
    def _enforce_bundled_scalar_grammar(cls, values: object) -> object:
        """Require exact programmatic scalars after settings sources merge."""
        fields = _trusted_settings_fields(cls)
        if fields is None or not issubclass(type(values), Mapping):
            return values
        normalized = dict(cast("Mapping[str, Any]", values))
        for field_name, field in fields.items():
            if type(field_name) is str and field_name in normalized:
                normalized[field_name] = _enforce_bundled_programmatic_scalar(
                    cls,
                    field_name,
                    getattr(field, "annotation", None),
                    normalized[field_name],
                )
        return normalized

    @classmethod
    def model_validate(
        cls,
        obj: Any,
        *,
        strict: bool | None = None,
        extra: ExtraValues | None = None,
        from_attributes: bool | None = None,
        context: Any | None = None,
        by_alias: bool | None = None,
        by_name: bool | None = None,
    ) -> Self:
        """Validate without retaining rejected input in the public error graph."""
        validation_error: ValidationError | None = None
        source_error: SettingsError | None = None
        configuration_error: ConfigurationError | None = None
        unexpected_failure = False
        try:
            fields = _trusted_settings_fields(cls)
            if fields is not None and _from_attributes_enabled(cls, from_attributes):
                _enforce_bundled_attribute_scalars(cls, fields, obj)
            validated: Self = super().model_validate(
                obj,
                strict=strict,
                extra=extra,
                from_attributes=from_attributes,
                context=context,
                by_alias=by_alias,
                by_name=by_name,
            )
            return validated
        except ValidationError as error:
            if type(error) is ValidationError:
                validation_error = error
            else:
                # A validator/source can raise a ValidationError subclass whose
                # attribute access is hostile; only the exact core type is safe
                # to inspect while rebuilding a redacted error.
                unexpected_failure = True
        except SettingsError as error:
            source_error = error
        except ConfigurationError as error:
            configuration_error = error
        except Exception:  # noqa: BLE001 - settings inputs are untrusted
            unexpected_failure = True
        except BaseException:
            del obj
            del context
            raise

        sanitized_error = _sanitize_settings_failure(
            cls,
            validation_error=validation_error,
            source_error=source_error,
            configuration_error=configuration_error,
            unexpected_failure=unexpected_failure,
        )

        # Never mutate caller-owned input to achieve redaction. Releasing these
        # references and the caught error is sufficient because the replacement
        # is raised only after the original exception handler has unwound.
        del obj
        del context
        del validation_error
        del source_error
        del configuration_error
        raise sanitized_error

    @classmethod
    def model_validate_json(
        cls,
        json_data: str | bytes | bytearray,
        *,
        strict: bool | None = None,
        extra: ExtraValues | None = None,
        context: Any | None = None,
        by_alias: bool | None = None,
        by_name: bool | None = None,
    ) -> Self:
        """Validate JSON without retaining rejected input in the error graph.

        Pydantic raises JSON syntax and non-object errors before the
        pydantic-settings ``__init__`` boundary runs, so those failures would
        otherwise retain the raw JSON document in ``errors()``/``json()`` and
        in this frame.  Rebuild them like :meth:`model_validate`.
        """
        validation_error: ValidationError | None = None
        source_error: SettingsError | None = None
        configuration_error: ConfigurationError | None = None
        unexpected_failure = False
        try:
            validated: Self = super().model_validate_json(
                json_data,
                strict=strict,
                extra=extra,
                context=context,
                by_alias=by_alias,
                by_name=by_name,
            )
            return validated
        except ValidationError as error:
            if type(error) is ValidationError:
                validation_error = error
            else:
                unexpected_failure = True
        except SettingsError as error:
            source_error = error
        except ConfigurationError as error:
            configuration_error = error
        except Exception:  # noqa: BLE001 - settings inputs are untrusted
            unexpected_failure = True
        except BaseException:
            del json_data
            del context
            raise

        sanitized_error = _sanitize_settings_failure(
            cls,
            validation_error=validation_error,
            source_error=source_error,
            configuration_error=configuration_error,
            unexpected_failure=unexpected_failure,
        )
        del json_data
        del context
        del validation_error
        del source_error
        del configuration_error
        raise sanitized_error

    @classmethod
    def model_validate_strings(
        cls,
        obj: Any,
        *,
        strict: bool | None = None,
        extra: ExtraValues | None = None,
        context: Any | None = None,
        by_alias: bool | None = None,
        by_name: bool | None = None,
    ) -> Self:
        """Validate string data without retaining rejected input in the error graph."""
        validation_error: ValidationError | None = None
        source_error: SettingsError | None = None
        configuration_error: ConfigurationError | None = None
        unexpected_failure = False
        try:
            validated: Self = super().model_validate_strings(
                obj,
                strict=strict,
                extra=extra,
                context=context,
                by_alias=by_alias,
                by_name=by_name,
            )
            return validated
        except ValidationError as error:
            if type(error) is ValidationError:
                validation_error = error
            else:
                unexpected_failure = True
        except SettingsError as error:
            source_error = error
        except ConfigurationError as error:
            configuration_error = error
        except Exception:  # noqa: BLE001 - settings inputs are untrusted
            unexpected_failure = True
        except BaseException:
            del obj
            del context
            raise

        sanitized_error = _sanitize_settings_failure(
            cls,
            validation_error=validation_error,
            source_error=source_error,
            configuration_error=configuration_error,
            unexpected_failure=unexpected_failure,
        )
        del obj
        del context
        del validation_error
        del source_error
        del configuration_error
        raise sanitized_error

    def __setattr__(self, name: str, value: Any) -> None:
        """Wrap exact secret fields before publishing an assigned value."""
        try:
            fields = type(self).model_fields
            field = fields.get(name) if issubclass(type(fields), Mapping) else None
            secret = _secret_annotation_kind(
                getattr(field, "annotation", None) if field is not None else None
            )
        except Exception:  # noqa: BLE001 - custom model metadata is not trusted
            secret = None
        if secret is None:
            super().__setattr__(name, value)
            return

        secret_type, optional = secret
        replacement: SecretStr | SecretBytes | None
        if value is None and optional:
            replacement = None
        elif secret_type is SecretStr and type(value) is str:
            replacement = SecretStr(value)
        elif secret_type is SecretBytes and type(value) is bytes:
            replacement = SecretBytes(value)
        elif type(value) is secret_type:
            replacement = value
        else:
            del value
            del self
            raise TypeError(
                "Secret setting assignment requires the matching plaintext or "
                "secret-wrapper type."
            )

        # If BaseModel's ordinary assignment machinery ever fails, its traceback
        # can retain only a redacted wrapper (or None), never the plaintext input.
        del value
        super().__setattr__(name, replacement)

    def __init__(self, **values: Any) -> None:
        validation_error: ValidationError | None = None
        source_error: SettingsError | None = None
        configuration_error: ConfigurationError | None = None
        unexpected_failure = False
        try:
            super().__init__(**values)
        except ValidationError as error:
            if type(error) is ValidationError:
                validation_error = error
            else:
                # See model_validate: do not introspect a hostile ValidationError
                # subclass raised by a settings source or validator.
                unexpected_failure = True
        except SettingsError as error:
            source_error = error
        except ConfigurationError as error:
            configuration_error = error
        except Exception:  # noqa: BLE001 - settings inputs and sources are untrusted
            unexpected_failure = True
        except BaseException:
            del values
            del self
            raise
        if source_error is not None:
            # The exception traceback retains this frame. Drop raw input and the
            # source error before raising so frame-local introspection cannot reach
            # Pydantic's JSON decoder diagnostics.
            del values
            del source_error
            del self
            raise ConfigurationError(
                "Settings source contains an invalid configuration value.",
                setting_name="settings",
            )
        if validation_error is not None:
            field_names = _trusted_settings_field_names(self)
            redacted_error = _redacted_validation_error(validation_error, field_names)
            # As above, the new exception carries this frame in its traceback. Its
            # temporary source data must not remain available through ``f_locals``.
            del values
            del validation_error
            del self
            raise redacted_error
        if configuration_error is not None:
            if type(configuration_error) is ConfigurationError:
                field_names = _trusted_settings_field_names(self)
                original_message = (
                    configuration_error.args[0] if configuration_error.args else None
                )
                sanitized_error = sanitize_configuration_error(
                    configuration_error,
                    field_names | _SAFE_SETTINGS_ERROR_NAMES,
                    message=(
                        original_message
                        if (
                            field_names
                            and type(original_message) is str
                            and _settings_message_is_safe(original_message)
                        )
                        else "Settings contain an invalid configuration value."
                    ),
                    fallback_setting_name="settings",
                )
                del original_message
            else:
                sanitized_error = ConfigurationError(
                    "Settings contain an invalid configuration value.",
                    setting_name="settings",
                )
            # Validator-raised ConfigurationError instances carry their original
            # input frames.  Rebuild a static error outside the handler and remove
            # the original input/model references from this new traceback frame.
            del values
            del configuration_error
            del self
            raise sanitized_error
        if unexpected_failure:
            del values
            del self
            raise ConfigurationError(
                "Settings contain an invalid configuration value.",
                setting_name="settings",
            )
