"""Round-8 hardening tests for backend settings models and validators."""

from __future__ import annotations

import traceback
from typing import Any

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from pydantic import ValidationError

from scrapy_extension.exceptions import ConfigurationError
from scrapy_extension.settings import (
    DynamoDBSettings,
    ElasticSearchSettings,
    KafkaMode,
    KafkaSettings,
    MongoDBMode,
    MongoDBSettings,
    RabbitMQSettings,
    SqsSettings,
)
from scrapy_extension.settings.kafka import validate_kafka_confluent_client_contract
from scrapy_extension.settings.mongodb import (
    is_mongodb_direct_loopback_uri,
    validate_mongodb_seed_endpoints,
    validate_mongodb_transport_security,
    validate_mongodb_uri,
)


def _hyp(max_examples: int) -> settings:
    return settings(
        max_examples=max_examples,
        derandomize=True,
        deadline=None,
        suppress_health_check=[HealthCheck.too_slow],
    )


def _assert_marker_absent(error: BaseException, marker: str) -> None:
    rendered = "".join(traceback.format_exception(error))
    assert marker not in str(error)
    assert marker not in repr(error.__dict__)
    assert marker not in rendered
    assert getattr(error, "setting_value", None) is None
    assert error.__cause__ is None
    assert error.__context__ is None


# ---------------------------------------------------------------------------
# MongoDB: URI parser/driver agreement and transport helper parity
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "uri",
    [
        "mongodb://localhost:27017/?a=1&b=2;c=3",
        "mongodb://localhost:27017/?a",
        "mongodb://localhost:27017/?=x",
        "mongodb://localhost:27017/?a=1&&b=2",
    ],
)
def test_mongodb_uri_rejects_malformed_query_syntax(uri: str) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        MongoDBSettings(uri=uri)

    assert exc_info.value.setting_name == "uri"
    assert str(exc_info.value) == "MongoDB URI is malformed."


def test_mongodb_uri_keeps_equals_inside_option_values_for_mode_checks() -> None:
    """Existing mode validation semantics stay intact for ``appname=a=b``."""
    validate_mongodb_uri("mongodb://localhost:27017/?appname=replicaSet=x")


@pytest.mark.parametrize(
    "uri",
    [
        "mongodb://localhost:27017/db%20name",
        "mongodb://localhost:27017/db+name",
        "mongodb://localhost:27017/bad$db",
        "mongodb://localhost:27017/db/extra",
        "mongodb://localhost:27017/db%00name",
    ],
)
def test_mongodb_uri_rejects_malformed_database_path(uri: str) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        MongoDBSettings(uri=uri)

    assert exc_info.value.setting_name == "uri"
    assert str(exc_info.value) == "MongoDB URI is malformed."


def test_mongodb_uri_accepts_clean_database_path() -> None:
    settings = MongoDBSettings(uri="mongodb://localhost:27017/clean_db")
    assert settings.uri == "mongodb://localhost:27017/clean_db"


@pytest.mark.parametrize("uri", ["MONGODB://localhost:27017", "MongoDB://localhost"])
def test_mongodb_uri_requires_exact_lowercase_scheme(uri: str) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        MongoDBSettings(uri=uri)

    assert exc_info.value.setting_name == "uri"


def test_mongodb_public_uri_helper_redacts_uppercase_scheme() -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        validate_mongodb_uri("MONGODB://secret-marker@host:27017")

    assert str(exc_info.value) == "MongoDB configuration is invalid."
    assert exc_info.value.__cause__ is None


def test_mongodb_transport_helper_rejects_both_tls_certificate_files() -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        validate_mongodb_transport_security(
            mode=MongoDBMode.STANDALONE,
            uri="mongodb://localhost:27017",
            replica_set_members=[],
            mongos_routers=[],
            tls_enabled=True,
            tls_allow_invalid_certificates=False,
            username=None,
            password=None,
            auth_mechanism=None,
            tls_cert_file="/tls/client.pem",
            tls_key_file="/tls/client.key",
        )

    assert exc_info.value.setting_name == "tls_key_file"
    assert str(exc_info.value) == "MongoDB configuration is invalid."


def test_mongodb_settings_keeps_precise_mutually_exclusive_tls_error() -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        MongoDBSettings(
            tls_enabled=True,
            tls_cert_file="/tls/client.pem",
            tls_key_file="/tls/client.key",
        )

    assert exc_info.value.setting_name == "tls_key_file"
    assert "set tls_cert_file OR tls_key_file, not both" in str(exc_info.value)


@pytest.mark.parametrize(
    ("uri", "expected"),
    [
        ("mongodb://localhost:27017/?directConnection=true", True),
        ("mongodb://localhost:27017/?directConnection=TRUE", False),
        ("mongodb://localhost:27017/?directConnection=True", False),
        ("mongodb://localhost:27017/?directConnection=true%20", False),
        ("mongodb://localhost:27017/?directConnection=%20true", False),
        ("mongodb://localhost:27017/?directConnection=false", False),
    ],
)
def test_mongodb_direct_loopback_requires_exact_pymongo_boolean(
    uri: str, expected: bool
) -> None:
    assert is_mongodb_direct_loopback_uri(uri) is expected


def test_mongodb_uppercase_direct_connection_does_not_allow_plaintext_auth() -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        MongoDBSettings(
            uri="mongodb://localhost:27017/?directConnection=TRUE",
            username="crawler",
            password="secret",
        )

    assert exc_info.value.setting_name == "tls_enabled"


@_hyp(40)
@given(
    value=st.text(
        alphabet="truefalsTRUE0123456789 %+-.",
        max_size=12,
    )
)
def test_mongodb_direct_connection_property_matches_exact_true(value: str) -> None:
    from urllib.parse import quote

    uri = f"mongodb://localhost:27017/?directConnection={quote(value, safe='')}"
    assert is_mongodb_direct_loopback_uri(uri) is (value == "true")


# ---------------------------------------------------------------------------
# MongoDB seed parsing remains static/redacted
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("seed", ["127.1:27017", "0x7f.0.0.1:27017", "bad host"])
def test_mongodb_seed_helper_keeps_static_error(seed: str) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        validate_mongodb_seed_endpoints([seed], "replica_set_members")

    assert str(exc_info.value) == "MongoDB configuration is invalid."


# ---------------------------------------------------------------------------
# Kafka: group identity, ignored TLS material, exact types, Confluent endpoints
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "group_id",
    ["g\n", "g name", "g\tname", "g\x00name", "g\u200bname", "g\ud800name"],
)
def test_kafka_group_id_rejects_controls_and_whitespace(group_id: str) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        KafkaSettings(group_id=group_id)

    assert exc_info.value.setting_name == "group_id"


@pytest.mark.parametrize("group_id", ["worker-1", "group_1", "café-worker"])
def test_kafka_group_id_accepts_printable_non_whitespace(group_id: str) -> None:
    assert KafkaSettings(group_id=group_id).group_id == group_id


def test_kafka_group_id_rejects_newline_from_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("SCRAPY_KAFKA_GROUP_ID", "group\n")
    with pytest.raises(ConfigurationError) as exc_info:
        KafkaSettings()
    assert exc_info.value.setting_name == "group_id"


@_hyp(40)
@given(value=st.text(max_size=10))
def test_kafka_group_id_property_matches_printable_nonblank(value: str) -> None:
    expected_valid = bool(value) and all(
        character.isprintable() and not character.isspace() for character in value
    )
    if expected_valid:
        assert KafkaSettings(group_id=value).group_id == value
    else:
        with pytest.raises(ConfigurationError) as exc_info:
            KafkaSettings(group_id=value)
        assert exc_info.value.setting_name == "group_id"


def test_kafka_rejects_tls_material_with_plaintext_protocol() -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        KafkaSettings(ssl_cafile="/tls/ca.pem")
    assert exc_info.value.setting_name == "ssl_cafile"

    with pytest.raises(ConfigurationError) as exc_info:
        KafkaSettings(ssl_certfile="/tls/client.pem", ssl_keyfile="/tls/client.key")
    assert exc_info.value.setting_name in {"ssl_certfile", "ssl_keyfile"}

    with pytest.raises(ConfigurationError) as exc_info:
        KafkaSettings(ssl_certfile="/tls/client.pem")
    assert exc_info.value.setting_name == "ssl_keyfile"


def test_kafka_accepts_tls_material_with_tls_protocol() -> None:
    settings = KafkaSettings(security_protocol="SSL", ssl_cafile="/tls/ca.pem")
    assert settings.ssl_cafile == "/tls/ca.pem"


def test_kafka_confluent_contract_rejects_hostile_protocol_without_equality() -> None:
    calls: list[str] = []

    class HostileProtocol:
        def __eq__(self, other: object) -> bool:
            calls.append(repr(other))
            return False

        def __repr__(self) -> str:
            raise AssertionError("repr must not be called")

    with pytest.raises(ConfigurationError) as exc_info:
        validate_kafka_confluent_client_contract(
            "confluent", HostileProtocol(), None, None, None
        )

    assert exc_info.value.setting_name == "security_protocol"
    assert calls == []


@pytest.mark.parametrize(
    ("overrides", "setting_name"),
    [
        (
            {"confluent_bootstrap_servers": "localhost:9092"},
            "confluent_bootstrap_servers",
        ),
        (
            {"confluent_bootstrap_servers": "127.0.0.1:9092"},
            "confluent_bootstrap_servers",
        ),
        (
            {"confluent_bootstrap_servers": "[::1]:9092"},
            "confluent_bootstrap_servers",
        ),
        ({"bootstrap_servers": "127.0.0.1:9092"}, "bootstrap_servers"),
        ({"bootstrap_servers": "[::1]:9092"}, "bootstrap_servers"),
        ({"bootstrap_servers": "localhost"}, "bootstrap_servers"),
    ],
)
def test_kafka_confluent_rejects_loopback_endpoints(
    overrides: dict[str, str], setting_name: str
) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        KafkaSettings(
            mode=KafkaMode.CONFLUENT,
            confluent_api_key="key",
            confluent_api_secret="secret",
            **overrides,
        )

    assert exc_info.value.setting_name == setting_name
    assert "real Confluent Cloud endpoint" in str(exc_info.value)


def test_kafka_confluent_accepts_remote_endpoint() -> None:
    settings = KafkaSettings(
        mode=KafkaMode.CONFLUENT,
        confluent_api_key="key",
        confluent_api_secret="secret",
        confluent_bootstrap_servers="pkc.example.confluent.cloud:9092",
    )
    assert settings.confluent_bootstrap_servers


# ---------------------------------------------------------------------------
# RabbitMQ: raw URL delimiters, ignored TLS material, exact-type comparisons
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("url", "expected_text"),
    [
        ("amqp://@host/", "userinfo is not allowed"),
        ("amqp://:@host/", "userinfo is not allowed"),
        ("amqp://host/?", "query or fragment"),
        ("amqp://host/#", "query or fragment"),
        ("amqp://host/vh?", "query or fragment"),
        ("amqp://host/vh#", "query or fragment"),
    ],
)
def test_rabbitmq_url_rejects_empty_userinfo_and_trailing_delimiters(
    url: str, expected_text: str
) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        RabbitMQSettings(
            url=url,
            username="crawler",
            password="secret",
            ssl_enabled=True,
        )

    assert exc_info.value.setting_name == "url"
    assert expected_text in str(exc_info.value)


@pytest.mark.parametrize("url", ["amqp://host:", "amqp://host:/", "amqp://[::1]:"])
def test_rabbitmq_url_rejects_empty_port(url: str) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        RabbitMQSettings(
            url=url,
            username="crawler",
            password="secret",
            ssl_enabled=True,
        )

    assert exc_info.value.setting_name == "url"
    assert "port must be between" in str(exc_info.value)


@pytest.mark.parametrize(
    "url", ["amqp://host", "amqp://host:5672", "amqp://[::1]:5672/vh"]
)
def test_rabbitmq_url_accepts_clean_authorities(url: str) -> None:
    settings = RabbitMQSettings(
        url=url,
        username="crawler",
        password="secret",
        ssl_enabled=True,
    )
    assert settings.host


def test_rabbitmq_url_error_does_not_echo_credentials() -> None:
    marker = "rabbit-r8-url-marker"
    with pytest.raises(ConfigurationError) as exc_info:
        RabbitMQSettings(
            url=f"amqp://user:{marker}@host/",
            username="crawler",
            password="secret",
            ssl_enabled=True,
        )

    assert exc_info.value.setting_name == "url"
    _assert_marker_absent(exc_info.value, marker)


@pytest.mark.parametrize(
    ("overrides", "setting_name"),
    [
        ({"ssl_cafile": "/tls/ca.pem"}, "ssl_cafile"),
        (
            {"ssl_certfile": "/tls/client.pem", "ssl_keyfile": "/tls/client.key"},
            "ssl_certfile",
        ),
        ({"url": "amqp://host/", "ssl_cafile": "/tls/ca.pem"}, "ssl_cafile"),
    ],
)
def test_rabbitmq_rejects_tls_material_when_ssl_disabled(
    overrides: dict[str, str], setting_name: str
) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        RabbitMQSettings(
            username="crawler",
            password="secret",
            **overrides,
        )

    assert exc_info.value.setting_name == setting_name


def test_rabbitmq_accepts_tls_material_when_ssl_enabled() -> None:
    settings = RabbitMQSettings(
        host="rabbit.internal",
        username="crawler",
        password="secret",
        ssl_enabled=True,
        ssl_cafile="/tls/ca.pem",
        ssl_certfile="/tls/client.pem",
        ssl_keyfile="/tls/client.key",
    )
    assert settings.ssl_enabled is True


def test_rabbitmq_url_hostile_ssl_override_does_not_dispatch_equality() -> None:
    calls: list[str] = []

    class HostileSslValue:
        def __eq__(self, other: object) -> bool:
            calls.append(repr(other))
            return False

        def __repr__(self) -> str:
            raise AssertionError("repr must not be called")

    with pytest.raises((ConfigurationError, ValidationError)):
        RabbitMQSettings(
            url="amqps://host/vh",
            username="crawler",
            password="secret",
            ssl_enabled=HostileSslValue(),  # type: ignore[arg-type]
        )

    assert calls == []


# ---------------------------------------------------------------------------
# Elasticsearch: URL delimiters, ports, hostname grammar
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "host",
    [
        "http://localhost:9200?",
        "http://localhost:9200#",
        "https://localhost:9200/vh?",
    ],
)
def test_elasticsearch_hosts_reject_trailing_query_or_fragment(host: str) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        ElasticSearchSettings(hosts=[host])

    assert exc_info.value.setting_name == "hosts"


@pytest.mark.parametrize(
    "host",
    [
        "http://localhost:0",
        "http://localhost:00",
        "http://localhost:",
        "https://[::1]:0",
        "https://[::1]:",
    ],
)
def test_elasticsearch_hosts_reject_zero_or_empty_port(host: str) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        ElasticSearchSettings(hosts=[host])

    assert exc_info.value.setting_name == "hosts"


@pytest.mark.parametrize(
    "host",
    [
        "http://localhost\\evil.example:9200",
        "http://localh\u043est:9200",
        "http://localhost\u202e:9200",
        "http://localhost\u200b:9200",
        "http://localhost\x85:9200",
    ],
)
def test_elasticsearch_hosts_reject_backslash_and_unicode_forms(host: str) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        ElasticSearchSettings(hosts=[host], allow_remote_plaintext=True)

    assert exc_info.value.setting_name == "hosts"
    assert host not in str(exc_info.value)


def test_elasticsearch_rejects_ca_certs_when_verification_is_disabled() -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        ElasticSearchSettings(
            hosts=["https://localhost:9200"],
            ca_certs="/tls/ca.pem",
            verify_certs=False,
        )

    assert exc_info.value.setting_name == "ca_certs"


def test_elasticsearch_hosts_keep_supported_ipv6_zone_authority() -> None:
    settings = ElasticSearchSettings(hosts=["https://[fe80::1%25eth0]:9200"])
    assert settings.hosts == ["https://[fe80::1%25eth0]:9200"]


# ---------------------------------------------------------------------------
# AWS SQS / DynamoDB: bounded URL ports
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("settings_type", [SqsSettings, DynamoDBSettings])
@pytest.mark.parametrize(
    "endpoint_url",
    [
        "http://localhost:0",
        "http://localhost:00",
        "http://localhost:",
        "https://aws-proxy.example:0",
        "https://aws-proxy.example:",
        "http://[::1]:0",
        "http://[::1]:",
    ],
)
def test_aws_endpoint_rejects_zero_or_empty_port(
    settings_type: type[Any], endpoint_url: str
) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        settings_type(endpoint_url=endpoint_url)

    assert exc_info.value.setting_name == "endpoint_url"
    assert str(exc_info.value) == "endpoint_url is not a valid HTTP(S) URL."


def test_aws_endpoint_keeps_valid_ports() -> None:
    settings = SqsSettings(
        endpoint_url="https://aws-proxy.example:4566",
        allow_remote_http=True,
    )
    assert settings.endpoint_url == "https://aws-proxy.example:4566"
    local = DynamoDBSettings(endpoint_url="http://localhost:4566")
    assert local.endpoint_url == "http://localhost:4566"


@pytest.mark.parametrize(
    "endpoint_url",
    [
        "https://aws-proxy.example/\u202econtrolled",
        "http://localhost:4566/\u200bhidden",
        "https://aws-proxy.example/\x85control",
    ],
)
def test_aws_endpoint_rejects_unicode_controls(endpoint_url: str) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        SqsSettings(endpoint_url=endpoint_url, allow_remote_http=True)

    assert exc_info.value.setting_name == "endpoint_url"
    assert "control characters" in str(exc_info.value)
