"""Round-9 hardening tests for settings endpoint, policy, and attribution rules."""

from __future__ import annotations

import traceback
from typing import Any

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from scrapy_extension.exceptions import ConfigurationError
from scrapy_extension.settings import (
    ElasticSearchSettings,
    MongoDBSettings,
    RabbitMQSettings,
    Settings,
)
from scrapy_extension.settings._aws import validate_aws_endpoint
from scrapy_extension.settings._endpoint_validation import parse_endpoint_host
from scrapy_extension.settings.mongodb import validate_mongodb_uri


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
    assert marker not in repr(error)
    assert marker not in repr(error.__dict__)
    assert marker not in rendered
    assert getattr(error, "setting_value", None) is None
    assert error.__cause__ is None
    assert error.__context__ is None


# ---------------------------------------------------------------------------
# MongoDB URIs: database path grammar, SRV authority, write concern, members
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "uri",
    [
        "mongodb://localhost:27017/bad.db",
        "mongodb://localhost:27017/bad\\db",
        "mongodb://localhost:27017/bad%2Ename",
        "mongodb://localhost:27017/bad%2ename",
        "mongodb://localhost:27017/bad%5Cname",
        "mongodb://localhost:27017/./name",
        "mongodb://localhost:27017/..",
        "mongodb://localhost:27017/db%FF",
        "mongodb://localhost:27017/" + "a" * 64,
        "mongodb://localhost:27017/bad%20name",
        "mongodb://localhost:27017/bad%C2%A0name",
    ],
)
def test_mongodb_uri_database_path_matches_dedicated_database_grammar(uri: str) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        MongoDBSettings(uri=uri)

    assert exc_info.value.setting_name == "uri"
    assert str(exc_info.value) == "MongoDB URI is malformed."


def test_mongodb_uri_database_path_keeps_valid_utf8_under_byte_limit() -> None:
    uri = "mongodb://localhost:27017/caf%C3%A9_db"
    assert MongoDBSettings(uri=uri).uri == uri


def test_mongodb_direct_database_rejects_unicode_whitespace() -> None:
    with pytest.raises(ConfigurationError):
        MongoDBSettings(database="bad\u00a0name")


@pytest.mark.parametrize(
    "uri",
    [
        "mongodb+srv://127.0.0.1.",
        "mongodb+srv://192.0.2.1.",
        "mongodb+srv://0.0.0.0.",
        "mongodb+srv://127.0.0.1",
        "mongodb+srv://[::1]",
    ],
)
def test_mongodb_srv_rejects_ip_authorities_including_trailing_dot(uri: str) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        validate_mongodb_uri(uri)

    assert exc_info.value.setting_name == "uri"


def test_mongodb_srv_keeps_dns_hostname_with_trailing_dot() -> None:
    uri = "mongodb+srv://cluster.example.mongodb.net."
    assert MongoDBSettings(uri=uri).uri == uri


@pytest.mark.parametrize(
    "query",
    [
        "w=0",
        "w=-1",
        "w=majority",
        "journal=false",
        "wtimeoutMS=-1",
        "%77=0",
        "W=0",
    ],
)
def test_mongodb_uri_rejects_write_concern_query_options(query: str) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        MongoDBSettings(
            uri=f"mongodb://localhost:27017/?{query}",
            allow_remote_plaintext=True,
        )

    assert exc_info.value.setting_name == "uri"
    assert str(exc_info.value) == (
        "MongoDB URI must not contain write-concern query options; "
        "configure w, journal, and w_timeout_ms settings instead."
    )


def test_mongodb_uri_still_accepts_benign_query_options() -> None:
    uri = "mongodb://localhost:27017/?appName=crawler&retryWrites=true"
    assert MongoDBSettings(uri=uri).uri == uri


def test_mongodb_replica_set_members_require_explicit_name() -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        MongoDBSettings(
            mode="replica_set",
            uri="mongodb://ignored.example:27017/?replicaSet=rs0",
            replica_set_members=["localhost:27017"],
        )

    assert exc_info.value.setting_name == "replica_set_name"

    # Without members the URI is used verbatim, so the URI hint still satisfies it.
    settings = MongoDBSettings(
        mode="replica_set",
        uri="mongodb://ignored.example:27017/?replicaSet=rs0",
        allow_remote_plaintext=True,
    )
    assert settings.replica_set_name is None


# ---------------------------------------------------------------------------
# Elasticsearch hosts: strict authority grammar and bracket handling
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "host",
    [
        "http://a..b:9200",
        "http://.example:9200",
        "http://-bad-.example:9200",
        "http://host_name:9200",
        "http://127.1:9200",
        "http://0177.0.0.1:9200",
        "http://2130706433:9200",
        "http://127.0.0.1.:9200",
        "http://" + "a" * 64 + ".example:9200",
        "http://" + ".".join(["a" * 63] * 4) + ":9200",
        "http://[v1.fe80]:9200",
        "http://[v1.a]:9200",
        "http://localhost:9200/%ZZ",
        "http://localhost:9200/%",
    ],
)
def test_elasticsearch_hosts_reject_invalid_authority_grammar(host: str) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        ElasticSearchSettings(hosts=[host], allow_remote_plaintext=True)

    assert exc_info.value.setting_name == "hosts"
    assert host not in str(exc_info.value)
    assert host not in repr(exc_info.value.__dict__)


@pytest.mark.parametrize(
    "host",
    [
        "http://localhost:9200",
        "http://localhost.:9200",
        "http://127.0.0.1:9200",
        "http://[::1]:9200",
        "http://[0:0:0:0:0:0:0:1]:9200",
        "https://[fe80::1%25eth0]:9200",
        "http://es.example.com:9200",
        "http://LABEL-1.example:9200",
        "http://localhost:9200/prefix%20path",
    ],
)
def test_elasticsearch_hosts_accept_valid_authorities(host: str) -> None:
    settings = ElasticSearchSettings(hosts=[host], allow_remote_plaintext=True)
    assert settings.hosts == [host]


@_hyp(60)
@given(
    token=st.text(
        alphabet="abcXYZ0129.-_",
        min_size=1,
        max_size=40,
    )
)
def test_elasticsearch_unbracketed_host_acceptance_matches_strict_grammar(
    token: str,
) -> None:
    url = f"http://{token}:9200"
    try:
        settings = ElasticSearchSettings(hosts=[url], allow_remote_plaintext=True)
    except ConfigurationError as exc_info:
        assert exc_info.setting_name == "hosts"
    else:
        assert settings.hosts == [url]
        assert parse_endpoint_host(token) is not None


# ---------------------------------------------------------------------------
# AWS endpoint URLs: bracketed IPv6 and percent escapes
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "endpoint_url",
    [
        "https://[v1.fe80]:443",
        "https://[v1.a]",
        "http://[v1.fe80]:4566",
        "https://host/%ZZ",
        "https://host/path%",
        "https://host/%2",
    ],
)
def test_aws_endpoint_rejects_non_ipv6_brackets_and_malformed_escapes(
    endpoint_url: str,
) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        validate_aws_endpoint(endpoint_url, cloud=False, allow_remote_http=True)

    assert exc_info.value.setting_name == "endpoint_url"
    assert "v1.fe80" not in str(exc_info.value)


@pytest.mark.parametrize(
    "endpoint_url",
    [
        "https://[::1]:443",
        "https://[::ffff:192.0.2.1]:443",
        "http://[::1]:4566",
        "https://host/path%20value",
    ],
)
def test_aws_endpoint_accepts_valid_brackets_and_escapes(endpoint_url: str) -> None:
    assert (
        validate_aws_endpoint(endpoint_url, cloud=False, allow_remote_http=True)
        == endpoint_url
    )


@_hyp(40)
@given(
    tail=st.text(
        alphabet="0123456789abcdefABCDEFxyz%",
        min_size=0,
        max_size=6,
    )
)
def test_aws_endpoint_percent_escape_property(tail: str) -> None:
    path = f"/path%{tail}"
    hex_digits = "0123456789abcdefABCDEF"

    def _valid_percent_escapes(text: str) -> bool:
        index = 0
        while index < len(text):
            if text[index] != "%":
                index += 1
                continue
            if (
                index + 2 >= len(text)
                or text[index + 1] not in hex_digits
                or text[index + 2] not in hex_digits
            ):
                return False
            index += 3
        return True

    candidate = f"https://host{path}"
    try:
        validate_aws_endpoint(candidate, cloud=False, allow_remote_http=True)
    except ConfigurationError as exc_info:
        assert exc_info.setting_name == "endpoint_url"
        assert not _valid_percent_escapes(path)
    else:
        assert _valid_percent_escapes(path)


# ---------------------------------------------------------------------------
# RabbitMQ URL virtual-host decoding attribution and strict decoding
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "url",
    [
        "amqp://host/%00",
        "amqp://host/%0A",
        "amqp://host/%09",
        "amqp://host/%20",
        "amqp://host/vh%00tail",
    ],
)
def test_rabbitmq_url_decoded_vhost_controls_attribute_to_url(url: str) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        RabbitMQSettings(
            url=url, username="crawler", password="secret", ssl_enabled=True
        )

    assert exc_info.value.setting_name == "url"
    assert "virtual_host" in str(exc_info.value)


@pytest.mark.parametrize("url", ["amqp://host/%E9", "amqp://host/%FF%FE"])
def test_rabbitmq_url_rejects_invalid_utf8_vhost_escapes(url: str) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        RabbitMQSettings(
            url=url, username="crawler", password="secret", ssl_enabled=True
        )

    assert exc_info.value.setting_name == "url"
    assert str(exc_info.value) == (
        "RabbitMQ URL virtual host contains an invalid percent escape."
    )


def test_rabbitmq_url_keeps_valid_decoded_vhost() -> None:
    settings = RabbitMQSettings(
        url="amqp://host/caf%C3%A9%2Fvhost",
        username="crawler",
        password="secret",
        ssl_enabled=True,
    )
    assert settings.virtual_host == "café/vhost"


# ---------------------------------------------------------------------------
# Base Settings: unregistered backend diagnostic survives sanitization
# ---------------------------------------------------------------------------


def test_unknown_backend_type_preserves_safe_diagnostic() -> None:
    marker = "unregistered-backend-marker"
    with pytest.raises(ConfigurationError) as exc_info:
        Settings(backend_type=f"definitely-not-{marker}")

    error = exc_info.value
    assert error.setting_name == "SCRAPY_BACKEND_TYPE"
    assert str(error) == "Selected backend type is not a registered backend type."
    _assert_marker_absent(error, marker)


def test_new_settings_error_paths_do_not_leak_markers() -> None:
    marker = "r9-settings-secret-marker"
    cases: list[Any] = [
        lambda: MongoDBSettings(uri=f"mongodb://host:27017/bad.{marker}"),
        lambda: MongoDBSettings(uri="mongodb+srv://127.0.0.1."),
        lambda: MongoDBSettings(
            uri=f"mongodb://host:27017/?w=0&appName={marker}",
            allow_remote_plaintext=True,
        ),
        lambda: ElasticSearchSettings(
            hosts=[f"http://bad_name_{marker}:9200"], allow_remote_plaintext=True
        ),
        lambda: ElasticSearchSettings(
            hosts=[f"http://[v1.{marker}]:9200"], allow_remote_plaintext=True
        ),
        lambda: RabbitMQSettings(
            url=f"amqp://host/%00{marker}",
            username="crawler",
            password="secret",
            ssl_enabled=True,
        ),
    ]
    for build in cases:
        with pytest.raises(ConfigurationError) as exc_info:
            build()
        _assert_marker_absent(exc_info.value, marker)
