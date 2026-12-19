"""Round-2 regression tests for foundation redaction, settings, and validation."""

from __future__ import annotations

import traceback

import pytest
from pydantic import SecretStr

from scrapy_extension.exceptions import ConfigurationError
from scrapy_extension.exceptions.base import _redact_message
from scrapy_extension.settings import (
    ElasticSearchSettings,
    PulsarSettings,
    RedisMode,
    RedisSettings,
)
from scrapy_extension.settings._redacted import (
    _SAFE_SETTINGS_CONFIGURATION_MESSAGES,
)
from scrapy_extension.settings.redis import (
    _credential_has_content,
    validate_redis_transport_security,
)

_REDACTED = "***REDACTED***"


# ---------------------------------------------------------------------------
# Message redaction: quoted values, nested reprs, and inline auth schemes
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "message",
    [
        "{'password': 'hunter two'}",
        '{"password": "hunter two"}',
        "{'Authorization': 'Bearer opaque-token-123'}",
        '{"Authorization": "Bearer opaque-token-123"}',
        "{'password': 'hunter, two; three'}",
        "{'password': 'it\\'s a hunter secret'}",
    ],
)
def test_assignment_redaction_masks_full_quoted_values_with_whitespace(
    message: str,
) -> None:
    redacted = _redact_message(message)

    assert _REDACTED in redacted
    for leaked in ("hunter", "opaque-token-123"):
        assert leaked not in redacted


def test_assignment_redaction_skips_sensitive_container_wrapper_and_masks_inner_key() -> (
    None
):
    message = "headers={'X-Api-Key': 'opaque key', 'X-Other': 'safe'}"

    redacted = _redact_message(message)

    assert "opaque key" not in redacted
    assert _REDACTED in redacted
    assert "'X-Other': 'safe'" in redacted


@pytest.mark.parametrize(
    "message",
    [
        "upstream said Authorization: Bearer opaque-token-123",
        "request failed with authorization=Bearer opaque-token-123",
        "upstream Authorization: Bearer secret",
        "upstream Bearer abc123",
        "upstream basic dXNlcjpwYXNz",
    ],
)
def test_inline_auth_scheme_credentials_are_masked(message: str) -> None:
    redacted = _redact_message(message)

    assert _REDACTED in redacted
    for leaked in ("opaque-token-123", "secret", "abc123", "dXNlcjpwYXNz"):
        assert leaked not in redacted


@pytest.mark.parametrize(
    "message",
    [
        "The tutorial covers basic stuff before advanced topics.",
        "The bearer of bad news arrived at noon.",
        "Basic HTTP authentication is not supported.",
    ],
)
def test_inline_auth_redaction_preserves_ordinary_prose(message: str) -> None:
    assert _redact_message(message) == message


def test_configuration_error_redacts_quoted_assignment_secret_in_message() -> None:
    error = ConfigurationError("failed with password='hunter two'")

    assert "hunter" not in str(error)
    assert _REDACTED in str(error)


# ---------------------------------------------------------------------------
# Fixed settings diagnostics survive the redaction boundary
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("factory", "expected_message", "expected_name"),
    [
        (
            lambda: ElasticSearchSettings(hosts=[]),
            "STANDALONE mode requires at least one 'hosts' entry "
            "(e.g. http://host:9200 or https://host:9200). Got hosts=[]. "
            "CLOUD mode uses 'cloud_id' and does not require hosts.",
            "hosts",
        ),
        (
            lambda: ElasticSearchSettings(
                hosts=["http://localhost:9200"], verify_certs=False
            ),
            "verify_certs=False is invalid when every Elasticsearch host uses http://.",
            "verify_certs",
        ),
        (
            lambda: ElasticSearchSettings(
                hosts=["http://localhost:9200"], ca_certs="/tmp/ca.pem"
            ),
            "ca_certs requires every standalone Elasticsearch host to use https://.",
            "ca_certs",
        ),
        (
            lambda: PulsarSettings(
                service_url="pulsar://localhost:6650",
                allow_insecure_connection=True,
            ),
            "allow_insecure_connection applies only to pulsar+ssl://.",
            "allow_insecure_connection",
        ),
    ],
)
def test_url_bearing_fixed_settings_diagnostics_reach_the_caller(
    factory,
    expected_message: str,
    expected_name: str,
) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        factory()

    assert exc_info.value.args[0] == expected_message
    assert exc_info.value.setting_name == expected_name


def test_every_safe_settings_message_survives_configuration_error_construction() -> (
    None
):
    for message in sorted(_SAFE_SETTINGS_CONFIGURATION_MESSAGES):
        assert str(ConfigurationError(message)) == message


def test_untrusted_url_message_is_still_redacted_by_configuration_error() -> None:
    error = ConfigurationError(
        "connect https://user:credential@broker.example/topic failed"
    )

    assert "credential" not in str(error)
    assert "broker.example" not in str(error)
    assert _REDACTED in str(error)


# ---------------------------------------------------------------------------
# Elasticsearch blank CA bundle path
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("value", ["", " ", "\t", "\n"])
def test_elasticsearch_rejects_blank_ca_certs(value: str) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        ElasticSearchSettings(hosts=["https://localhost:9200"], ca_certs=value)

    error = exc_info.value
    assert error.setting_name == "ca_certs"
    assert str(error) == "Elasticsearch TLS setting 'ca_certs' cannot be blank."
    assert error.setting_value is None


def test_elasticsearch_rejects_blank_ca_certs_from_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("SCRAPY_ELASTICSEARCH_CA_CERTS", "")

    with pytest.raises(ConfigurationError) as exc_info:
        ElasticSearchSettings(hosts=["https://localhost:9200"])

    assert exc_info.value.setting_name == "ca_certs"
    assert (
        str(exc_info.value) == "Elasticsearch TLS setting 'ca_certs' cannot be blank."
    )


def test_elasticsearch_accepts_non_blank_ca_certs() -> None:
    settings = ElasticSearchSettings(
        hosts=["https://localhost:9200"], ca_certs="/etc/ssl/custom-ca.pem"
    )

    assert settings.ca_certs == "/etc/ssl/custom-ca.pem"


# ---------------------------------------------------------------------------
# Redis hostile secret wrappers fail closed without invoking hostile methods
# ---------------------------------------------------------------------------


def test_redis_rejects_hostile_secretstr_subclass_without_calling_accessor() -> None:
    marker = "hostile-redis-secret-marker"

    class _HostileSecretStr(SecretStr):
        called = False

        def get_secret_value(self) -> str:
            type(self).called = True
            raise BaseException(marker)

    for field_name, kwargs in (
        ("password", {"host": "redis.internal"}),
        (
            "sentinel_password",
            {
                "mode": RedisMode.SENTINEL,
                "sentinels": ["localhost:26379"],
                "sentinel_master_name": "mymaster",
            },
        ),
    ):
        _HostileSecretStr.called = False
        with pytest.raises(ConfigurationError) as exc_info:
            RedisSettings(**kwargs, **{field_name: _HostileSecretStr("secret")})

        error = exc_info.value
        assert error.setting_name == field_name
        assert not _HostileSecretStr.called
        assert marker not in str(error)
        assert marker not in repr(error.__dict__)
        assert marker not in "".join(traceback.format_exception(error))


def test_redis_credential_content_fails_closed_for_hostile_proxies() -> None:
    marker = "hostile-redis-proxy-marker"

    class _HostileProxy:
        called = False

        @property
        def __class__(self) -> type[SecretStr]:
            return SecretStr

        def get_secret_value(self) -> str:
            type(self).called = True
            raise BaseException(marker)

    proxy = _HostileProxy()

    assert _credential_has_content(proxy) is True
    assert not _HostileProxy.called

    with pytest.raises(ConfigurationError) as exc_info:
        validate_redis_transport_security(
            mode=RedisMode.STANDALONE,
            host="redis.internal",
            username=None,
            password=proxy,
            sentinel_username=None,
            sentinel_password=None,
            ssl_enabled=False,
            ssl_cafile=None,
            ssl_certfile=None,
            ssl_keyfile=None,
            ssl_check_hostname=True,
        )

    assert exc_info.value.setting_name == "ssl_enabled"
    assert not _HostileProxy.called
    assert marker not in str(exc_info.value)


def test_redis_blank_exact_credentials_remain_unset_and_other_fields_unchanged() -> (
    None
):
    assert _credential_has_content(None) is False
    assert _credential_has_content(SecretStr("")) is False
    assert _credential_has_content(SecretStr("   ")) is False
    assert _credential_has_content("   ") is False
    assert _credential_has_content(SecretStr("secret")) is True
    assert _credential_has_content("secret") is True
