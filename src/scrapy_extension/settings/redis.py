# @author  : azwpayne(https://github.com/azwpayne)
# @name    : redis.py
# @time    : 2026/3/18 20:38 Wed
# @blog    : https://paynewu.com/
# @mail    : paynewu0719@gmail.com
# @desc    :
from __future__ import annotations

import json
import re
from collections.abc import Mapping
from enum import Enum
from ipaddress import IPv6Address, ip_address
from typing import Annotated, Any, cast

from pydantic import Field, SecretStr, ValidationInfo, field_validator, model_validator
from pydantic.json_schema import SkipJsonSchema
from pydantic_settings import NoDecode, SettingsConfigDict

from scrapy_extension.exceptions.base import ConfigurationError
from scrapy_extension.settings._redacted import RedactedBaseSettings
from scrapy_extension.settings._transport_security import (
    is_loopback_host,
    normalize_allow_remote_plaintext,
    require_remote_plaintext_opt_in,
    validate_allow_remote_plaintext,
)


class RedisMode(str, Enum):
    """Redis deployment modes.

    Attributes:
        STANDALONE: Single Redis instance (default).
        MASTER_SLAVE: Deprecated primary-only compatibility alias.
        SENTINEL: High availability with automatic failover.
        CLUSTER: Redis Cluster with automatic sharding.
    """

    STANDALONE = "standalone"
    MASTER_SLAVE = "master_slave"
    SENTINEL = "sentinel"
    CLUSTER = "cluster"


_DNS_LABEL = re.compile(r"^[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?\Z")
_ASCII_PORT = re.compile(r"^[0-9]{1,5}\Z")
_REDIS_ENDPOINT_FORBIDDEN = frozenset("@/?#\\%")


def _redis_address_error(
    setting_name: str, *, index: int | None = None
) -> ConfigurationError:
    """Build one value-free Redis address error."""
    suffix = "" if index is None else f" at index {index}"
    return ConfigurationError(
        f"Redis setting '{setting_name}' contains an invalid address{suffix}.",
        setting_name=setting_name,
    )


def _parsed_ip(value: str) -> Any | None:
    """Parse an IP address without retaining its ValueError as exception context."""
    try:
        return ip_address(value)
    except ValueError:
        return None


def normalize_redis_host(host: object, *, setting_name: str = "host") -> str:
    """Return a canonical bare DNS/IP host without retaining malformed input."""
    if type(host) is not str or not host or not host.isascii():
        raise _redis_address_error(setting_name)
    if any(
        char.isspace() or ord(char) < 32 or ord(char) == 127 for char in host
    ) or any(char in _REDIS_ENDPOINT_FORBIDDEN for char in host):
        raise _redis_address_error(setting_name)

    bracketed = host.startswith("[") or host.endswith("]")
    candidate = host
    if bracketed:
        if not (host.startswith("[") and host.endswith("]")):
            raise _redis_address_error(setting_name)
        candidate = host[1:-1]

    parsed = _parsed_ip(candidate)
    if parsed is not None:
        if bracketed and not isinstance(parsed, IPv6Address):
            raise _redis_address_error(setting_name)
        return str(parsed)
    if bracketed or ":" in candidate:
        raise _redis_address_error(setting_name)

    dns_name = candidate[:-1] if candidate.endswith(".") else candidate
    labels = dns_name.split(".")
    legacy_numeric_labels = all(
        label.isdigit() or re.fullmatch(r"0[xX][0-9A-Fa-f]*", label) for label in labels
    )
    if (
        not dns_name
        or len(dns_name) > 253
        or legacy_numeric_labels
        or any(not _DNS_LABEL.fullmatch(label) for label in labels)
    ):
        raise _redis_address_error(setting_name)
    return candidate


def is_redis_loopback_host(host: object) -> bool:
    """Return whether a normalized Redis host is an exact local endpoint.

    A ``*.localhost`` suffix remains a DNS name controlled by the active name
    resolution policy.  Only the exact ``localhost`` spelling (with an optional
    harmless trailing dot) and literal loopback IP addresses qualify for the
    plaintext local-development exception.
    """
    return is_loopback_host(normalize_redis_host(host))


def normalize_redis_port(
    port: object,
    *,
    setting_name: str = "port",
    index: int | None = None,
) -> int:
    """Return a strict Redis TCP port without retaining malformed input."""
    if type(port) is int:
        normalized = port
    elif type(port) is str and _ASCII_PORT.fullmatch(port):
        normalized = int(port)
    else:
        raise _redis_address_error(setting_name, index=index)
    if not 1 <= normalized <= 65535:
        raise _redis_address_error(setting_name, index=index)
    return normalized


def parse_redis_endpoint(
    endpoint: object,
    *,
    setting_name: str,
    index: int | None = None,
) -> tuple[str, int]:
    """Parse strict ``host:port`` or ``[IPv6]:port`` endpoint syntax."""
    if type(endpoint) is not str or not endpoint or not endpoint.isascii():
        raise _redis_address_error(setting_name, index=index)
    if any(
        char.isspace() or ord(char) < 32 or ord(char) == 127 for char in endpoint
    ) or any(char in _REDIS_ENDPOINT_FORBIDDEN for char in endpoint):
        raise _redis_address_error(setting_name, index=index)

    if endpoint.startswith("["):
        closing = endpoint.find("]")
        if closing <= 1 or endpoint[closing + 1 : closing + 2] != ":":
            raise _redis_address_error(setting_name, index=index)
        if "]" in endpoint[closing + 1 :]:
            raise _redis_address_error(setting_name, index=index)
        host_text = endpoint[1:closing]
        port_text = endpoint[closing + 2 :]
        parsed = _parsed_ip(host_text)
        if not isinstance(parsed, IPv6Address):
            raise _redis_address_error(setting_name, index=index)
        host = str(parsed)
    else:
        if endpoint.count(":") != 1:
            raise _redis_address_error(setting_name, index=index)
        host_text, port_text = endpoint.split(":", 1)
        host = normalize_redis_host(host_text, setting_name=setting_name)

    port = normalize_redis_port(
        port_text,
        setting_name=setting_name,
        index=index,
    )
    return host, port


def format_redis_endpoint(host: str, port: int) -> str:
    """Format one already-normalized Redis endpoint."""
    rendered_host = f"[{host}]" if ":" in host else host
    return f"{rendered_host}:{port}"


def validate_redis_tls(
    ssl_enabled: bool,
    ssl_cafile: str | None,
    ssl_certfile: str | None,
    ssl_keyfile: str | None,
) -> None:
    """Validate Redis TLS trust and optional client-certificate material."""
    tls_paths = {
        "ssl_cafile": ssl_cafile,
        "ssl_certfile": ssl_certfile,
        "ssl_keyfile": ssl_keyfile,
    }
    if type(ssl_enabled) is not bool:
        raise ConfigurationError(
            "Redis ssl_enabled must be a boolean.",
            setting_name="ssl_enabled",
        )
    for setting_name, value in tls_paths.items():
        if value is not None and (type(value) is not str or not value.strip()):
            raise ConfigurationError(
                f"Redis TLS setting '{setting_name}' cannot be blank.",
                setting_name=setting_name,
            )
    if not ssl_enabled and any(value is not None for value in tls_paths.values()):
        raise ConfigurationError(
            "Redis TLS certificate settings require ssl_enabled=True.",
            setting_name="ssl_enabled",
        )
    if ssl_enabled and ssl_cafile is None:
        raise ConfigurationError(
            (
                "ssl_enabled=True requires 'ssl_cafile' to be set (path to a CA "
                "certificate bundle)."
            ),
            setting_name="ssl_cafile",
            setting_value=ssl_cafile,
        )
    if (ssl_certfile is None) != (ssl_keyfile is None):
        missing_name = "ssl_keyfile" if ssl_certfile is not None else "ssl_certfile"
        raise ConfigurationError(
            "Redis TLS client authentication requires both certificate and key files.",
            setting_name=missing_name,
        )


def _credential_has_content(value: object) -> bool:
    """Return whether an authentication credential has non-whitespace content.

    redis-py gates AUTH on bare truthiness, so a whitespace-only credential is
    truthy and would be handed to the server verbatim. Authentication intent is
    therefore decided on stripped text, not the mere presence of a value.

    Only exact built-in credential types are inspected without side effects.
    A caller-controlled wrapper/subclass is treated as authentication intent
    (fail closed) instead of invoking overridden protocol methods.
    """
    if value is None:
        return False
    if type(value) is SecretStr:
        try:
            raw = value.get_secret_value()
        except BaseException:
            return True
        return type(raw) is str and bool(raw.strip())
    if type(value) is str:
        return bool(value.strip())
    return True


def validate_redis_transport_security(
    *,
    mode: RedisMode,
    host: str,
    username: str | None,
    password: SecretStr | None,
    sentinel_username: str | None,
    sentinel_password: SecretStr | None,
    ssl_enabled: bool,
    ssl_cafile: str | None,
    ssl_certfile: str | None,
    ssl_keyfile: str | None,
    ssl_check_hostname: bool,
) -> None:
    """Require verified TLS before a non-local topology authenticates.

    Sentinel and Cluster have discovery paths, so even loopback seed addresses
    cannot prove that every eventual authenticated connection stays local.  The
    explicit plaintext exception is deliberately limited to standalone.
    """
    if type(mode) is not RedisMode:
        raise ConfigurationError("Redis mode is unsupported.", setting_name="mode")
    if type(ssl_check_hostname) is not bool:
        raise ConfigurationError(
            "Redis ssl_check_hostname must be a boolean.",
            setting_name="ssl_check_hostname",
        )
    validate_redis_tls(
        ssl_enabled,
        ssl_cafile,
        ssl_certfile,
        ssl_keyfile,
    )
    has_authentication = any(
        _credential_has_content(value)
        for value in (username, password, sentinel_username, sentinel_password)
    )
    is_direct_loopback = mode is RedisMode.STANDALONE and is_redis_loopback_host(host)
    if not has_authentication or is_direct_loopback:
        return
    if not ssl_enabled:
        raise ConfigurationError(
            (
                "Redis authentication outside a direct literal-loopback standalone "
                "connection requires ssl_enabled=True."
            ),
            setting_name="ssl_enabled",
        )
    if not ssl_check_hostname:
        raise ConfigurationError(
            (
                "Redis authentication outside a direct literal-loopback standalone "
                "connection requires ssl_check_hostname=True."
            ),
            setting_name="ssl_check_hostname",
        )


def _redis_configured_endpoints_are_loopback(settings: RedisSettings) -> bool:
    """Return whether every configured Redis transport endpoint is local."""
    if settings.mode is RedisMode.SENTINEL:
        endpoints = tuple(settings.sentinels)
    elif settings.mode is RedisMode.CLUSTER:
        endpoints = tuple(settings.cluster_startup_nodes) or (
            format_redis_endpoint(settings.host, settings.port),
        )
    else:
        return is_redis_loopback_host(settings.host)
    return bool(endpoints) and all(
        is_redis_loopback_host(
            parse_redis_endpoint(endpoint, setting_name="transport_endpoint")[0]
        )
        for endpoint in endpoints
    )


class RedisSettings(RedactedBaseSettings):
    """Redis-specific settings for all deployment modes.

    These settings configure the Redis connection and can be set
    via environment variables with the SCRAPY_REDIS_ prefix.

    Redis keys created by older releases were not namespaced. The safe layout
    intentionally does not fall back to those raw keys: an automatic fallback
    could read or delete an unrelated application's key in a shared database.
    Operators upgrading a persistent deployment must drain or explicitly
    migrate legacy keys into the configured namespace before switching versions.
    Independent applications sharing one Redis database must configure distinct
    namespaces; the default separates backend domains, not separate deployments.

    Supports three deployment topologies plus one compatibility alias:
    - standalone: Single Redis instance (default)
    - master_slave: Deprecated primary-only alias; no replica routing
    - sentinel: High availability with automatic failover
    - cluster: Redis Cluster with automatic sharding

    Attributes:
        mode: Redis deployment mode.
        host: Redis server hostname (standalone/master_slave).
        port: Redis server port (standalone/master_slave).
        db: Redis database number (standalone/master_slave/sentinel).
        namespace: Physical Redis key namespace for application isolation.
        password: Redis authentication password.
        socket_timeout: Socket timeout in seconds.
        socket_connect_timeout: Socket connection timeout in seconds.
        retry_on_timeout: Deprecated compatibility input; data commands are not
          automatically replayed after timeout for either value.
        replicas: Deprecated unsupported replica-read compatibility input.
        sentinels: List of sentinel nodes for sentinel mode.
        sentinel_master_name: Master name for sentinel mode.
        sentinel_password: Separate password for sentinel authentication.
        cluster_startup_nodes: List of startup nodes for cluster mode.
        cluster_skip_full_coverage_check: Skip full coverage check for cluster.
        decode_responses: Whether redis-py decodes internally before the backend
          losslessly restores byte-oriented public results.
    """

    model_config = SettingsConfigDict(
        env_prefix="SCRAPY_REDIS_",
        case_sensitive=False,
        extra="forbid",
        hide_input_in_errors=True,
    )

    # === Mode Selection ===
    mode: RedisMode = Field(
        default=RedisMode.STANDALONE,
        description=(
            "Redis deployment mode: standalone, sentinel, cluster, or the "
            "deprecated primary-only master_slave alias"
        ),
    )

    # === Standalone / Master-Slave Settings ===
    host: str = Field(
        default="localhost",
        min_length=1,
        description="Bare Redis DNS name, IPv4 address, or IPv6 address",
    )
    port: int = Field(
        default=6379,
        ge=1,
        le=65535,
        description="Redis server port (standalone/master_slave)",
    )
    db: int = Field(
        default=0,
        ge=0,
        description="Redis database number (standalone/master_slave/sentinel)",
    )

    # === Physical Key Isolation ===
    namespace: str = Field(
        default="scrapy-extension",
        min_length=1,
        max_length=128,
        pattern=r"^[a-zA-Z0-9._-]+$",
        description=(
            "Namespace prepended to every physical Redis key. Queue, set, and "
            "storage keys also receive fixed domain prefixes so the same logical "
            "name can be used safely by all three backend interfaces."
        ),
    )

    # === Authentication ===
    password: SecretStr | None = Field(
        default=None,
        description="Redis authentication password",
    )
    username: str | None = Field(
        default=None,
        description="Redis ACL username (Redis 6+)",
    )
    allow_remote_plaintext: bool = Field(
        default=False,
        description=(
            "Acknowledge an unauthenticated plaintext connection to a non-loopback "
            "host on a trusted private network"
        ),
    )

    # === Connection Settings ===
    socket_timeout: float | None = Field(
        default=30.0,
        ge=0,
        le=86400,
        description="Socket timeout in seconds",
    )
    socket_connect_timeout: float | None = Field(
        default=5.0,
        ge=0,
        le=86400,
        description="Socket connection timeout in seconds",
    )
    retry_on_timeout: bool = Field(
        default=True,
        description=(
            "Deprecated compatibility input. Redis data-plane commands never use "
            "automatic SDK timeout retries because their outcome may be ambiguous."
        ),
        json_schema_extra={"deprecated": True},
    )
    max_connections: int | None = Field(
        default=None,
        ge=1,
        description="Maximum connections per pool (None = effectively unbounded)",
    )
    decode_responses: bool = Field(
        default=False,
        description=(
            "Ask redis-py to decode responses internally. Bundled backend methods "
            "still return their byte-oriented public contract and use lossless "
            "surrogateescape conversion for arbitrary binary values."
        ),
    )

    # === Master-Slave Mode Settings ===
    replicas: Annotated[list[str], NoDecode] = Field(
        default_factory=list,
        description=(
            "Deprecated unsupported replica-read input; must remain empty. "
            "Use Sentinel for discovery/failover."
        ),
        json_schema_extra={"deprecated": True},
    )
    read_from_replicas: bool = Field(
        default=False,
        description=("Deprecated unsupported replica-read input; must remain false."),
        json_schema_extra={"deprecated": True},
    )

    # === Sentinel Mode Settings ===
    sentinels: Annotated[list[str], NoDecode] = Field(
        default_factory=list,
        description="List of sentinel host:port (e.g., ['sentinel1:26379', 'sentinel2:26379'])",
    )
    sentinel_master_name: str = Field(
        default="mymaster",
        description="Master name configured in sentinel",
    )
    sentinel_password: SecretStr | None = Field(
        default=None,
        description=(
            "Password used only for Sentinel control-plane authentication; there "
            "is no fallback to the Redis data-plane password"
        ),
    )
    sentinel_username: str | None = Field(
        default=None,
        description="Username for sentinel authentication (Redis 6+)",
    )
    min_other_sentinels: int = Field(
        default=0,
        ge=0,
        description="Minimum other sentinels for quorum verification",
    )
    sentinel_retry_on_timeout: bool = Field(
        default=True,
        description=("Retry one timeout per read-only Sentinel control SDK request"),
    )

    # === Cluster Mode Settings ===
    cluster_startup_nodes: Annotated[list[str], NoDecode] = Field(
        default_factory=list,
        description="List of startup host:port for cluster mode",
    )
    cluster_skip_full_coverage_check: bool = Field(
        default=False,
        description="Skip check that all slots are covered by cluster",
    )
    cluster_max_redirects: int = Field(
        default=5,
        ge=0,
        le=100,
        description=(
            "Maximum Cluster MOVED/ASK/TRYAGAIN protocol continuations after the "
            "initial command attempt"
        ),
    )

    # === SSL/TLS Settings ===
    ssl_enabled: bool = Field(
        default=False,
        description="Enable SSL/TLS connection",
    )
    ssl_cafile: str | None = Field(
        default=None,
        description="Path to CA certificate file for SSL",
    )
    ssl_certfile: str | None = Field(
        default=None,
        description="Path to client certificate file for SSL",
    )
    ssl_keyfile: str | None = Field(
        default=None,
        description="Path to client private key file for SSL",
    )
    ssl_check_hostname: bool = Field(
        default=True,
        description=(
            "Verify TLS certificate hostname matches the connected host. "
            "Defaults to True to prevent MITM via misconfigured ssl_enabled. "
            "Operators using IP-only service discovery may set this to False "
            "(not recommended; prefer DNS/SNI)."
        ),
    )

    # Rejected compatibility tombstone. Keeping it as a non-decoded field makes
    # direct BaseSettings environment loading surface SCRAPY_REDIS_MASTERS
    # safely instead of silently ignoring it or retaining malformed JSON.
    masters: Annotated[SkipJsonSchema[list[str] | None], NoDecode] = Field(
        default=None,
        exclude=True,
        repr=False,
        description=(
            "Rejected historical input; use cluster_startup_nodes for Cluster seeds"
        ),
        json_schema_extra={"deprecated": True},
    )

    @field_validator("allow_remote_plaintext", mode="before")
    @classmethod
    def _normalize_remote_plaintext_opt_in(cls, value: object) -> bool:
        """Accept canonical environment booleans but reject truthy lookalikes."""
        return normalize_allow_remote_plaintext(value)

    @model_validator(mode="before")
    @classmethod
    def _reject_ghost_masters_field(cls, values: Any) -> Any:
        """Reject the historical doc-only field without retaining its value."""
        if issubclass(type(values), Mapping):
            for key in values:
                if issubclass(type(key), str) and str.casefold(key) == "masters":
                    raise ConfigurationError(
                        (
                            "Redis setting 'masters' is unsupported; use "
                            "cluster_startup_nodes."
                        ),
                        setting_name="masters",
                    )
        return values

    @field_validator("host", mode="before")
    @classmethod
    def _normalize_host(cls, value: object) -> str:
        """Validate the scalar host before Pydantic can retain malformed input."""
        return normalize_redis_host(value)

    @field_validator("port", mode="before")
    @classmethod
    def _normalize_port(cls, value: object) -> int:
        """Validate the scalar port before Pydantic can retain malformed input."""
        return normalize_redis_port(value)

    @field_validator("username", mode="after")
    @classmethod
    def _reject_blank_username(cls, value: str | None) -> str | None:
        """R141-F5: reject empty/whitespace ``username`` — redis-py gates AUTH on bare
        truthiness (``if self.credential_provider or (self.username or self.password)``)
        and hands a blank username to the server verbatim, so a whitespace value
        surfaces as an opaque ACL failure at connect time. None is allowed
        (credential unset).
        """
        if value is not None and not value.strip():
            raise ConfigurationError(
                "Redis 'username' must be non-empty.",
                setting_name="username",
            )
        return value

    @field_validator("password", mode="after")
    @classmethod
    def _reject_blank_password(cls, value: SecretStr | None) -> SecretStr | None:
        """R141-F5: reject empty/whitespace ``password`` — ``SecretStr('')`` is falsy
        but ``SecretStr('  ')`` is truthy, so a whitespace password bypasses the
        backend's blank check while an empty one makes redis-py silently skip AUTH
        (the operator believes authentication is configured when it is not).
        None is allowed (credential unset). ``setting_value`` is intentionally
        omitted (secret — never surface in errors).
        """
        if value is not None and type(value) is not SecretStr:
            raise ConfigurationError(
                "Redis 'password' must be non-empty.",
                setting_name="password",
            )
        if value is not None and not value.get_secret_value().strip():
            raise ConfigurationError(
                "Redis 'password' must be non-empty.",
                setting_name="password",
            )
        return value

    @field_validator("sentinel_username", mode="after")
    @classmethod
    def _reject_blank_sentinel_username(cls, value: str | None) -> str | None:
        """R141-F5: reject empty/whitespace ``sentinel_username`` — the Sentinel
        control-plane client receives the value verbatim and a blank username
        fails as an opaque ACL error at connect time. Same rationale as
        ``username``. None is allowed (credential unset).
        """
        if value is not None and not value.strip():
            raise ConfigurationError(
                "Redis 'sentinel_username' must be non-empty.",
                setting_name="sentinel_username",
            )
        return value

    @field_validator("sentinel_password", mode="after")
    @classmethod
    def _reject_blank_sentinel_password(
        cls, value: SecretStr | None
    ) -> SecretStr | None:
        """R141-F5: reject empty/whitespace ``sentinel_password`` — the Sentinel
        client treats it exactly like the data-plane password, so a blank value
        either silently skips control-plane AUTH or fails opaquely at connect.
        None is allowed (credential unset). ``setting_value`` is intentionally
        omitted (secret — never surface in errors).
        """
        if value is not None and type(value) is not SecretStr:
            raise ConfigurationError(
                "Redis 'sentinel_password' must be non-empty.",
                setting_name="sentinel_password",
            )
        if value is not None and not value.get_secret_value().strip():
            raise ConfigurationError(
                "Redis 'sentinel_password' must be non-empty.",
                setting_name="sentinel_password",
            )
        return value

    @field_validator("replicas", "sentinels", "cluster_startup_nodes", mode="before")
    @classmethod
    def _normalize_endpoint_list(cls, value: object, info: ValidationInfo) -> list[str]:
        """Validate endpoint lists before malformed values enter model state."""
        setting_name = info.field_name or "redis"
        decoded_value: object | None = None
        decode_failed = False
        if type(value) is str:
            try:
                decoded_value = json.loads(value)
            except (TypeError, ValueError):
                decode_failed = True
            if decode_failed:
                raise ConfigurationError(
                    f"Redis setting '{setting_name}' must be a JSON endpoint list.",
                    setting_name=setting_name,
                )
            value = decoded_value
        if type(value) not in (list, tuple):
            raise ConfigurationError(
                f"Redis setting '{setting_name}' must be a list of endpoints.",
                setting_name=setting_name,
            )
        normalized: list[str] = []
        endpoints = cast(list[object] | tuple[object, ...], value)
        for index, endpoint in enumerate(endpoints):
            host, port = parse_redis_endpoint(
                endpoint,
                setting_name=setting_name,
                index=index,
            )
            normalized.append(format_redis_endpoint(host, port))
        return normalized

    @model_validator(mode="after")
    def validate_mode_requirements(self) -> RedisSettings:
        """Validate that mode-specific settings are present for the chosen mode.

        SENTINEL mode requires ``sentinels`` and ``sentinel_master_name`` — both
        are unambiguous intent signals; without them the sentinel client cannot
        form a quorum and the error surfaces deep inside ``redis-py`` at connect.

        Cluster may fall back to ``host:port`` when no explicit startup seed is
        supplied, but Redis Cluster supports only database zero. The historical
        replica-read inputs never affected routing and now fail explicitly instead
        of silently promising eventual-consistency reads that do not exist.

        Raises:
            ConfigurationError: If a SENTINEL-mode required field is missing.
        """
        if type(self.mode) is not RedisMode:
            raise ConfigurationError("Redis mode is unsupported.", setting_name="mode")
        if type(self.sentinel_master_name) is not str:
            raise ConfigurationError(
                "Redis sentinel_master_name must be a string.",
                setting_name="sentinel_master_name",
            )
        for field_name, value in (
            ("sentinels", self.sentinels),
            ("replicas", self.replicas),
            ("cluster_startup_nodes", self.cluster_startup_nodes),
        ):
            if type(value) is not list:
                raise ConfigurationError(
                    f"Redis setting '{field_name}' must be a list of endpoints.",
                    setting_name=field_name,
                )
        if self.mode == RedisMode.SENTINEL:
            missing = []
            if not self.sentinels:
                missing.append("sentinels")
            if (
                type(self.sentinel_master_name) is not str
                or not self.sentinel_master_name.strip()
            ):
                missing.append("sentinel_master_name")
            if missing:
                fields = " and ".join(missing)
                raise ConfigurationError(
                    (
                        f"Redis SENTINEL mode requires '{fields}' to be set. "
                        "No endpoint or credential values are included in this error."
                    ),
                    setting_name=missing[0],
                )
        if type(self.db) is not int:
            raise ConfigurationError("Redis db must be an integer.", setting_name="db")
        if self.mode == RedisMode.CLUSTER and self.db != 0:
            raise ConfigurationError(
                "Redis Cluster supports only database 0; use namespace for isolation.",
                setting_name="db",
            )
        if self.mode != RedisMode.SENTINEL:
            if self.sentinels:
                raise ConfigurationError(
                    "Redis sentinels require mode='sentinel'.",
                    setting_name="sentinels",
                )
            sentinel_intent = (
                ("sentinel_master_name", self.sentinel_master_name != "mymaster"),
                ("sentinel_password", self.sentinel_password is not None),
                ("sentinel_username", self.sentinel_username is not None),
                ("min_other_sentinels", self.min_other_sentinels != 0),
                (
                    "sentinel_retry_on_timeout",
                    self.sentinel_retry_on_timeout is not True,
                ),
            )
            for setting_name, configured in sentinel_intent:
                if configured:
                    raise ConfigurationError(
                        f"Redis setting '{setting_name}' requires mode='sentinel'.",
                        setting_name=setting_name,
                    )
        if self.mode != RedisMode.CLUSTER:
            if self.cluster_startup_nodes:
                raise ConfigurationError(
                    "Redis cluster_startup_nodes require mode='cluster'.",
                    setting_name="cluster_startup_nodes",
                )
            cluster_intent = (
                (
                    "cluster_skip_full_coverage_check",
                    self.cluster_skip_full_coverage_check is not False,
                ),
                ("cluster_max_redirects", self.cluster_max_redirects != 5),
            )
            for setting_name, configured in cluster_intent:
                if configured:
                    raise ConfigurationError(
                        f"Redis setting '{setting_name}' requires mode='cluster'.",
                        setting_name=setting_name,
                    )
        if self.replicas:
            raise ConfigurationError(
                "Redis replica routing is unsupported; replicas must remain empty.",
                setting_name="replicas",
            )
        if type(self.read_from_replicas) is not bool:
            raise ConfigurationError(
                "Redis read_from_replicas must be a boolean.",
                setting_name="read_from_replicas",
            )
        if self.read_from_replicas:
            raise ConfigurationError(
                "Redis replica routing is unsupported; read_from_replicas must be false.",
                setting_name="read_from_replicas",
            )
        return self

    @model_validator(mode="after")
    def _validate_transport_security(self) -> RedisSettings:
        """Validate TLS material and the authenticated transport boundary."""
        validate_redis_transport_security(
            mode=self.mode,
            host=self.host,
            username=self.username,
            password=self.password,
            sentinel_username=self.sentinel_username,
            sentinel_password=self.sentinel_password,
            ssl_enabled=self.ssl_enabled,
            ssl_cafile=self.ssl_cafile,
            ssl_certfile=self.ssl_certfile,
            ssl_keyfile=self.ssl_keyfile,
            ssl_check_hostname=self.ssl_check_hostname,
        )
        allow_remote_plaintext = validate_allow_remote_plaintext(
            self.allow_remote_plaintext
        )
        # V2-2: reuse the same blank-aware helper as
        # ``validate_redis_transport_security`` so the two authentication-intent
        # definitions cannot drift. This is a conservative intent call, not a
        # redis-py emulation: redis-py gates AUTH on bare truthiness and would
        # hand a whitespace-only (truthy) credential to the server verbatim,
        # but blank credentials do not demonstrate a deliberate
        # remote-plaintext-exemption intent, so they must not count as
        # authentication here (otherwise they would silently skip the
        # remote-plaintext opt-in).
        has_authentication = any(
            _credential_has_content(value)
            for value in (
                self.username,
                self.password,
                self.sentinel_username,
                self.sentinel_password,
            )
        )
        endpoints_are_loopback = _redis_configured_endpoints_are_loopback(self)
        if (
            self.ssl_enabled
            and not endpoints_are_loopback
            and not self.ssl_check_hostname
        ):
            raise ConfigurationError(
                "Remote Redis TLS connections require ssl_check_hostname=True.",
                setting_name="ssl_check_hostname",
            )
        if (
            not self.ssl_enabled
            and not has_authentication
            and not endpoints_are_loopback
        ):
            require_remote_plaintext_opt_in("Redis", allow_remote_plaintext)
        return self
