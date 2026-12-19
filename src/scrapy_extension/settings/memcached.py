# @author  : azwpayne(https://github.com/azwpayne)
# @name    : memcached.py
# @time    : 2026/6/20
# @blog    : https://paynewu.com/
# @mail    : paynewu0719@gmail.com
# @desc    : Memcached settings (subsystem ③ — new NoSQL backend)
from __future__ import annotations

from enum import Enum
from math import isfinite
from typing import Literal, cast

from pydantic import Field, ValidationInfo, field_validator, model_validator
from pydantic_settings import SettingsConfigDict
from typing_extensions import Self

from scrapy_extension.exceptions.base import ConfigurationError
from scrapy_extension.settings._endpoint_validation import parse_endpoint_host
from scrapy_extension.settings._redacted import RedactedBaseSettings
from scrapy_extension.settings._transport_security import is_loopback_host

_MEMCACHED_MAX_TIMEOUT_SECONDS = 86_400.0
_MEMCACHED_TIMEOUT_ERROR = (
    "Memcached timeout must be finite, greater than 0, and at most 86400 seconds."
)


class MemcachedMode(str, Enum):
    """Memcached deployment modes.

    Attributes:
        STANDALONE: Single memcached instance (default).
    """

    STANDALONE = "standalone"


def normalize_memcached_host(host: object) -> str:
    """Return a strict bare Memcached host without retaining malformed input."""
    normalized = parse_endpoint_host(host)
    if normalized is None:
        raise ConfigurationError(
            "Memcached host must be a valid DNS name, IPv4 address, or IPv6 address.",
            setting_name="host",
        )
    return normalized


def is_memcached_loopback(host: str) -> bool:
    """Return whether ``host`` is confined to the local machine."""
    normalized = normalize_memcached_host(host)
    return is_loopback_host(normalized)


def validate_memcached_connection(
    mode: object,
    host: object,
    port: object,
    allow_remote_plaintext: object,
) -> tuple[MemcachedMode, str, int, bool]:
    """Validate one complete Memcached connection snapshot."""
    if mode is not MemcachedMode.STANDALONE:
        raise ConfigurationError(
            "Unsupported Memcached mode.",
            setting_name="mode",
        )
    normalized_host = normalize_memcached_host(host)
    if type(port) is not int or not 1 <= port <= 65535:
        raise ConfigurationError(
            "Memcached port must be between 1 and 65535.", setting_name="port"
        )
    if type(allow_remote_plaintext) is not bool:
        raise ConfigurationError(
            "allow_remote_plaintext must be a boolean.",
            setting_name="allow_remote_plaintext",
        )
    if not is_memcached_loopback(normalized_host) and not allow_remote_plaintext:
        raise ConfigurationError(
            "Remote Memcached uses an unauthenticated plaintext protocol. Set "
            "allow_remote_plaintext=True only for an explicitly trusted private "
            "network.",
            setting_name="allow_remote_plaintext",
        )
    return mode, normalized_host, port, allow_remote_plaintext


def validate_memcached_timeout(
    value: object,
    setting_name: Literal["connect_timeout", "socket_timeout"],
) -> float:
    """Return one finite, positive, bounded Memcached socket timeout."""
    if type(value) not in (int, float):
        raise ConfigurationError(_MEMCACHED_TIMEOUT_ERROR, setting_name=setting_name)
    try:
        timeout = float(cast("int | float", value))
    except (OverflowError, TypeError, ValueError):
        raise ConfigurationError(
            _MEMCACHED_TIMEOUT_ERROR, setting_name=setting_name
        ) from None
    if not isfinite(timeout) or not 0 < timeout <= _MEMCACHED_MAX_TIMEOUT_SECONDS:
        raise ConfigurationError(_MEMCACHED_TIMEOUT_ERROR, setting_name=setting_name)
    return timeout


def validate_memcached_flush_policy(allow_flush_all: object) -> bool:
    """Require an explicit boolean for the destructive server-wide permission."""
    if type(allow_flush_all) is not bool:
        raise ConfigurationError(
            "allow_flush_all must be a boolean.",
            setting_name="allow_flush_all",
        )
    return allow_flush_all


def normalize_memcached_flush_setting(allow_flush_all: object) -> bool:
    """Parse canonical environment booleans without accepting broad coercions."""
    if type(allow_flush_all) is str:
        normalized = allow_flush_all.strip().lower()
        if normalized == "true":
            return True
        if normalized == "false":
            return False
    return validate_memcached_flush_policy(allow_flush_all)


class MemcachedSettings(RedactedBaseSettings):
    """Memcached-specific settings (key-value cache / NoSQL).

    Configurable via environment variables with the SCRAPY_MEMCACHED_ prefix.
    Memcached is used only for StorageBackend (KV with TTL); it has no native
    ordered queue or set.
    """

    model_config = SettingsConfigDict(
        env_prefix="SCRAPY_MEMCACHED_",
        case_sensitive=False,
        extra="forbid",
        hide_input_in_errors=True,
    )

    mode: MemcachedMode = Field(
        default=MemcachedMode.STANDALONE,
        description="Memcached deployment mode (standalone)",
    )
    host: str = Field(
        default="127.0.0.1",
        min_length=1,
        description="Memcached host (IPv4 loopback by default for portable local use)",
    )
    port: int = Field(
        default=11211,
        ge=1,
        le=65535,
        description="Memcached port",
    )
    allow_remote_plaintext: bool = Field(
        default=False,
        description=(
            "Allow an unauthenticated plaintext connection to a non-loopback host "
            "only when the network boundary is explicitly trusted"
        ),
    )
    connect_timeout: float = Field(
        default=5.0,
        gt=0,
        le=_MEMCACHED_MAX_TIMEOUT_SECONDS,
        description="TCP connection timeout in seconds",
    )
    socket_timeout: float = Field(
        default=30.0,
        gt=0,
        le=_MEMCACHED_MAX_TIMEOUT_SECONDS,
        description="Socket operation timeout in seconds",
    )
    allow_flush_all: bool = Field(
        default=False,
        description=(
            "Permit clear_storage(None) to issue server-wide flush_all. Disabled by "
            "default because Memcached cannot scope deletion to this application."
        ),
    )

    @field_validator("host", mode="before")
    @classmethod
    def _validate_host(cls, value: object) -> str:
        """Reject host subclasses before pydantic can normalize them."""
        if type(value) is str and value == "":
            return value
        return normalize_memcached_host(value)

    @field_validator("allow_flush_all", mode="before")
    @classmethod
    def _validate_flush_permission_type(cls, value: object) -> bool:
        """Prevent permissive bool coercion for a destructive capability."""
        return normalize_memcached_flush_setting(value)

    @field_validator("connect_timeout", "socket_timeout", mode="before")
    @classmethod
    def _validate_timeout(cls, value: object, info: ValidationInfo) -> float:
        """Reject unbounded and coercible-boolean timeout values."""
        field_name = getattr(info, "field_name", None)
        if field_name == "connect_timeout":
            return validate_memcached_timeout(value, "connect_timeout")
        return validate_memcached_timeout(value, "socket_timeout")

    @model_validator(mode="after")
    def _validate_connection(self) -> Self:
        """Normalize the host and enforce the trusted-network boundary."""
        _mode, self.host, _port, _allow_remote = validate_memcached_connection(
            self.mode,
            self.host,
            self.port,
            self.allow_remote_plaintext,
        )
        validate_memcached_flush_policy(self.allow_flush_all)
        return self
