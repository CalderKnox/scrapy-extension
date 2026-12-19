# ruff: noqa: RUF012 - Scrapy class attributes are mutable by framework convention.
import os

import scrapy

from examples.items import QuotesParsingMixin
from scrapy_extension import BackendSpiderMixin, BackendType


def _env_endpoint_list(name: str, default: str) -> list[str]:
    """Parse a comma-separated endpoint list, stripping blanks safely."""
    raw = os.environ.get(name, default)
    endpoints = [part.strip() for part in raw.split(",") if part.strip()]
    if endpoints:
        return endpoints
    return [part.strip() for part in default.split(",") if part.strip()]


def _allow_remote_plaintext(endpoint_env: str) -> bool:
    """Resolve the trusted-network opt-in for one local-dev example config.

    Loopback defaults opt in automatically so the example runs locally; a
    custom endpoint override requires the explicit opt-in setting.
    """
    configured = os.environ.get("SCRAPY_EXAMPLE_REDIS_ALLOW_REMOTE_PLAINTEXT")
    if configured is not None:
        return configured.strip().lower() in {"1", "true", "yes", "on"}
    return endpoint_env not in os.environ


SENTINEL_CONFIG = {
    "mode": "sentinel",
    # Loopback defaults keep the example valid with the local development
    # Sentinel setup.  Set the corresponding environment variables for a
    # remote deployment and enable TLS when credentials are used.
    "sentinels": _env_endpoint_list(
        "SCRAPY_EXAMPLE_REDIS_SENTINELS", "127.0.0.1:26379"
    ),
    "sentinel_master_name": os.environ.get(
        "SCRAPY_EXAMPLE_REDIS_SENTINEL_MASTER", "mymaster"
    ),
    "sentinel_password": os.environ.get("REDIS_SENTINEL_PASSWORD") or None,
    "password": os.environ.get("REDIS_PASSWORD") or None,
    "allow_remote_plaintext": _allow_remote_plaintext(
        "SCRAPY_EXAMPLE_REDIS_SENTINELS"
    ),
    "db": 0,
}

CLUSTER_CONFIG = {
    "mode": "cluster",
    "cluster_startup_nodes": _env_endpoint_list(
        "SCRAPY_EXAMPLE_REDIS_CLUSTER_NODES", "127.0.0.1:7000"
    ),
    "password": os.environ.get("REDIS_PASSWORD") or None,
    "allow_remote_plaintext": _allow_remote_plaintext(
        "SCRAPY_EXAMPLE_REDIS_CLUSTER_NODES"
    ),
    "db": 0,
    "cluster_max_redirects": 5,
}

SELECTED_CONFIG = (
    CLUSTER_CONFIG
    if os.environ.get("SCRAPY_EXAMPLE_REDIS_MODE", "sentinel").lower() == "cluster"
    else SENTINEL_CONFIG
)


class QuotesMultiModeSpider(QuotesParsingMixin, BackendSpiderMixin, scrapy.Spider):
    name = "quotes_multi_mode"
    allowed_domains = ["quotes.toscrape.com"]
    start_urls = ["https://quotes.toscrape.com"]

    backend_type = BackendType.REDIS
    backend_settings = dict(SELECTED_CONFIG)
    custom_settings = {
        "SCRAPY_BACKEND_TYPE": "redis",
        "SCRAPY_BACKEND_SETTINGS": dict(SELECTED_CONFIG),
    }
