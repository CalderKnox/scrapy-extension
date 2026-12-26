"""Multi-backend coexistence e2e test (round-8 v1.0 non-negotiable #3, critic M1).

``tests/test_multi_backend.py::test_three_backends_coexist_from_one_settings``
only asserts the three ``from_settings`` factories resolve three different
backend *types* with everything mocked. The multi-backend "coexistence"
claim — queue in Redis, dedup in MongoDB, storage in ElasticSearch,
exercised by ONE real request flow — was never verified against live
brokers. Mocks cannot catch:

- A per-component connection-manager registry collision
  (``ConnectionManager._managers`` keys on ``backend_type:settings_hash``;
  the three component factories must each get their own manager).
- A real cross-backend round-trip: enqueue (Redis) → dedup-set (MongoDB)
  → storage (ES). The wire goes through three separate backend modules
  in one Scrapy request lifecycle.
- Re-running the dedup set on a second pass: a previously-seen request
  must surface ``request_seen=True`` from MongoDB on the next crawl.

This module pins those contracts against real brokers.

Running
-------
Skipped by default. Set all three to run against live brokers you don't
mind a few throwaway ``inttest:*`` keys landing in::

    SCRAPY_TEST_INTEGRATION=1 \
    SCRAPY_TEST_REDIS_URL=redis://localhost:6379/0 \
    SCRAPY_TEST_MONGODB_URI=mongodb://localhost:27017 \
    SCRAPY_TEST_ES_HOSTS=http://localhost:9200 \
      uv run --no-sync pytest tests/integration/test_multi_backend_e2e.py -q \\
        --allow-hosts=localhost,127.0.0.1,::1

Env var names mirror the per-backend integration suites
(``test_redis_integration.py`` / ``test_mongodb_integration.py`` /
``test_elasticsearch_integration.py``) so a single broker fixture set
unlocks every integration test in this directory.
"""

from __future__ import annotations

import contextlib
import json
import os
import uuid
from types import MethodType
from typing import TYPE_CHECKING
from unittest.mock import patch

import pytest

if TYPE_CHECKING:
    from scrapy.crawler import Crawler
    from scrapy.settings import Settings

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        not (
            os.environ.get("SCRAPY_TEST_REDIS_URL")
            and os.environ.get("SCRAPY_TEST_MONGODB_URI")
            and os.environ.get("SCRAPY_TEST_ES_HOSTS")
        ),
        reason=(
            "Set SCRAPY_TEST_REDIS_URL + SCRAPY_TEST_MONGODB_URI + "
            "SCRAPY_TEST_ES_HOSTS (e.g. redis://localhost:6379/0, "
            "mongodb://localhost:27017, http://localhost:9200) to run the "
            "multi-backend e2e test against live Redis + MongoDB + ElasticSearch."
        ),
    ),
]


def _e2e_callback(*args: object, **kwargs: object) -> None:
    """Named callback for e2e requests.

    Scrapy serializes a Request's callback by NAME and resolves it on the
    spider during deserialize (``request_from_dict`` → ``getattr(spider, name)``).
    A lambda's name is ``'<lambda>'`` — unresolvable, so a round-tripped request
    raises ``ValueError: Method '<lambda>' not found``. Each test binds this
    function as a bound method on its spider instance so Scrapy can discover its
    method name during serialization and resolve it again during deserialization.
    """
    return None


def _redis_settings():  # type: ignore[no-untyped-def]
    """Build RedisSettings from SCRAPY_TEST_REDIS_URL (dependency-free urlparse)."""
    from urllib.parse import unquote, urlparse

    from pydantic import SecretStr

    from scrapy_extension.settings.redis import RedisSettings

    url = os.environ["SCRAPY_TEST_REDIS_URL"]
    parsed = urlparse(url)
    db_raw = parsed.path.lstrip("/") or "0"
    return RedisSettings(
        host=parsed.hostname or "localhost",
        port=parsed.port or 6379,
        db=int(db_raw),
        username=unquote(parsed.username) if parsed.username else None,
        password=(SecretStr(unquote(parsed.password)) if parsed.password else None),
        socket_timeout=5.0,
        socket_connect_timeout=5.0,
    )


def _mongodb_settings():  # type: ignore[no-untyped-def]
    """Build MongoDBSettings from SCRAPY_TEST_MONGODB_URI."""
    from scrapy_extension.settings.mongodb import MongoDBSettings

    return MongoDBSettings(
        uri=os.environ["SCRAPY_TEST_MONGODB_URI"],
        server_selection_timeout_ms=5000,
    )


def _es_settings():  # type: ignore[no-untyped-def]
    """Build ElasticSearchSettings from SCRAPY_TEST_ES_HOSTS (comma-separated)."""
    from scrapy_extension.settings.elasticsearch import ElasticSearchSettings

    hosts = [
        h.strip() for h in os.environ["SCRAPY_TEST_ES_HOSTS"].split(",") if h.strip()
    ]
    return ElasticSearchSettings(hosts=hosts, request_timeout=5.0, max_retries=1)


def _build_settings(prefix: str) -> Settings:
    """Build a Scrapy Settings object wiring three different backends.

    queue → Redis, dedup-set → MongoDB, storage → ElasticSearch. Each
    component's ``_BACKEND_TYPE`` + ``_BACKEND_SETTINGS`` is set independently
    so the three ``from_settings`` factories resolve three different
    ``ConnectionManager`` instances (the multi-backend coexistence contract).

    Args:
        prefix: UUID-prefixed namespace threaded through queue/dupefilter/pipeline
          keys so concurrent runs and leftover data can't collide.

    Returns:
        A Scrapy ``Settings`` with the multi-backend wiring in place.
    """
    from scrapy.settings import Settings

    # Python-mode dumps keep SecretStr values intact: JSON mode redacts secret
    # fields (e.g. a Redis URL password) to ``**********``, which would break
    # authenticated test brokers when the dict is re-validated below.
    # Redis warns only for explicit retry_on_timeout settings. Don't turn an
    # unset compatibility default into a caller-provided option on reconstruction.
    redis_cfg = _redis_settings().model_dump(mode="python", exclude_unset=True)
    mongo_cfg = _mongodb_settings().model_dump(mode="python")
    es_cfg = _es_settings().model_dump(mode="python")

    return Settings(
        {
            # Queue → Redis (ZSET push/pop).
            "SCRAPY_QUEUE_BACKEND_TYPE": "redis",
            "SCRAPY_QUEUE_BACKEND_SETTINGS": redis_cfg,
            "SCRAPY_QUEUE_KEY": f"{prefix}:queue",
            "SCRAPY_QUEUE_STRATEGY": "passthrough",
            # Dedup-set → MongoDB (unique-index add()).
            "SCRAPY_SET_BACKEND_TYPE": "mongodb",
            "SCRAPY_SET_BACKEND_SETTINGS": mongo_cfg,
            "SCRAPY_DUPEFILTER_KEY": f"{prefix}:dupefilter",
            "SCRAPY_DEDUP_STRATEGY": "set",
            # Storage → ElasticSearch (KV doc with TTL).
            "SCRAPY_STORAGE_BACKEND_TYPE": "elasticsearch",
            "SCRAPY_STORAGE_BACKEND_SETTINGS": es_cfg,
            "SCRAPY_PIPELINE_KEY_PREFIX": f"{prefix}:items",
            "SCRAPY_PIPELINE_MAX_ITEM_BYTES": "256",
            # Components.
            "SCHEDULER": "scrapy_extension.schedule.scheduler.BackendScheduler",
            "DUPEFILTER_CLASS": "scrapy_extension.dupefilter.dupefilter.BackendDupeFilter",
            "ITEM_PIPELINES": {
                "scrapy_extension.pipeline.pipeline.BackendPipeline": 300
            },
            # Concurrency 1 keeps the e2e flow deterministic (FIFO assertion).
            "CONCURRENT_REQUESTS": 1,
        }
    )


def _make_crawler(settings: Settings, spider_name: str) -> Crawler:
    """Build a real Scrapy Crawler (no reactor start) wired to ``settings``.

    Uses ``CrawlerProcess``-free construction so the e2e flow runs without an
    active Twisted reactor — we drive ``enqueue_request`` /
    ``next_request`` / ``process_item`` by hand. The crawler's
    ``request_fingerprinter`` is threaded into the dupefilter via
    ``from_crawler`` (the same path Scrapy's engine uses).
    """
    from scrapy.crawler import Crawler
    from scrapy.spiders import Spider

    return Crawler(Spider, settings=settings)


@pytest.fixture(scope="module")
def unique_prefix() -> str:
    """UUID-prefixed namespace so tests can't collide with each other or stale data."""
    return f"inttest:{uuid.uuid4().hex}"


@pytest.fixture
def fresh_prefix() -> str:
    """Per-test prefix so dedup state from test A doesn't leak into test B."""
    return f"inttest:{uuid.uuid4().hex}"


def test_three_backends_coexist_one_request_flow(unique_prefix):
    """Multi-backend coexistence: one Request flows Redis→Mongo→ES for real.

    Asserts the actual cross-backend lifecycle the unit-mocked test couldn't
    verify:

    1. ``BackendScheduler.from_settings`` resolves three distinct
       ``ConnectionManager`` instances (registry not collapsed onto one).
    2. ``BackendScheduler.enqueue_request`` pushes onto the Redis queue and
       ``BackendDupeFilter.request_seen`` records the fingerprint in MongoDB
       (the two backends are NOT the same process-local mock).
    3. ``BackendScheduler.next_request`` drains the Redis queue and returns
       the original Request (FIFO within priority preserved).
    4. ``BackendPipeline.process_item`` persists the item in Elasticsearch.
       An oversized second item cannot overwrite it.

    The three backends are live. Only the destination key is pinned so we can
    read back and remove the pipeline's own write.
    """
    from scrapy import Spider
    from scrapy.http import Request

    from scrapy_extension.exceptions import SerializationError
    from scrapy_extension.pipeline.pipeline import BackendPipeline
    from scrapy_extension.schedule.scheduler import BackendScheduler

    settings = _build_settings(unique_prefix)
    crawler = _make_crawler(settings, "e2e_multi_backend")

    spider = Spider("e2e_multi_backend")
    spider._e2e_callback = MethodType(  # type: ignore[attr-defined]
        _e2e_callback,
        spider,
    )
    spider.crawler = crawler  # type: ignore[attr-defined]

    scheduler = BackendScheduler.from_crawler(crawler)
    dupefilter = scheduler.dupefilter
    assert dupefilter is not None
    pipeline = BackendPipeline.from_crawler(crawler)

    scheduler.open(spider)
    es_backend = None
    item_key = f"{unique_prefix}:items:roundtrip"
    pipeline_opened = False
    try:
        pipeline.open_spider(spider)
        pipeline_opened = True
        try:
            # 1. Three distinct connection managers — one per backend.
            assert scheduler.connection_manager.backend_type != (
                dupefilter.connection_manager.backend_type
            )
            assert scheduler.connection_manager.backend_type != (
                pipeline.connection_manager.backend_type
            )
            assert dupefilter.connection_manager.backend_type != (
                pipeline.connection_manager.backend_type
            )

            # 2. Enqueue N distinct Requests → Redis push + Mongo dedup-set add.
            n = 5
            urls = [f"https://example.com/e2e/{unique_prefix}/{i}" for i in range(n)]
            for url in urls:
                req = Request(url=url, priority=0, callback=spider._e2e_callback)
                assert scheduler.enqueue_request(req) is True

            # 3. Drain via next_request → FIFO within priority preserved.
            popped_urls: list[str] = []
            while True:
                req = scheduler.next_request()
                if req is None:
                    break
                popped_urls.append(req.url)
            assert popped_urls == urls  # same order, no loss, no dup

            # 4. A best-effort store can return the item even if it was not
            # persisted. Verify the actual write, not a separate backend probe.
            es_backend = pipeline.connection_manager.get_storage_backend()
            item = {"url": popped_urls[0], "name": "multi-backend e2e", "i": 0}
            assert pipeline.max_item_bytes == 256
            with patch.object(pipeline, "_generate_item_key", return_value=item_key):
                assert pipeline.process_item(item, spider) is item
                with pytest.raises(SerializationError):
                    pipeline.process_item({"name": "x" * 257}, spider)

            es_backend.client.indices.refresh(index=es_backend.config.storage_index)
            assert es_backend.exists(item_key) is True
            stored = es_backend.retrieve(item_key)
            assert isinstance(stored, bytes)
            assert json.loads(stored) == item
        finally:
            if es_backend is not None:
                with contextlib.suppress(Exception):
                    es_backend.delete(item_key)
    finally:
        try:
            if pipeline_opened:
                pipeline.close_spider(spider)
        finally:
            scheduler.close("test-complete")


def test_dedup_hits_on_second_run(fresh_prefix):
    """Dedup set persists across scheduler instances — second run sees seen=True.

    The dedup set lives in MongoDB (selected via ``SCRAPY_SET_BACKEND_TYPE``),
    not in process memory. A fresh ``BackendDupeFilter`` built from the same
    settings + key must therefore see a previously-enqueued request as
    ``request_seen=True``. This is the at-least-once-resume contract — without
    it, restarting a crawl re-fetches every URL.

    Asserted live against MongoDB; mocks can't verify cross-instance
    persistence.
    """
    from scrapy import Spider
    from scrapy.http import Request

    from scrapy_extension.dupefilter.dupefilter import BackendDupeFilter
    from scrapy_extension.schedule.scheduler import BackendScheduler

    settings = _build_settings(fresh_prefix)
    crawler = _make_crawler(settings, "e2e_dedup")
    spider = Spider("e2e_dedup")
    spider._e2e_callback = MethodType(  # type: ignore[attr-defined]
        _e2e_callback,
        spider,
    )
    spider.crawler = crawler  # type: ignore[attr-defined]

    # First instance: enqueue one request → fingerprint lands in MongoDB.
    # BackendScheduler.from_crawler builds and owns the configured dupefilter.
    scheduler_a = BackendScheduler.from_crawler(crawler)
    assert scheduler_a.dupefilter is not None
    scheduler_a.open(spider)
    try:
        req = Request(
            url=f"https://example.com/dedup/{fresh_prefix}",
            priority=0,
            callback=spider._e2e_callback,
        )
        assert scheduler_a.enqueue_request(req) is True  # first time → enqueued
        # Drain so the queue is clean for the second instance.
        drained = scheduler_a.next_request()
        assert drained is not None
        assert scheduler_a.next_request() is None
    finally:
        scheduler_a.close("first-run-done")

    # Second instance, same settings/key: the fingerprint is already in Mongo.
    # Build a fresh crawler so the dupefilter doesn't inherit cached state.
    crawler_b = _make_crawler(_build_settings(fresh_prefix), "e2e_dedup")
    dupefilter_b = BackendDupeFilter.from_crawler(crawler_b)
    dupefilter_b.open(spider)
    try:
        same_req = Request(
            url=f"https://example.com/dedup/{fresh_prefix}",
            priority=0,
            callback=spider._e2e_callback,
        )
        assert dupefilter_b.request_seen(same_req) is True  # seen in MongoDB
    finally:
        dupefilter_b.close("second-run-done")
