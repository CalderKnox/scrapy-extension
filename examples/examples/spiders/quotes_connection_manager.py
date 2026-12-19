# ruff: noqa: RUF012 - Scrapy class attributes are mutable by framework convention.
import hashlib
import json
import re

import scrapy
from scrapy import signals

from examples.items import QuoteItem
from scrapy_extension import BackendType, ConnectionManager

_KEY_SAFE_AUTHOR = re.compile(r"[^A-Za-z0-9._:-]+")
# The tightest bundled key ceilings are Memcached's 250-byte storage-key limit
# and Elasticsearch's 256-byte logical-name limit (and it also uses storage
# keys as document IDs), so bound the example key to satisfy every backend.
_MAX_KEY_BYTES = 250


def _quote_key(item: QuoteItem) -> str:
    """Build a deterministic key allowed by every storage/set backend."""
    author = _KEY_SAFE_AUTHOR.sub("-", item.get("author") or "unknown").strip("-")
    author = author or "unknown"
    text_hash = hashlib.sha256((item.get("text") or "").encode()).hexdigest()[:12]
    candidate = f"quote:{author}:{text_hash}"
    if len(candidate.encode("utf-8")) <= _MAX_KEY_BYTES:
        return candidate
    # The sanitized author is ASCII, so slicing by characters stays within the
    # byte budget. Fold the full author into a digest so distinct long authors
    # that share the truncated prefix still produce distinct keys.
    author_digest = hashlib.sha256(author.encode("utf-8")).hexdigest()[:12]
    suffix = f":{text_hash}:{author_digest}"
    budget = _MAX_KEY_BYTES - len("quote:") - len(suffix)
    shortened = author[:budget].rstrip("-") or "unknown"
    return f"quote:{shortened}{suffix}"


class QuotesConnectionManagerSpider(scrapy.Spider):
    name = "quotes_connection_manager"
    allowed_domains = ["quotes.toscrape.com"]
    start_urls = ["https://quotes.toscrape.com"]

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self._manager = ConnectionManager.get_manager(
            backend_type=BackendType.REDIS,
            settings={"host": "localhost", "port": 6379, "db": 0},
        )
        self._set_backend = None
        self._storage_backend = None

    @classmethod
    def from_crawler(cls, crawler, *args, **kwargs):
        spider = super().from_crawler(crawler, *args, **kwargs)
        crawler.signals.connect(spider._on_spider_closed, signals.spider_closed)  # noqa: SLF001
        return spider

    def _on_spider_closed(self, spider, reason=""):  # noqa: ARG002
        if spider is self:
            self._manager.close()

    def _get_set_backend(self):
        if self._set_backend is None:
            try:
                self._set_backend = self._manager.get_set_backend()
            except NotImplementedError:
                self.logger.warning(
                    "Backend does not support set operations; dedup disabled"
                )
        return self._set_backend

    def _get_storage_backend(self):
        if self._storage_backend is None:
            try:
                self._storage_backend = self._manager.get_storage_backend()
            except NotImplementedError:
                self.logger.warning("Backend does not support storage operations")
        return self._storage_backend

    def parse(self, response):
        self.logger.info("Parsing %s", response.url)

        queue_backend = self._manager.get_queue_backend()
        set_backend = self._get_set_backend()
        storage_backend = self._get_storage_backend()

        for quote in response.css("div.quote"):
            item = QuoteItem()
            item["text"] = quote.css("span.text::text").get()
            item["author"] = quote.css("small.author::text").get()
            item["tags"] = quote.css("div.tags a.tag::text").getall()

            item_key = _quote_key(item)

            if set_backend is not None and not set_backend.add(
                "seen_quotes", item_key.encode()
            ):
                continue

            if storage_backend is not None:
                payload = json.dumps(dict(item), ensure_ascii=False).encode()
                storage_backend.store(item_key, payload)

            queue_backend.push("quote_queue", item_key.encode(), priority=0.0)
            yield item

        next_page = response.css("li.next a::attr(href)").get()
        if next_page:
            yield response.follow(next_page, self.parse)
