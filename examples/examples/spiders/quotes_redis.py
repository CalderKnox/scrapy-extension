# ruff: noqa: RUF012 - Scrapy class attributes are mutable by framework convention.
import scrapy

from examples.items import QuotesParsingMixin
from scrapy_extension import BackendSpiderMixin, BackendType


class QuotesRedisSpider(QuotesParsingMixin, BackendSpiderMixin, scrapy.Spider):
    name = "quotes_redis"
    allowed_domains = ["quotes.toscrape.com"]
    start_urls = ["https://quotes.toscrape.com"]

    backend_type = BackendType.REDIS
