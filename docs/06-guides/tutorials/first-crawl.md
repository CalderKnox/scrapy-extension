# First distributed crawl

- **Status:** active
- **Audience:** new users running a first Redis-backed project
- **Owner:** scrapy-extension maintainers
- **Last reviewed:** 2026-12-25
- **Duration:** about 10 minutes
- **Related:** [configuration reference](../../07-reference/configuration.md), [runbook](../../05-runbooks/runbook.md)

**Run the spider twice to verify shared duplicate history.** The first
process should fetch the page and yield items. The second should skip the
same request because both processes use the same Redis namespace.

## What to do first

Use Python 3.11+ and a fresh development namespace. Start Redis on
`localhost:6379`, then run `scrapy startproject demo .` in an empty directory
with the extension installed. Run the crawl commands from that directory.

| Goal | Action | Procedure |
|---|---|---|
| Prepare dependencies | Install `.[redis]` and start `redis:7-alpine` on `127.0.0.1:6379` | [Install and start Redis](#install-and-start-redis) |
| Wire the extension into Scrapy | Set the scheduler, dupefilter, pipeline, backend, and namespace settings | [Enable the components](#enable-the-components) |
| Run the first crawl | Add `QuotesSpider` and run `scrapy crawl quotes` | [Add and run a spider](#add-and-run-a-spider) |
| Start clean | Delete only `{demo-dev:queue:*}:*`, `demo-dev:set:*`, and `demo-dev:storage:*` (or use a new namespace) | [Add and run a spider](#add-and-run-a-spider) |

## Install and start Redis

From a source checkout, inside this repository:

```bash
pip install -e ".[redis]"
docker run --rm --name scrapy-extension-redis \
  -p 127.0.0.1:6379:6379 -d redis:7-alpine
```

Once a tagged release is published, download its wheel from the matching
GitHub Release and install that artifact, for example:

```bash
python -m pip install './scrapy_extension-<version>-py3-none-any.whl[redis]'
```

This project does not publish to PyPI.

The loopback bind is for development only; configure TLS and authentication for
shared or production networks.

## Enable the components

Add to `demo/settings.py`:

```python
SCHEDULER = "scrapy_extension.schedule.scheduler.BackendScheduler"
DUPEFILTER_CLASS = "scrapy_extension.dupefilter.dupefilter.BackendDupeFilter"
ITEM_PIPELINES = {"scrapy_extension.pipeline.pipeline.BackendPipeline": 300}
SCRAPY_BACKEND_TYPE = "redis"
SCRAPY_REDIS_HOST = "localhost"
SCRAPY_REDIS_PORT = 6379
SCRAPY_REDIS_NAMESPACE = "demo-dev"
```

The global backend is the fallback for all three components. Override a single
role with `SCRAPY_QUEUE_BACKEND_TYPE` (and its matching `*_SETTINGS` mapping).
Queue-only backends such as Kafka still need a Set backend for distributed
deduplication and a Storage backend for item persistence.

## Add and run a spider

Create `demo/spiders/quotes.py`:

```python
import scrapy

class QuotesSpider(scrapy.Spider):
    name = "quotes"

    async def start(self):
        yield scrapy.Request("https://quotes.toscrape.com/", dont_filter=False)

    def parse(self, response):
        for quote in response.css("div.quote"):
            yield {"text": quote.css("span.text::text").get(),
                   "author": quote.css("small.author::text").get()}
```

Run `scrapy crawl quotes` twice. Compare the download and item counts.
Scrapy's default `start_urls` requests bypass duplicate filtering, so this
spider explicitly opts in. If both runs download the page, check that both
processes use the same Redis database, namespace and spider name.

To start over, use a new namespace or remove only the keys belonging to that
namespace (`{demo-dev:queue:*}:*`, `demo-dev:set:*`, and
`demo-dev:storage:*`).
Never flush a shared Redis database. For direct backend access, use
`BackendSpiderMixin`; it does not configure Scrapy's scheduler, dupefilter, or
pipeline. See the [runnable examples](../../../examples/README.md).
