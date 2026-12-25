# First distributed crawl

- **Status:** active
- **Audience:** new users running a first Redis-backed project
- **Owner:** scrapy-extension maintainers
- **Last reviewed:** 2026-12-25
- **Duration:** about 10 minutes
- **Related:** [configuration reference](../../07-reference/configuration.md), [runbook](../../05-runbooks/runbook.md)

This tutorial configures a new Scrapy project to use Redis for scheduling,
duplicate filtering, and item storage. It assumes Python 3.11+, a Redis server
on `localhost:6379`, and a project created with `scrapy startproject demo .`.

## What to do first

**Five-minute path:** install the Redis extra and start a loopback Redis, enable
the scheduler, dupefilter, pipeline, and Redis backend settings with a unique
namespace, then crawl and verify dedup. Reset development state by choosing a
new namespace or deleting only that namespace's keys — never flush a shared
Redis database.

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
    start_urls = ["https://quotes.toscrape.com/"]

    def parse(self, response):
        for quote in response.css("div.quote"):
            yield {"text": quote.css("span.text::text").get(),
                   "author": quote.css("small.author::text").get()}
```

Run `scrapy crawl quotes`. Requests, fingerprints, and yielded items now use
Redis. Re-running with the same namespace demonstrates cross-process dedup;
choose a unique namespace per application and deployment.

To start over, use a new namespace or remove only the keys belonging to that
namespace (`{demo-dev:queue:*}:*`, `demo-dev:set:*`, and
`demo-dev:storage:*`).
Never flush a shared Redis database. For direct backend access, use
`BackendSpiderMixin`; it does not configure Scrapy's scheduler, dupefilter, or
pipeline. See the [runnable examples](../../../examples/README.md).
