# Contributing

## Development setup

This project uses [uv](https://docs.astral.sh/uv/) for environment and
dependency management.

```bash
uv sync --locked --group test  # exact locked runtime + test deps (creates .venv)
```

## Testing

### Unit tests (default — no live services required)

```bash
uv run pytest                                   # full suite (integration tests skip)
uv run pytest -m "not integration"              # explicitly exclude integration
uv run pytest tests/test_backends.py            # one file
uv run pytest tests/test_backends.py::TestRedisBackend::test_connect_success -v  # one test
```

### Integration tests (require live backends)

| Backend | Env var | Example |
|---|---|---|
| Redis | `SCRAPY_TEST_REDIS_URL` | `redis://localhost:6379/0` |
| MongoDB | `SCRAPY_TEST_MONGODB_URI` | `mongodb://localhost:27017` |
| ElasticSearch | `SCRAPY_TEST_ES_HOSTS` | `http://localhost:9200` (comma-separated) |
| RabbitMQ | `SCRAPY_TEST_RABBITMQ_URL` | `amqp://localhost:5672/` |
| Kafka | `SCRAPY_TEST_KAFKA_BOOTSTRAP` | `localhost:9092` |
| RocketMQ | `SCRAPY_TEST_ROCKETMQ_NAMESRV` | `localhost:8081` (gRPC proxy, broker started with `--enable-proxy`) |
| Pulsar | `SCRAPY_TEST_PULSAR_URL` | `pulsar://localhost:6650` |
| Amazon SQS | `SCRAPY_TEST_SQS_ENDPOINT` | `http://localhost:4566` (LocalStack) |
| Memcached | `SCRAPY_TEST_MEMCACHED_HOST` | `127.0.0.1` |
| DynamoDB | `SCRAPY_TEST_DYNAMODB_ENDPOINT` | `http://localhost:4566` (LocalStack) |

Run any subset by setting the global gate and the relevant backend vars:

```bash
SCRAPY_TEST_INTEGRATION=1 SCRAPY_TEST_REDIS_URL=redis://localhost:6379/0 \
  uv run pytest tests/integration -m integration -q \
    --allow-hosts=localhost,127.0.0.1,::1
```

Each suite uses UUID-prefixed keys/topics so concurrent runs and leftover data
don't interfere. `SCRAPY_TEST_MONGODB_DB` optionally overrides the database.
The SQS and DynamoDB suites can share one LocalStack endpoint.

For the full local backend matrix, first start the checked-in Compose fixtures:

```bash
docker compose --profile optional -f tests/integration/docker-compose.yml up -d --wait
```

The credentials below are for local fixtures only.

```bash
SCRAPY_TEST_INTEGRATION=1 \
SCRAPY_TEST_REDIS_URL=redis://localhost:6379/0 \
SCRAPY_TEST_MONGODB_URI=mongodb://localhost:27017 \
SCRAPY_TEST_ES_HOSTS=http://localhost:9200 \
SCRAPY_TEST_RABBITMQ_URL=amqp://guest:guest@localhost:5672/ \
SCRAPY_TEST_KAFKA_BOOTSTRAP=localhost:9092 \
SCRAPY_TEST_ROCKETMQ_NAMESRV=localhost:8081 \
SCRAPY_TEST_PULSAR_URL=pulsar://localhost:6650 \
SCRAPY_TEST_MEMCACHED_HOST=127.0.0.1 \
SCRAPY_TEST_SQS_ENDPOINT=http://localhost:4566 \
SCRAPY_TEST_DYNAMODB_ENDPOINT=http://localhost:4566 \
AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_DEFAULT_REGION=us-east-1 \
  uv run pytest tests/integration -m integration -q \
    --allow-hosts=localhost,127.0.0.1,::1

docker compose --profile optional -f tests/integration/docker-compose.yml down -v
```

### Full Python matrix (local)

`poe` tasks run the suite across Python versions (uv fetches the interpreters):

```bash
uv run poe test          # 3.11, 3.12, 3.13, 3.14, 3.14t
uv run poe test-py311    # one version
```

> Note: `poe test-py314t` (free-threaded) runs on 3.14t, but `lxml` (a scrapy
> dependency via `parsel`) re-enables the GIL on import — so it verifies
> interpreter-compat, not GIL-free concurrency. See
> [the June 2026 code review](https://github.com/azwpayne/scrapy-extension/blob/main/docs/08-archive/code-review-2026-06-15.md).

## Quality gates

### Lint, types, and format

```bash
uv run poe check         # read-only Ruff format/lint, strict Pyrefly, and Bandit checks
uv run poe full          # the same checks plus deptry dependency hygiene
uv run poe format-fix    # explicitly rewrite src/, tests/, tools/, and conftest.py
uv run poe lint-fix      # explicitly apply Ruff lint fixes
uv run pyrefly check src # verify the typed public package
uv run bandit -r src -c pyproject.toml # security scan first-party code
uv run poe audit         # deptry: missing/unused/transitive dependency hygiene
```

### Coverage

```bash
uv run pytest --cov=scrapy_extension --cov-report=term-missing
```

### Build

Use a fresh output directory so an older wheel cannot mask a missing build.

```bash
uv lock --check
out=$(mktemp -d)
uv build --out-dir "$out"
uv run --no-sync python tools/verify_dist_manifests.py "$out"
```

[CI workflow](workflows/ci.yml) · [Documentation](../docs/README.md)
