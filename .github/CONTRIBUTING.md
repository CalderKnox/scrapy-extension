# Contributing

## Summary

**Start with a test that shows the behavior you want to change.** Run it in
the [locked environment](#development-setup), then choose the checks that
exercise the same boundary as the change.

| Change | What to demonstrate | Where to start |
|---|---|---|
| Runtime logic | The regression fails before the fix and passes afterward without a live service. | [Unit tests](#unit-tests-default--no-live-services-required) |
| Broker behavior | The selected backend actually ran the scenario. A skipped test is not evidence. | [Integration tests](#integration-tests-require-live-backends) |
| Packaging or dependencies | The lock resolves and both artifacts pass the same manifest check as CI. | [Build](#build) |
| Public behavior | The example, migration steps and release notes agree with the tested contract. | [Current documentation](#current-project-documentation) |

Before submitting, run [quality gates](#quality-gates) and check the
[CI lifecycle](#ci-lifecycle) for the commit you intend to ship.

## Development setup

This project uses [uv](https://docs.astral.sh/uv/) for environment and
dependency management.

```bash
uv sync --locked --group test  # exact locked runtime + test deps (creates .venv)
```

Python 3.11+ (`requires-python = ">=3.11"`). The CI matrix tests 3.11–3.14.

## Testing

### Unit tests (default — no live services required)

```bash
uv run pytest                                   # full suite (integration tests skip)
uv run pytest -m "not integration"              # explicitly exclude integration
uv run pytest tests/test_backends.py            # one file
uv run pytest tests/test_backends.py::TestRedisBackend::test_connect_success -v  # one test
```

The unit suite is mock-based (no live backends needed). Pytest runs with `--disable-socket` by default so unit tests cannot accidentally open real network connections; the few loopback-only probes (the Scrapy engine subprocess and Memcached timeout check) explicitly opt in to loopback sockets. Integration runs must keep that boundary and explicitly allow only the loopback brokers with `--allow-hosts=localhost,127.0.0.1,::1`, as shown below.

CI sets `SCRAPY_TEST_FAIL_ON_UNEXPECTED_SKIP=1`. In that mode, unmarked unit
skips and integration runtime/setup skips fail the run. Only benchmark opt-in,
explicit missing-service/configuration, and loopback-bind-unavailable skips
remain allowed. Use the same variable locally when adding tests that must not
silently disappear.
Collection gates match explicit `@pytest.mark.integration` and
`@pytest.mark.benchmark` markers only: a parent directory named `integration`
or `benchmark` is not a keyword gate, so unmarked pure helpers under
`tests/integration` run as unit tests. `SCRAPY_TEST_INTEGRATION` and
`SCRAPY_TEST_FAIL_ON_UNEXPECTED_SKIP` must be exactly `1`; any other value
leaves the gate off, and skip evidence resets at each pytest session.

### Integration tests (require live backends)

Integration tests verify real-backend behavior the mocks cannot — atomicity,
ack/nack delivery semantics, and contract correctness. They are
**skip-by-default** behind two gates: set `SCRAPY_TEST_INTEGRATION=1` to admit
the integration tier, then set the relevant backend variable to select its
service. Without either gate the matching tests skip, so a zero-exit skipped
run is not integration verification.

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

Every published port binds to `127.0.0.1`; the fixtures deliberately use
development-only authentication/TLS settings and must not be exposed beyond the
local machine. The command below selects every service from that Compose file.
The AWS values are LocalStack-only test credentials, not real cloud credentials.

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

**Use `uv run poe full` before submitting a dependency change.** It runs
`poe check` plus `poe audit`. The audit runs deptry in an isolated, locked
environment with the project's runtime dependencies. Installing only the
`audit` group hides transitive imports and can produce false missing-package
reports. This checks imports, not known vulnerabilities.

```bash
uv run poe check         # read-only Ruff format/lint, strict Pyrefly, and Bandit checks
uv run poe full          # the same checks plus deptry dependency hygiene
uv run poe format-fix    # explicitly rewrite src/, tests/, tools/, and conftest.py
uv run poe lint-fix      # explicitly apply Ruff lint fixes
uv run pyrefly check src # verify the typed public package
uv run bandit -r src -c pyproject.toml # security scan first-party code
uv run poe audit         # deptry: missing/unused/transitive dependency hygiene
```

`poe format` and `poe lint` are read-only aliases. Use the `-fix` tasks only
when you intend to rewrite files.

### Coverage

```bash
uv run pytest --cov=scrapy_extension --cov-report=term-missing
```

CI independently enforces **≥95% statement coverage** and **≥91% branch
coverage** on the Python 3.11 lane. The local command reports both metrics;
`tool.coverage.report.fail_under` stays disabled because its combined percentage
would not enforce those two contracts separately. The CI JSON gate and
`tools/evaluate_ci_evidence.py` compare counts by integer cross-multiplication
(`covered * 100 >= total * floor`) so binary floating-point rounding cannot
promote a ratio just below a floor.

### Build

Use a fresh output directory so an older wheel cannot mask a missing build.

```bash
uv lock --check
out=$(mktemp -d)
uv build --out-dir "$out"
uv run --no-sync python tools/verify_dist_manifests.py "$out"
```

The verifier expects one wheel and one source archive for the same version.
Keep runtime code and matching distribution metadata in the wheel. Keep the
sources, test setup, verifier and all evidence files named by the audit policy
in the source archive. If you change the packaging rules, run
`uv run pytest tests/test_packaging_contract.py tests/test_verify_dist_manifests.py`
and follow the [release checks](../docs/05-runbooks/runbook.md#cutting-a-release).

## Continuous integration

### CI pipeline

`.github/workflows/ci.yml` runs the unit suite across Python 3.11–3.14 on
pushes to `main` and every pull request (plus `workflow_dispatch` and the
nightly schedule). Every lane syncs the locked environment against its declared Python
minor and asserts that interpreter before testing. The minimum supported lane
also runs strict pyrefly, Bandit, branch coverage, and an sdist/wheel installation
smoke test. A separate Python 3.12 integration job starts Redis, MongoDB,
ElasticSearch, RabbitMQ, Kafka, RocketMQ, Pulsar, Memcached, and LocalStack
(SQS and DynamoDB), then exercises their live-service suites with localhost
sockets explicitly allowed. RocketMQ uses the pure-Python Apache gRPC client
and requires the broker proxy endpoint (usually `localhost:8081`), not the
legacy NameServer-only port.

The documentation job runs first; the unit matrix, live integration job, and
dependency security scan run in parallel after it. The security scan is skipped
for fork and Dependabot PRs by a full repository-identity check (owner and name);
its retained audit report applies the same machine-checked waiver and is kept
for 14 days.
The serial determinism job runs only on the nightly schedule. Both CI and release
manifest guards (and `pyproject.toml` source exclusions) reject nested virtual
environments (`.venv*`, `venv`) so a local environment inside an included tree
cannot ship in an artifact.

### CI lifecycle

Five sequential gates evaluate the results of those checks:

1. **1 / Test · test results** — require documentation, the unit matrix, and live integration tests.
2. **2 / Verify · build evidence** — verify the retained wheel/sdist hashes and evidence.
3. **3 / Evaluate · quality evidence** — evaluate coverage and benchmark evidence.
4. **4 / Confirm · policy gates** — confirm evaluation, the security scan, artifact provenance, and scheduled determinism results.
5. **5 / Accept · automated acceptance** — automatically accept a successful run.

Coverage JSON, benchmark JSON, packages, and build hashes are retained as an
artifact between gates. A failed required check or gate prevents acceptance.
The security-scan skip on fork and Dependabot PRs and the nightly job's absence
on non-scheduled runs are reported as skips. Acceptance is automated; it does not
require human approval or deploy anything. Benchmark evidence verifies that
measurements ran; it does not impose a performance regression threshold.

## Current project documentation

Use the maintained, tracked documentation rather than workstation notes or
historical audit records:

- [`README.md`](../README.md) — project overview, configuration, and supported
  backend/component behavior.
- [`STABILITY.md`](STABILITY.md) — public API and backend maturity commitments.
- [`docs/05-runbooks/runbook.md`](../docs/05-runbooks/runbook.md) — deployment, monitoring, and incident
  operations.
- [`docs/06-guides/user-guides/migration-guide.md`](../docs/06-guides/user-guides/migration-guide.md) — upgrade and persisted
  backlog migration procedures.
