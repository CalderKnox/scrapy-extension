# Security Policy

## Summary

This document is the security contract for `scrapy-extension`. It is written
for downstream operators, integrators, and security researchers who deploy or
audit the package.

- **What it promises:** security fixes land on the **latest published pre-1.0
  release** only, private vulnerability reports receive acknowledged triage
  targets, and the built-in controls below are enforced in code.
- **What to do first:** report vulnerabilities privately — do not open a public
  issue. Use the [GitHub Security Advisory](https://github.com/azwpayne/scrapy-extension/security/advisories/new)
  or email <paynewu0719@gmail.com> with the affected version, a minimal
  reproduction, and the impact.
- **Before relying on a guarantee:** review [Built-in security controls](#built-in-security-controls)
  (redaction boundaries, transport validation, input validation, JSON-only
  serialization, and ack safety) and see [`STABILITY.md`](STABILITY.md) for
  backend maturity tiers.

## Policy and support

### Supported versions

`scrapy-extension` is pre-1.0. Only the **latest published pre-1.0 release**
receives security fixes; support does not continue on older `0.x` minor or patch
releases.

| Version | Supported |
|---|---|
| latest published pre-1.0 release | ✅ |
| older pre-1.0 releases | ❌ |

### Reporting a vulnerability

Please report security issues **privately** — do not open a public issue.

- **GitHub Security Advisory** (preferred): use
  [Report a vulnerability](https://github.com/azwpayne/scrapy-extension/security/advisories/new)
  (private disclosure to the maintainer).
- **Email**: <paynewu0719@gmail.com>

Include: the affected version, a minimal reproduction, and the impact. You'll
receive an acknowledgement and a fix/coordination plan.

### Scope

This policy covers the `scrapy-extension` package itself — its backend
abstractions, connection management, request/item serialization, and Scrapy
component integration.

It does **not** cover the underlying backend client libraries
(`redis`, `pymongo`, `kafka-python-ng`, `pika`, `elasticsearch`,
`rocketmq-python-client`, `pulsar-client`, `boto3`, `pymemcache`) or Scrapy
itself — report those to their respective projects. `scrapy-extension`
uses pydantic `SecretStr` for structured secret fields and redacts sensitive
`ConfigurationError.setting_value` values. Credential-handling bugs in this
package are in scope.

### Response SLA

- **Acknowledgement:** within 3 business days.
- **Initial assessment + severity:** within 7 business days.
- **Fix or mitigation:** target 30 days for `High`/`Critical`, 90 days for
  `Medium`/`Low`. Coordinated disclosure timing is honored on request.

A fix is released on the currently supported pre-1.0 release line; a public
advisory is published alongside the release.

## Built-in security controls

`scrapy-extension` ships with several layers of defense that downstream users
should be aware of. Each is enforced in code; this list exists so operators
can audit and rely on it.

### Credential redaction

Structured password, token, API-key, and AWS-secret fields use Pydantic
`SecretStr`. Selected values extracted for client construction are additionally
wrapped in the internal `_RedactedStr`. These controls have different
boundaries:

| Mechanism | Masked display paths | Paths exposing the underlying secret |
|---|---|---|
| Pydantic `SecretStr` / `SecretBytes` | Structured settings/model display and normal wrapper rendering. `JSONSerializer` rejects the wrappers themselves. | Explicit `get_secret_value()` returns an ordinary string/bytes value that a caller may then pass to JSON persistence. This package never unwraps a wrapper on the request/item JSON path. |
| `_RedactedStr` | `repr(value)`, an `!r` f-string, `%r`, and repr-based container/config display (currently `<redacted>`; the marker is not public API). | `str(value)`, a default/`!s` f-string, `%s`, `format`, concatenation/indexing, and JSON/string serialization. |
| Sensitive `ConfigurationError.setting_value` | The exception domain field is replaced with the stable `***REDACTED***` marker. | Original inputs can still remain in caller traceback frame locals outside the exception's domain fields. Library-owned boundary and settings frames release their argument references on propagation and process-control exceptions. |

`_RedactedStr` must remain string-equivalent so backend SDKs receive the real
credential for authentication. It is not a log sanitizer: direct logging,
formatting, or serialization can expose the value even though a repr-based
configuration dump is masked.

Exception message construction additionally redacts free-text credential
shapes: quoted and unquoted `key=value`/`key: value` assignments for sensitive
names, container-valued sensitive assignments, credential-shaped inline
Basic/Bearer tokens anywhere in a message, AWS access-key IDs (`AKIA`/`ASIA`
plus 16 characters), and JWT-shaped tokens. Auth-scheme matching is linear-time
so long tokens cannot cause quadratic backtracking. Package-authored fixed
diagnostics are allowlisted by exact registered text; any interpolated or
untrusted URL-bearing message is still redacted.

Sensitive mapping keys supplied as `bytes` are recognized without invoking
subclass hooks (exact bytes are decoded as Latin-1 for name classification).
Only exact built-in `str`/`bytes`/numeric values and exact built-in
`SecretStr`/`SecretBytes` wrappers are inspected; hostile subclasses or
metadata probes fail closed to static redacted diagnostics rather than
executing overridden methods. Configuration boundary rebuilds also accept only
exact core Pydantic containers/locations and never introspect hostile
`ValidationError` subclasses. Container-valued sensitive assignments
(`password=[...]`, `token=(...)`, set/dict/list forms) are masked with balanced
scanning, including quoted values and nested containers, while safe sibling
entries in a quoted header/mapping wrapper remain visible. Embedded DSN
credentials and `Authorization`/scheme credential forms are detected and
redacted in free-text messages and exception metadata. Redaction uses the actual
class MRO rather than `isinstance`, so an object with a hostile `__class__`
property is never inspected.

This is defense-in-depth, not a universal no-leak guarantee:

- Bundled URI/DSN validators reject userinfo and credential-bearing query
  options, but caller-owned raw strings can still contain credentials before
  validation. In particular, a MongoDB URI is a plain `str`, so a malformed or
  rejected value can remain in caller variables, logs, or pre-validation
  traceback frames even though the settings model refuses it.
- A caller-owned `dict`, application log, debugger, broker/client diagnostic,
  or third-party traceback is outside the redaction boundary. Repr-based
  display may mask a wrapped value, but these systems may coerce or serialize
  it through an exposing path instead.
- Backends must pass the underlying secret to their SDK to authenticate; SDK
  internals are not controlled by this package.

Prefer discrete `SecretStr` fields when available, avoid credentials inside
URIs, and never log complete settings dictionaries, client kwargs, or DSNs.
Audit `%s`, f-string, formatting, structured-logging, and JSON paths that can
receive SDK-bound credentials. Treat a redacted repr as a convenience, not as
an access-control mechanism.

### TLS / scheme guards

Settings-layer validation guards reject insecure transport configurations at
startup, before any network call, raising `ConfigurationError` with
`setting_name` and `setting_value` context attributes where available. Two rows
are different in kind: SEC-1 is a repr-redaction helper in
`backends/_redaction.py`, and SEC-7 revalidates credentials on the connect
path before client construction.

| Guard | Where | What it catches |
|---|---|---|
| SEC-1 | `backends/_redaction.py` | repr-redaction helper (not a `ConfigurationError` guard): accidental credential exposure in repr-based client-config displays |
| SEC-2 | `settings/mongodb.py` `validate_mongodb_transport_security` | `tls_allow_invalid_certificates=True` in production modes (disables cert verification) |
| SEC-3 | `settings/elasticsearch.py` | credentials sent over cleartext `http://` |
| SEC-4 | `settings/{sqs,dynamodb}.py` `_validate_endpoint_url_scheme` | `endpoint_url` without `http://` or `https://` scheme |
| SV4 | `settings/{mongodb,pulsar,rocketmq,elasticsearch,sqs,dynamodb}.py` | malformed URLs / missing scheme on host fields |
| SV3 | `settings/{kafka,pulsar,redis,mongodb,elasticsearch,sqs,dynamodb}.py` | cross-field auth/transport incoherence — e.g. SASL username without password, TLS cert without key, mismatched auth mode |
| TLS intent | `settings/{redis,kafka,mongodb,rabbitmq,elasticsearch,pulsar}.py` | blank TLS CA/certificate/key paths, blank Elasticsearch `cloud_id`, and certificate material supplied while TLS is disabled; Redis credential checks inspect only exact built-in wrappers and fail closed for custom wrappers without invoking their methods |
| Redis endpoint boundary | `settings/redis.py` | URI/userinfo, path/query/fragment, control/whitespace, malformed DNS/IP, or invalid port in a scalar/node address; raw address is omitted from the error |
| Endpoint grammar | `settings/{_endpoint_validation,_broker_endpoints,redis,mongodb,memcached,rabbitmq,pulsar,sqs,dynamodb}.py` | legacy numeric IPv4 lookalikes including `127.1`, `0177.0.0.1`, `2130706433`, `0x7f.0.0.1`, and bare `0x` labels such as `0x.1`; MongoDB replica/mongos seeds and URI authorities use the same strict seed grammar; rejected addresses are not echoed |
| trusted network | `settings/memcached.py` | non-loopback unauthenticated plaintext without explicit `allow_remote_plaintext=True` acknowledgement |
| SEC-7 | `backends/{sqs,dynamodb}.py` connect path | connect-time AWS credential XOR — half-configured `aws_access_key_id` / `aws_secret_access_key` caught by `validate_aws_credentials` with `ConfigurationError` before client construction |
| AWS config-time | `settings/_aws.py` `validate_aws_credentials` (called by `settings/{sqs,dynamodb}.py` `_validate_aws_credentials_both_or_neither`) | both-or-neither AWS credential enforcement at config time (config-path sibling of SEC-7's connect-path check) |

### Input validation

- Queue / set / index names validated whole-string against
  `^[a-zA-Z0-9._:-]+\Z` (a trailing newline is rejected) using
  `scrapy_extension.core.types.validate_key_name`; import it from that leaf
  module — `backends/base.py` does not re-export it. Names must be exact
  built-in `str` values; string subclasses are rejected without invoking their
  protocol methods, and `max_length` uses the real string length. Memcached
  caps storage keys at the server-side 250-byte ceiling and Elasticsearch caps
  logical names at 256 UTF-8 bytes before I/O.
- Programmatic boolean fields, `Settings.backend_type`, and identity helpers
  require exact built-in types (`bool`, exact `BackendType` or exact registered
  `str`, and exact `str` fields/templates); spoofed `__class__` properties and
  subclasses are rejected without dispatch. A subclass-valued `BOT_NAME` falls
  back to `default`.
- Alternate settings validation entry points (`model_validate()`,
  `model_validate_json()`, and `model_validate_strings()`) use the same
  redacted error boundary and retain no rejected input or raw JSON documents;
  `_secrets_dir` secret-file values use the same canonical scalar grammar as
  environment and dotenv sources.
- Topic names (Kafka) are validated against the stricter whole-string subset
  `^[a-zA-Z0-9._-]+\Z`; physical topic resolution additionally enforces
  Kafka's 1–249 UTF-8 byte limit and excludes `.` and `..`.
- Injection-shaped names are rejected before use.
- Queue `pop()` timeout validation and the Redis, MongoDB, and ElasticSearch
  `push()` priority validators use static `ValueError` text
  (`timeout must be a finite non-negative number` and
  `priority must be a finite non-boolean number`) before I/O and never echo
  rejected values or invoke hostile numeric subclass methods.
- **Callback validation prevents dispatch, not dequeue.** `BackendQueue`
  rejects callback and errback names beginning with `__` before enqueueing.
  On pop, it checks after dequeue or claim but before callback lookup. For a
  malformed delivery with an ack token, it attempts to acknowledge and drop
  the payload rather than redeliver the same invalid request.
  `BackendQueue.push()` also rejects wire-invalid request fields (boolean or
  huge priorities, non-boolean `dont_filter`, non-string flags, malformed
  cookies, and empty callbacks) before enqueueing, matching the pop-side wire
  contract.
- Legacy numeric IPv4 lookalikes (including bare `0x` labels) are rejected by
  endpoint validators before DNS or socket interpretation.
- Scalar and configuration parsers reject hostile numeric bounds without
  invoking comparison hooks, key validation rejects hostile `max_length` bounds,
  and serialization boundaries ignore hostile monitor metadata or missing
  positional arguments.

`BackendQueue` deserialization removes any serialized
`request.meta["_backend_ack_token"]` value and installs only the authoritative
token returned by the backend pop; wire data cannot smuggle or settle an ack
token.

### No code execution on the data path

Serialization is JSON only via `JSONSerializer` (`backends/_json_codec.py`,
re-exported through `backends/base.py`).
Unknown types raise `TypeError` with a clear message rather than being
silently `str()`-ed. There is no `pickle`, `eval`, `exec`, or `marshal` on
the request / item path. Callers who supply a custom `Serializer`
implementation are responsible for its safety. JSON codec rejection diagnostics
use fixed text: duplicate-member errors do not echo keys, non-finite numbers use
a fixed `ValueError`, and `deserialize()` rejects non-`bytes`/`bytearray` input
with a fixed `TypeError`.

JSON serialization is not encryption and redaction wrappers are not a data
classification boundary. `JSONSerializer` fails closed for Pydantic `SecretStr`
and `SecretBytes`: after secret-bearing codec frames unwind, it raises a terminal
`TypeError` whose public fields and library-owned traceback frame locals retain
neither the wrapper, its input container, nor its underlying secret. The caller's
own invocation frame and input remain outside that boundary. Only a
caller-explicit unwrap to an ordinary serializable string or bytes value permits
persistence. Request metadata, callback arguments, items, queue snapshots, and
custom settings may still contain such caller-owned credentials or personal
data. Use authenticated TLS
to every remote backend, backend ACLs scoped to the smallest required
key/topic/index namespace, and encryption at rest (or application-layer
encryption where the backend cannot provide it). Restrict broker and snapshot
access as if it granted access to the crawl's source data.

### Ack safety under concurrency

All five bundled message-queue backends (Kafka, RabbitMQ, Pulsar, SQS, and
RocketMQ) return a token per delivery and support multiple in-flight tokens.
RabbitMQ publishing also enables confirms and mandatory routing, so an
unroutable or negatively acknowledged publish fails instead of being reported
as queued.

The scheduler still refuses `CONCURRENT_REQUESTS > 1` for a third-party backend
that declares `supports_concurrent_ack=False`, unless the operator explicitly
sets `SCRAPY_ACK_UNSAFE_CONCURRENT_REQUESTS=True`. That opt-out accepts possible
loss or duplicate delivery and should not be used as a performance switch.
SQS and RocketMQ tokens are additionally bounded by visibility/invisibility
leases; this package does not renew those leases, so size them above the maximum
pop-to-downloader-response time.

Replacement settlement groups and lifecycle observers retry one rejected
provider Deferred registration. If both registrations are rejected, they fail
closed: the public operation settles, or the source delivery is conservatively
released for redelivery, and the group retires without issuing a second broker
transition.

## Supply-chain notes

Two bundled backends currently carry supply-chain caveats:

- **RocketMQ** — uses Apache `rocketmq-python-client>=5.1.1,<6`, the
  maintained pure-Python gRPC client. The old unmaintained
  `rocketmq-client-python`/native-client risk is no longer part of the
  supported dependency path. RocketMQ is still queue-only: Set/Storage are
  rejected at config time (`ConfigurationError`) and guard classes fail fast if
  the capability gate is bypassed.
- **Memcached** — depends on `pymemcache>=4.0,<5`, whose current release line is
  unmaintained (last release
  2022-10-17). Marked Experimental in [`STABILITY.md`](STABILITY.md);
  tracked as U20.

### TLS dependency floor

The core dependency floor requires `pyasn1>=0.6.5,<0.7`, excluding
CVE-2026-59884/59885/59886 and the later decoder advisories from Scrapy's
service-identity TLS path. At the time of this update, OSV misspells the
package name for CVE-2026-59884, so a clean scanner result for that one
advisory is not sufficient without the explicit version floor.

### Dependency-audit waiver

**Require `Scrapy>=2.20.0,<3` in every deployment.** The
[GitHub advisory](https://github.com/advisories/GHSA-h7wm-ph43-c39p) for
CVE-2017-14158 covers `>=0.7,<2.20.0`. Scrapy 2.20.0 is the first release to
limit memory across all responses by default. Both distribution formats enforce
that floor, and `uv.lock` selects 2.20.0.

**Why CI still needs one exception:** on 2026-12-25, an unfiltered
`uv audit --locked` reported [PYSEC-2017-83](https://osv.dev/vulnerability/PYSEC-2017-83)
for 2.20.0 with no fixed version. The [waiver](audit-waivers.toml) applies only
to that record and the reviewed lock. It cannot authorize 2.19.0 or a future
update without a new review.

- reviewed lock: `scrapy==2.20.0`;
- accountable owner: `@azwpayne`;
- expiry: **2026-12-31** (CI fails on and after this date).

Before applying the advisory ID, CI runs `tools/check_audit_waiver.py`. The
checker rejects missing metadata, malformed advisory-ID or `@owner` grammar,
non-substantive rationale, anything other than exactly one waiver, a lock
version inside the affected range or outside the narrow waived range, multiple
locked versions of the waived package, malformed waiver or fixture field types,
invalid evidence provenance URLs, invalid patch-version or fix-version shapes,
future review dates, evidence fixtures outside `.github/audit-fixtures/`, fixture drift, and
expiry. The checked-in policy is tested against the current UTC date;
negative tests inject dates to exercise expiry deterministically. `uv audit` then
ignores only the ID emitted by the successful checker, so all other findings
remain fatal.

**Retire the exception before 2026-12-31 UTC.** The owner must recheck the
upstream records and run `uv audit --locked` **without** `--ignore`. A passing
filtered audit cannot distinguish an absent advisory from a suppressed one.
The checked-in fixture records the review, not the current upstream status.

If the unfiltered audit is clean, remove the waiver in one coordinated change.
Deleting only the policy entry will break CI:

1. Switch both gating audits and the retained report in `ci.yml` to the
   unfiltered command.
2. Retire the single-waiver check and its evidence requirements together with
   the policy and fixture. Update the sdist manifest guard and contract tests
   so they no longer require the retired files.
3. Verify the unfiltered audit, rebuild both distributions and check their
   manifests before merging. Keep the Scrapy version floor in place.

If the discrepancy persists, renewal requires fresh evidence and a new
atomic commit. Editing the expiry without that review is not an approved
process.

See [`STABILITY.md`](STABILITY.md) for the per-backend maturity tiers.
