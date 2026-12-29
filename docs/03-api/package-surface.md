# Public Package Surface

- **Status:** active
- **Owner:** scrapy-extension maintainers
- **Version:** unversioned
- **Last reviewed:** 2026-12-26
- **Related:** [stability tiers](../../.github/STABILITY.md), [backend interfaces](backend-interfaces.md)

**Import core types from the package root.** Install a backend’s optional
dependencies before loading its client. The registry can describe available
backends without loading their SDKs.

## At a glance

- **Guarantee:** core imports, settings and mode enums need **no** optional
  backend SDK. Install the matching extra before importing a backend class.
  RocketMQ checks for its SDK later, at `connect()`.
  See [import mechanics](#import-mechanics) for errors and install commands.

### How do backends load and connect?

- **Registry limits:** descriptors store dotted class/settings paths as strings
  and importing the registry loads no backend module; entry-point names must
  match `^[a-z][a-z0-9_]*\Z`; invalid or conflicting third-party registrations
  are skipped or rejected without blocking bundled backends.
- **Connection management:** `ConnectionManager(backend_type, settings=None)` is
  a shared pool keyed by `backend_type:settings_digest`; a capability mismatch
  fails fast with `NotImplementedError`. `resolve_backend_config()` chooses the
  backend from Scrapy per-component, Scrapy global, environment per-component,
  environment global, then `redis`.

### Which errors and exports are stable?

- **Error family:** every backend-path exception derives from `BackendError`
  (`FilterFull` derives from `RuntimeError` and is not a `BackendError`).
  `*OutcomeIndeterminateError` subclasses mark mutations that may have
  committed; `ConfigurationError` carries redacted `.setting_name` and
  `.setting_value`; sensitive context attributes are redacted before the
  exception is built.
- **Compatibility limit:** the eager and lazy tables below are the supported
  import surface; private (`_`-prefixed) modules, registry internals, and
  concrete SDK clients are not compatibility promises.

What `import scrapy_extension` guarantees. Public surface is determined by the
owning namespace — names in a package's or subpackage's `__all__`, plus fully
qualified symbols explicitly listed in
[STABILITY.md](../../.github/STABILITY.md), which also assigns each name a
stability tier.

## Import mechanics

**Install the extra, not a package guessed from an import name.** For example,
`KafkaBackend` imports `kafka`, but the `kafka` extra installs `kafka-python-ng`.
Replace `<extra>` with a name from the lazy exports table and `<version>` with
the downloaded version. The project is not published to PyPI.

- Source checkout: `pip install -e '.[<extra>]'`
- Downloaded GitHub Release wheel: `pip install './scrapy_extension-<version>-py3-none-any.whl[<extra>]'`

| Operation | With the SDK missing |
|---|---|
| `import scrapy_extension`, `dir(scrapy_extension)` or access to a settings class or enum | Succeeds without importing a backend SDK. |
| Import a backend class other than `RocketMQBackend` | Raises `ImportError` with the matching install commands. |
| Import `RocketMQBackend`, then call `connect()` | The import succeeds. The connection raises `BackendConnectionError` naming `rocketmq-python-client`. |

Core contracts, components, dedup filters and strategies, monitoring, and the
exception hierarchy load eagerly. Backend classes, settings and enums resolve on
first attribute access through module `__getattr__` (PEP 562). Internal import
failures propagate with their original chain rather than becoming install hints.
`scrapy_extension.__version__` reads installed distribution metadata and falls
back to `"0.0.0"` when the package is not installed.

## Eager exports

| Group | Names |
| ----- | ----- |
| Interfaces | `Backend`, `QueueBackend`, `SetBackend`, `StorageBackend`, `Serializer`, `JSONSerializer`, `BackendType` |
| Components | `BackendScheduler`, `BackendDupeFilter`, `BackendPipeline`, `BackendQueue`, `BackendSpiderMixin` |
| Connection | `ConnectionManager`, `resolve_backend_config` |
| Configuration | `Settings` |
| Dedup filters & strategies | `MembershipFilter`, `MemoryMembershipFilter`, `SetMembershipFilter`, `BloomMembershipFilter`, `CuckooMembershipFilter`, `FilterFull`, `DedupeStrategy`, `build_membership_filter` |
| Monitoring | `Monitor`, `NullMonitor`, `ScrapyStatsMonitor` |
| Exceptions | `BackendError`, `BackendConnectionError`, `BackendOperationTimeout`, `ConfigurationError`, `QueueError`, `QueueOutcomeIndeterminateError`, `SerializationError`, `SetOutcomeIndeterminateError`, `StorageBackpressureError`, `StorageError`, `StorageOutcomeIndeterminateError` |

Component construction contracts (which factory each component provides) are
tabulated in the [project README](../../README.md).

## Lazy exports by extra

Each backend contributes a backend class, a settings class, and a mode enum;
Kafka and SQS additionally export a topic/queue name-generation enum.

| Extra | Lazy names |
| ----- | ---------- |
| `dynamodb` | `DynamoDBBackend`, `DynamoDBSettings`, `DynamoDBMode` |
| `elasticsearch` | `ElasticSearchBackend`, `ElasticSearchSettings`, `ElasticSearchMode` |
| `kafka` | `KafkaBackend`, `KafkaSettings`, `KafkaMode`, `KafkaTopicNameGeneration` |
| `memcached` | `MemcachedBackend`, `MemcachedSettings`, `MemcachedMode` |
| `mongodb` | `MongoDBBackend`, `MongoDBSettings`, `MongoDBMode` |
| `pulsar` | `PulsarBackend`, `PulsarSettings`, `PulsarMode` |
| `rabbitmq` | `RabbitMQBackend`, `RabbitMQSettings`, `RabbitMQMode` |
| `redis` | `RedisBackend`, `RedisSettings`, `RedisMode` |
| `rocketmq` | `RocketMQBackend`, `RocketMQSettings`, `RocketMQMode` |
| `sqs` | `SqsBackend`, `SqsSettings`, `SqsMode`, `SqsQueueNameGeneration` |

## Backend registry

`scrapy_extension.backends.registry` holds one descriptor table plus
entry-point discovery for third-party backends:

- `BackendDescriptor` — frozen dataclass of `backend_type: str`,
  `backend_cls_path: str`, `settings_cls_path: str`, and
  `capabilities: frozenset[str]` (subset of `{"queue", "set", "storage"}`).
  Class fields are dotted-path **strings**, never imported classes — building
  the registry imports no backend module.
- `get_registry()` — memoized merged table (bundled + discovered
  entry-points); returns a fresh copy on every call. Bundled descriptors win
  name conflicts with a warning; two third-party plugins claiming one name are
  both rejected; a broken registration callable is skipped and logged.
  Discovery is single-flight under concurrency.
- `get_descriptor(backend_type)` — the descriptor, or `ConfigurationError`
  whose message lists bundled keys only (installed plugin metadata is not
  disclosed on the error path). Accepts a `BackendType` member.
- `has_capability(backend_type, capability)` — predicate returning `False`
  (never raising) for unknown backends; a non-string or string-subclass
  capability also returns `False` without invoking subclass methods.

Descriptor validation is intentionally strict: entry-point names must match
`^[a-z][a-z0-9_]*\Z`; the registration callable must return a
`BackendDescriptor`; class/settings paths must be non-empty dotted strings; and
`capabilities` must be a (possibly empty) subset of `queue`, `set`, and `storage`. Invalid or
broken third-party registrations are skipped with a diagnostic so a bad plugin
cannot prevent bundled backends from loading. `get_registry()` returns a copy,
so mutating its result does not alter the memoized registry.

Entry-point registration (group `scrapy_extension.backends`, name pattern
`^[a-z][a-z0-9_]*\Z`) is **Experimental**; the authoring contract is
[Backend Plugins](../06-guides/developer-guides/backend-plugins.md).

## Connection management

`scrapy_extension.backends.connectors` — constructed as
`ConnectionManager(backend_type, settings=None)`:

- `ConnectionManager` — **Stable** shared pool keyed by
  `backend_type:settings_digest`; every `get_manager()` acquisition requires
  exactly one `close()` release.
- Component accessors `get_queue_backend()` / `get_set_backend()` /
  `get_storage_backend()` return the interface objects; a capability mismatch
  fails fast with `NotImplementedError` (see the capability matrix in
  [Backend Interfaces](backend-interfaces.md)).
- `resolve_backend_config(settings, type_key, settings_key, *,
  required_capabilities=None, component_name="")` — **Stable** fully qualified
  import used by all component factories. Backend-type precedence: Scrapy
  per-component, Scrapy global, environment per-component, environment global,
  then `"redis"`. An empty `SCRAPY_BACKEND_TYPE` counts as unset.
- **Experimental** additions: `acquire_lease()` / `ConnectionManagerLease` /
  `release_manager_acquire()`, and `apply_scrapy_breaker_policy()`.

## Error hierarchy

Every backend-path exception in this hierarchy derives from `BackendError`, so
`except BackendError` catches all backend-path failures uniformly. (`FilterFull`,
exported for membership-filter capacity, derives from `RuntimeError` and is not
a `BackendError`.)

```text
BackendError
├── BackendOperationTimeout          .operation, .timeout
├── BackendConnectionError           .backend_type, .message
│   └── SetOutcomeIndeterminateError
├── QueueError                       .queue_name, .operation
│   └── QueueOutcomeIndeterminateError
├── StorageError                     .operation, .key
│   ├── StorageOutcomeIndeterminateError
│   └── StorageBackpressureError     fixed message; item was never accepted
├── SerializationError               .data (None on terminal failures), .serializer
└── ConfigurationError               .setting_name, .setting_value
```

- Context attributes are redacted before the exception is built; sensitive
  values never survive on the exception object. The redaction registry covers
  password, secret, token, credential, API-key, access/secret-key, pass/pwd,
  header/cookie, and URI/URL name fragments, with small context-specific
  exemptions.
- `*OutcomeIndeterminateError` subclasses mean a mutation *may* have committed
  before its response was lost — callers must reconcile, not retry blindly.
- `ConfigurationError.setting_value` is automatically redacted to
  `***REDACTED***` when the value is a `SecretStr`/`SecretBytes` or the
  setting name contains a sensitive fragment. Only exact built-in strings,
  bytes, numbers, and exact secret wrappers are inspected; sensitive mapping
  keys supplied as bytes are recognized, while hostile subclasses, metadata
  probes, and boundary frames fail closed and release their argument references
  on propagation and control-flow exceptions.
- Configuration failures split by source: direct explicit-argument
  settings-model construction raises pydantic `ValidationError` for field
  bounds/enum violations, and scalar-grammar failures on float fields (other
  than Memcached timeouts) and base `Settings` integer fields also surface as
  redacted `ValidationError`; `ConfigurationError` covers cross-field,
  capability, unknown-name, boolean/backend-integer scalar-grammar, and
  malformed environment-scalar failures (including an unknown
  `SCRAPY_BACKEND_TYPE`). Environment-scalar failures carry
  `setting_name=<model field>` and `setting_value=None`. Component and
  connection-manager startup rebuild both families as `ConfigurationError` with
  redacted diagnostics. `model_validate()`, `model_validate_json()`, and
  `model_validate_strings()` share this redacted error boundary; rejected input
  and raw JSON documents do not survive on the error object or package frames.
  `model_validate(..., from_attributes=True)` enforces the programmatic
  exact-scalar grammar and redacts attribute-access failures, while mapping
  input keeps the mapping grammar.
- Terminal backend operation boundaries scrub driver/input text and the
  original exception chain (`__cause__`/`__context__` are unset); use protected
  telemetry when provider diagnostics are required.

### Compatibility rule

The names listed in the eager and lazy tables are the supported import
surface. Private (`_`-prefixed) modules, registry internals, and concrete SDK
clients are not compatibility promises. Additive exports are allowed; removal
or incompatible change to a Stable symbol requires a deprecation path recorded
in `.github/STABILITY.md`.
