# Reference

**Choose a backend by role before configuring it.** Redis, MongoDB and
ElasticSearch support all three roles. A queue-only broker needs separate
backends for shared duplicate filtering and item storage.

## Contents

| Document | Description |
| -------- | ----------- |
| [Backend matrix](backend-matrix.md) | Bundled backends, capabilities, modes, and optional-install extras. |
| [Configuration reference](configuration.md) | Environment-variable naming, global controls, and per-backend settings. |

## Related

For method signatures and payload formats, see the [API contracts](../03-api/).
Before changing physical keys, check the [migration guide](../06-guides/user-guides/migration-guide.md).
