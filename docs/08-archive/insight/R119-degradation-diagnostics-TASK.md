# R119 TASK

**Continue retries and fallback handling even if diagnostics fail.**

- [x] Preserve DynamoDB retry progression and contractual StorageError through diagnostics.
- [x] Preserve Elasticsearch and MongoDB logical-expiry results through best-effort cleanup diagnostics.
- [x] Retain direct SDK and retry controls.
- [x] Verify focused tests, Ruff, strict mypy, the full suite, and atomically commit.

[Requirements](R119-degradation-diagnostics-SPEC.md) · [Plan](R119-degradation-diagnostics-PLAN.md)
