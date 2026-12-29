# R85 TASK

**Keep SDK details out of public DynamoDB errors and retain the cause for debugging.**

- [x] Audit all DynamoDB public operation-error paths.
- [x] Remove copied SDK text while retaining error metadata and causes.
- [x] Add ordinary and missing-table diagnostic-marker regressions.
- [x] Verify focused tests, Ruff, strict mypy, full suite, and atomically commit R85.

[Requirements](R85-dynamodb-public-error-redaction-SPEC.md) · [Plan](R85-dynamodb-public-error-redaction-PLAN.md)
