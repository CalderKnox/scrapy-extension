# R45 TASK — Elasticsearch capability isolation and authentication boundary

**Keep Elasticsearch roles in separate indices and validate credentials before connecting.**

- [x] Audit the Elasticsearch settings, backend clear path, and existing
  validation tests.
- [x] Add RED tests for index collisions/blanks, unsafe hosts, incomplete
  authentication, and unverified authenticated TLS.
- [x] Add settings-only isolation and authentication validators.
- [x] Run focused regression tests (515 passed).
- [x] Run Ruff, strict mypy, and the complete test suite (3,885 passed, 43
  skipped).
- [x] Update the insight ledger with final evidence.
- [x] Create the R45 atomic conventional commit.

[Requirements](R45-elasticsearch-isolation-auth-SPEC.md) · [Plan](R45-elasticsearch-isolation-auth-PLAN.md)
