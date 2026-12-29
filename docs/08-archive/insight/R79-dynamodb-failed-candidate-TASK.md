# R79 TASK

**Preserve the DynamoDB setup error through resource cleanup.**

- [x] Confirm candidate cleanup can mask DynamoDB build/publish failure.
- [x] Preserve causal errors while best-effort closing failed candidates.
- [x] Add build and publish error-priority regressions.
- [x] Verify focused tests (138 passed), Ruff, strict mypy, and full suite before atomically committing R79.

[Requirements](R79-dynamodb-failed-candidate-SPEC.md) · [Plan](R79-dynamodb-failed-candidate-PLAN.md)
