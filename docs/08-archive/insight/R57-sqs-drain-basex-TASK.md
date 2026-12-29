# R57 TASK

**Preserve the first interrupt while waiting for SQS leases to drain.**

- [x] Confirm lease-drain interruption can skip cleanup of a detached SQS client.
- [x] Add interrupted-drain regression and retained-error cleanup implementation.
- [x] Verify focused tests (110 passed), Ruff, strict mypy, and atomically commit R57.

[Requirements](R57-sqs-drain-basex-SPEC.md) · [Plan](R57-sqs-drain-basex-PLAN.md)
