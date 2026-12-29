# R115 TASK

**Return the SQS delivery token even if the capacity warning fails.**

- [x] Confirm the capacity warning runs after successful receive and token creation.
- [x] Preserve receive success through RuntimeError, KeyboardInterrupt, and SystemExit diagnostics.
- [x] Retain the in-flight cap and one-shot warning guard.
- [x] Verify focused tests, Ruff, strict mypy, the full suite, and atomically commit.

[Requirements](R115-sqs-receive-diagnostics-SPEC.md) · [Plan](R115-sqs-receive-diagnostics-PLAN.md)
