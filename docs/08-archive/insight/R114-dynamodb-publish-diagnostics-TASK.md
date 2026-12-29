# R114 TASK

**Keep the live DynamoDB connection usable if success logging fails.**

- [x] Re-audit DynamoDB's post-publication diagnostic and candidate cleanup boundaries.
- [x] Preserve published resources through RuntimeError, KeyboardInterrupt, and SystemExit diagnostics.
- [x] Retain real pre-publication and control-error behavior.
- [x] Verify focused tests, Ruff, strict mypy, the full suite, and atomically commit.

[Requirements](R114-dynamodb-publish-diagnostics-SPEC.md) · [Plan](R114-dynamodb-publish-diagnostics-PLAN.md)
