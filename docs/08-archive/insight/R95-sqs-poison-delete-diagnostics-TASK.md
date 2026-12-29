# R95 TASK

**Preserve the SQS decode error when reporting a failed deletion.**

- [x] Audit malformed-body delete cleanup and error precedence.
- [x] Preserve decode QueueError through ordinary delete diagnostic interruption.
- [x] Retain direct broker control-exception visibility.
- [x] Verify focused tests, Ruff, strict mypy, full suite, and atomically commit.

[Requirements](R95-sqs-poison-delete-diagnostics-SPEC.md) · [Plan](R95-sqs-poison-delete-diagnostics-PLAN.md)
