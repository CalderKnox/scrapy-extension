# R95 PLAN

**Preserve the SQS decode error when reporting a failed deletion.**

Isolate only delete-failure diagnostics, retain decode-error causality and direct broker-control behavior, verify, and atomically commit.

[Requirements](R95-sqs-poison-delete-diagnostics-SPEC.md) · [Checklist](R95-sqs-poison-delete-diagnostics-TASK.md)
