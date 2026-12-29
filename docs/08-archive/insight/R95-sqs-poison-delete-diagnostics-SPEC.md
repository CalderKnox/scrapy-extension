# R95 SPEC

**Preserve the SQS decode error when reporting a failed deletion.**

An SQS malformed-body decode failure remains the public pop failure when ordinary poison-message delete cleanup and its diagnostics fail; direct broker control exceptions remain observable.

[Plan](R95-sqs-poison-delete-diagnostics-PLAN.md) · [Checklist](R95-sqs-poison-delete-diagnostics-TASK.md)
