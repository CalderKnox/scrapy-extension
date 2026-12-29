# R79 PLAN

**Preserve the DynamoDB setup error through resource cleanup.**

Confirm failed DynamoDB candidate close can mask build/publish errors, isolate
best-effort aborted-candidate cleanup, add deterministic error-priority
regressions, verify, and atomically commit.

[Requirements](R79-dynamodb-failed-candidate-SPEC.md) · [Checklist](R79-dynamodb-failed-candidate-TASK.md)
