# R103 SPEC

**Keep DynamoDB cleanup best effort when error reporting fails.**

DynamoDB ordinary normal-close and expired lazy-reap cleanup failures remain best-effort when their diagnostics interrupt; direct SDK control exceptions remain observable.

[Plan](R103-dynamodb-normal-cleanup-diagnostics-PLAN.md) · [Checklist](R103-dynamodb-normal-cleanup-diagnostics-TASK.md)
