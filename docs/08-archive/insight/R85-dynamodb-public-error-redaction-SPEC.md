# R85 SPEC — DynamoDB public SDK diagnostic redaction

**Keep SDK details out of public DynamoDB errors and retain the cause for debugging.**

Public DynamoDB storage errors must expose stable operation and key context
without copying SDK diagnostic text, while retaining the original exception as
the chained cause for trusted diagnostics.

[Plan](R85-dynamodb-public-error-redaction-PLAN.md) · [Checklist](R85-dynamodb-public-error-redaction-TASK.md)
