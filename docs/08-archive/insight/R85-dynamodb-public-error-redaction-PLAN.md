# R85 PLAN

**Keep SDK details out of public DynamoDB errors and retain the cause for debugging.**

Align store, retrieve, exists, and TTL error messages with the existing delete
boundary, prove SDK diagnostic markers do not cross that boundary, retain error
metadata and causes, verify, and atomically commit.

[Requirements](R85-dynamodb-public-error-redaction-SPEC.md) · [Checklist](R85-dynamodb-public-error-redaction-TASK.md)
