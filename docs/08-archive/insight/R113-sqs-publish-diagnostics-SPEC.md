# R113 SPEC

**Keep the live SQS connection usable if success logging fails.**

Once an SQS client generation and compatibility mirrors are published, its success diagnostic cannot make `connect()` report failure; genuine construction and publication failures remain observable.

[Plan](R113-sqs-publish-diagnostics-PLAN.md) · [Checklist](R113-sqs-publish-diagnostics-TASK.md)
