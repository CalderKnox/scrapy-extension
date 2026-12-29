# R114 SPEC

**Keep the live DynamoDB connection usable if success logging fails.**

Once a DynamoDB resource generation is published, its success diagnostic cannot make `connect()` report failure or expose a control signal; genuine construction and publication failures remain observable.

[Plan](R114-dynamodb-publish-diagnostics-PLAN.md) · [Checklist](R114-dynamodb-publish-diagnostics-TASK.md)
