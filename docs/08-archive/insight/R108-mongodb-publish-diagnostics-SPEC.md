# R108 SPEC

**Keep the live MongoDB connection usable if success logging fails.**

Once MongoDB client, database, and collection handles are published, success diagnostics cannot discard or make that complete generation fail; real pre-publication failures retain cleanup.

[Plan](R108-mongodb-publish-diagnostics-PLAN.md) · [Checklist](R108-mongodb-publish-diagnostics-TASK.md)
