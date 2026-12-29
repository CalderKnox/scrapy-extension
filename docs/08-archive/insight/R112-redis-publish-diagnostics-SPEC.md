# R112 SPEC

**Keep the live Redis connection usable if success logging fails.**

Once a Redis client generation is published, its success diagnostic cannot make `connect()` report failure or expose a control signal; genuine construction and publication failures remain observable.

[Plan](R112-redis-publish-diagnostics-PLAN.md) · [Checklist](R112-redis-publish-diagnostics-TASK.md)
