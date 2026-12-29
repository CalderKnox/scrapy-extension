# R66 PLAN

**Publish and retire the RocketMQ producer and consumer together.**

Confirm repeated or overlapping RocketMQ connects can overwrite and leak
producer/consumer pairs, serialize the full direct lifecycle with a dedicated
re-entrant lock, preserve the R56 shutdown exception semantics, add sequential
and event-driven concurrency regressions, verify, and atomically commit.

[Requirements](R66-rocketmq-connect-generation-SPEC.md) · [Checklist](R66-rocketmq-connect-generation-TASK.md)
