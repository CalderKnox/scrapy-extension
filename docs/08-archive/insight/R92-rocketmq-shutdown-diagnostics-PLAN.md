# R92 PLAN

**Finish RocketMQ shutdown even if logging fails during cleanup.**

Isolate shutdown diagnostics without changing real control-error semantics, prove abort and direct sibling cleanup, verify, and atomically commit.

[Requirements](R92-rocketmq-shutdown-diagnostics-SPEC.md) · [Checklist](R92-rocketmq-shutdown-diagnostics-TASK.md)
