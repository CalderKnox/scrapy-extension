# R56 PLAN

**Shut down both RocketMQ clients even if one interrupts cleanup.**

Confirm both RocketMQ shutdown short-circuits, add disconnect and failed-start
control-exception regressions, centralize detached shutdown behavior, verify,
and make one atomic commit.

[Requirements](R56-rocketmq-shutdown-basex-SPEC.md) · [Checklist](R56-rocketmq-shutdown-basex-TASK.md)
