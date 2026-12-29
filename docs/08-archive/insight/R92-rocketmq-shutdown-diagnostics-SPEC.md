# R92 SPEC

**Finish RocketMQ shutdown even if logging fails during cleanup.**

RocketMQ detached-client shutdown must complete every sibling and preserve the causal connect failure when diagnostics after an ordinary shutdown error interrupt.

[Plan](R92-rocketmq-shutdown-diagnostics-PLAN.md) · [Checklist](R92-rocketmq-shutdown-diagnostics-TASK.md)
