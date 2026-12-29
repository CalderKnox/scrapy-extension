# R91 SPEC

**Close every Kafka client even if logging a cleanup failure is interrupted.**

Kafka failed-connect cleanup must close every detached sibling and preserve the causal connection failure when ordinary close diagnostics interrupt.

[Plan](R91-kafka-abort-diagnostics-PLAN.md) · [Checklist](R91-kafka-abort-diagnostics-TASK.md)
