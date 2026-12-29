# R91 PLAN

**Close every Kafka client even if logging a cleanup failure is interrupted.**

Isolate failed-close diagnostics, prove sibling teardown and primary-error preservation, verify, and atomically commit.

[Requirements](R91-kafka-abort-diagnostics-SPEC.md) · [Checklist](R91-kafka-abort-diagnostics-TASK.md)
