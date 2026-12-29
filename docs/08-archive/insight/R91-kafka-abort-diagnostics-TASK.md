# R91 TASK

**Close every Kafka client even if logging a cleanup failure is interrupted.**

- [x] Audit failed-connect sibling cleanup and diagnostic control exceptions.
- [x] Preserve causal interrupts while continuing detached-client teardown.
- [x] Verify focused tests, Ruff, strict mypy, full suite, and atomically commit.

[Requirements](R91-kafka-abort-diagnostics-SPEC.md) · [Plan](R91-kafka-abort-diagnostics-PLAN.md)
