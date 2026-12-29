# R126 SPEC

**Preserve enqueue and rollback outcomes when telemetry fails.**

Scheduler enqueue and rollback telemetry cannot reclassify already determined success, fallback, or failure results; direct queue, atomic, rollback, and forget controls remain observable.

[Plan](R126-scheduler-enqueue-diagnostics-PLAN.md) · [Checklist](R126-scheduler-enqueue-diagnostics-TASK.md)
