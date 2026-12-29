# R74 SPEC — Pulsar child candidate publication

**Close Pulsar clients interrupted between creation and caching.**

Pulsar producer and consumer candidates interrupted after SDK construction but
before cache publication must be closed best-effort. A published handle belongs
to its live generation and must not be closed by stale candidate rollback.

[Plan](R74-pulsar-child-candidate-PLAN.md) · [Checklist](R74-pulsar-child-candidate-TASK.md)
