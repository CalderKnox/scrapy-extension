# R96 TASK

**Keep Pulsar cleanup best effort when logging an ordinary close failure.**

- [x] Audit ordinary Pulsar cleanup suppression and stale candidate paths.
- [x] Keep logger interruption from altering suppression or QueueError semantics.
- [x] Retain real close control-exception behavior.
- [x] Verify focused tests, Ruff, strict mypy, full suite, and atomically commit.

[Requirements](R96-pulsar-cleanup-diagnostics-SPEC.md) · [Plan](R96-pulsar-cleanup-diagnostics-PLAN.md)
