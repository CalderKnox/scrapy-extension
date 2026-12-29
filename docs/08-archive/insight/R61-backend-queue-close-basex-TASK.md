# R61 TASK

**Keep queue shutdown, snapshotting and cleanup reachable after an interrupt.**

- [x] Confirm early control exceptions skip snapshot or destructive strategy cleanup.
- [x] Retain the first control exception while completing all close phases.
- [x] Add begin-close and snapshot interruption regressions.
- [x] Verify focused tests (61 passed), Ruff, strict mypy, and atomically commit R61.

[Requirements](R61-backend-queue-close-basex-SPEC.md) · [Plan](R61-backend-queue-close-basex-PLAN.md)
