# R67 TASK

**Track signal registrations before attempting them so rollback can undo partial setup.**

- [x] Confirm interrupted partial signal rollback can orphan an ack/nack handler.
- [x] Publish per-attempt ownership and retain failed disconnects for terminal retry.
- [x] Add a registration failure plus rollback KeyboardInterrupt regression.
- [x] Verify focused tests (170 passed), Ruff, strict mypy, and full suite before atomically committing R67.

[Requirements](R67-scheduler-signal-rollback-SPEC.md) · [Plan](R67-scheduler-signal-rollback-PLAN.md)
