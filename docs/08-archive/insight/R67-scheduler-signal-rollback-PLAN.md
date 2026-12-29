# R67 PLAN

**Track signal registrations before attempting them so rollback can undo partial setup.**

Confirm partial signal registration is held only in local state and a control
exception can abort rollback, publish per-handler ownership before each
registration attempt, retain failed rollback entries for terminal cleanup, add
a deterministic retry regression, verify, and atomically commit.

[Requirements](R67-scheduler-signal-rollback-SPEC.md) · [Checklist](R67-scheduler-signal-rollback-TASK.md)
