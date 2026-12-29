# R67 SPEC — Scheduler partial signal-registration ownership

**Track signal registrations before attempting them so rollback can undo partial setup.**

Every attempted scheduler ack/nack signal registration must be owned by the
scheduler before the signal manager call. If registration or its rollback
fails, terminal scheduler cleanup must retain and retry the owned handlers,
complete all other teardown phases, and preserve the original registration
failure.

[Plan](R67-scheduler-signal-rollback-PLAN.md) · [Checklist](R67-scheduler-signal-rollback-TASK.md)
