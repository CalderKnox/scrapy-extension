# R73 SPEC — Spider lifecycle signal teardown

**Disconnect all spider signal handlers before propagating an interrupt.**

Spider lifecycle signal teardown must attempt every registered handler after a
control exception, then re-raise the first. Registration rollback must retain
the original registration failure even if signal cleanup or logging fails.

[Plan](R73-spider-signal-basex-PLAN.md) · [Checklist](R73-spider-signal-basex-TASK.md)
