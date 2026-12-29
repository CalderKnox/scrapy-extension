# R94 SPEC

**Keep connection management independent of logging failures.**

ConnectionManager lifecycle diagnostics must never alter recovery, publication, close, or monitor-callback control flow; genuine backend and monitor control exceptions remain observable.

[Plan](R94-connection-manager-diagnostics-PLAN.md) · [Checklist](R94-connection-manager-diagnostics-TASK.md)
