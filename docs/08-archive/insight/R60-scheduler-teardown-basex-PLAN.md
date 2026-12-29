# R60 PLAN

**Try every scheduler cleanup step before propagating an interrupt.**

Confirm scheduler teardown short-circuiting, isolate each cleanup action while
retaining the first control exception, add signal- and queue-interruption
regressions, verify, and make one atomic commit.

[Requirements](R60-scheduler-teardown-basex-SPEC.md) · [Checklist](R60-scheduler-teardown-basex-TASK.md)
