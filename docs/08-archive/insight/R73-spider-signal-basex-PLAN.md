# R73 PLAN

**Disconnect all spider signal handlers before propagating an interrupt.**

Confirm a control exception skips sibling signal disconnects and can mask a
registration failure, complete every disconnect before re-raising the first,
isolate rollback logging, add deterministic regressions, verify, and atomically
commit.

[Requirements](R73-spider-signal-basex-SPEC.md) · [Checklist](R73-spider-signal-basex-TASK.md)
