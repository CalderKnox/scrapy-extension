# R60 SPEC — Scheduler full teardown after BaseException

**Try every scheduler cleanup step before propagating an interrupt.**

Scheduler shutdown must attempt every independent teardown action after a
`KeyboardInterrupt`/`SystemExit`: both signal disconnects, queue close, owned
dupefilter close, and manager release. Ordinary cleanup errors remain logged
and suppressed. The first control exception is re-raised only after all
actions and state reset have completed.

[Plan](R60-scheduler-teardown-basex-PLAN.md) · [Checklist](R60-scheduler-teardown-basex-TASK.md)
