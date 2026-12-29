# R60 TASK

**Try every scheduler cleanup step before propagating an interrupt.**

- [x] Confirm a control exception skips later Scheduler teardown actions.
- [x] Make signal, queue, and dupefilter cleanup independent while retaining first error.
- [x] Add signal- and queue-interruption regressions.
- [x] Verify focused tests (34 passed), Ruff, strict mypy, and atomically commit R60.

[Requirements](R60-scheduler-teardown-basex-SPEC.md) · [Plan](R60-scheduler-teardown-basex-PLAN.md)
