# R82 SPEC — Scheduler close diagnostic isolation

**Keep logging failures from interrupting scheduler shutdown.**

Scheduler close diagnostics must never prevent signals, queue, dupefilter, or
manager teardown. Real close control exceptions retain their existing first
error semantics after all cleanup phases are attempted.

[Plan](R82-scheduler-close-diagnostic-PLAN.md) · [Checklist](R82-scheduler-close-diagnostic-TASK.md)
