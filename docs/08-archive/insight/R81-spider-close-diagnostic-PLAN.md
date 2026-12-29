# R81 PLAN

**Finish spider cleanup even when reporting a close error fails.**

Confirm unguarded close diagnostics can skip sibling teardown, isolate logger
control exceptions at component and manager close diagnostics, add a
deterministic regression, verify, and atomically commit.

[Requirements](R81-spider-close-diagnostic-SPEC.md) · [Checklist](R81-spider-close-diagnostic-TASK.md)
