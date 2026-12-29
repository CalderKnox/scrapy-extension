# R120 SPEC

**Treat a flush lock timeout as a skipped flush even if the warning fails.**

A bounded batched-store flush-lock timeout remains a successful skip even if its warning handler fails; lock acquisition and storage controls remain observable.

[Plan](R120-batched-timeout-diagnostics-PLAN.md) · [Checklist](R120-batched-timeout-diagnostics-TASK.md)
