# R100 SPEC

**Keep buffer monitoring from disrupting batch writes.**

Batched buffer-depth fallback diagnostics after an ordinary monitor failure must not interrupt synchronous storage or terminate the age-flush worker; direct monitor control exceptions remain observable.

[Plan](R100-batched-buffer-depth-diagnostics-PLAN.md) · [Checklist](R100-batched-buffer-depth-diagnostics-TASK.md)
