# R99 SPEC

**Release storage and the manager even if pipeline shutdown logging fails.**

Pipeline close must release storage strategy and ConnectionManager even if the pre-teardown close diagnostic interrupts.

[Plan](R99-pipeline-close-diagnostics-PLAN.md) · [Checklist](R99-pipeline-close-diagnostics-TASK.md)
