# R99 PLAN

**Release storage and the manager even if pipeline shutdown logging fails.**

Isolate the pre-teardown info diagnostic, prove both resources still close, retain existing close error semantics, verify, and atomically commit.

[Requirements](R99-pipeline-close-diagnostics-SPEC.md) · [Checklist](R99-pipeline-close-diagnostics-TASK.md)
