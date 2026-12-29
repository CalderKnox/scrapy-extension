# R74 PLAN

**Close Pulsar clients interrupted between creation and caching.**

Confirm producer/consumer SDK handles can leak in the construction-to-cache
publication window, track publication ownership, clean only private candidates
without masking control exceptions, add deterministic push/pop regressions,
verify, and atomically commit.

[Requirements](R74-pulsar-child-candidate-SPEC.md) · [Checklist](R74-pulsar-child-candidate-TASK.md)
