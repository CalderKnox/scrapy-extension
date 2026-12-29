# R89 SPEC

**Protect unwritten batch entries when monitoring interrupts a write.**

Batched storage must retain every unattempted snapshot entry when post-write monitoring interrupts, and recovery diagnostics must not replace an active backend failure.

[Plan](R89-batched-tail-integrity-PLAN.md) · [Checklist](R89-batched-tail-integrity-TASK.md)
