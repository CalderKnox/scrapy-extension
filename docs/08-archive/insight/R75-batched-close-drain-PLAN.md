# R75 PLAN

**Attempt a final batch drain even if waiting for the flusher is interrupted.**

Confirm close can skip final drain after interrupted age-flusher join or a slow
threshold flush, preserve the first failure while acquiring the flush lock
through the close deadline, directly drain the tail, add deterministic
regressions, verify, and atomically commit.

[Requirements](R75-batched-close-drain-SPEC.md) · [Checklist](R75-batched-close-drain-TASK.md)
