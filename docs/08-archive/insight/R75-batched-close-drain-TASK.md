# R75 TASK

**Attempt a final batch drain even if waiting for the flusher is interrupted.**

- [x] Confirm close can skip buffered data after interrupted join or threshold flush.
- [x] Drain through the close deadline while preserving the first control failure.
- [x] Add interrupted-join and slow-threshold-tail regressions.
- [x] Verify focused tests (55 passed), Ruff, strict mypy, and full suite before atomically committing R75.

[Requirements](R75-batched-close-drain-SPEC.md) · [Plan](R75-batched-close-drain-PLAN.md)
