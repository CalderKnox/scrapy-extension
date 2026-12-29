# R49 TASK — Batched age-flusher start recovery

**Allow another flush attempt if the background thread fails to start.**

- [x] Confirm the stale-thread residual after a start failure.
- [x] Add a deterministic retry regression test.
- [x] Clear the provisional thread on startup failure.
- [x] Verify focused tests (52 passed), Ruff, strict mypy, and full pytest
  (3,893 passed, 43 skipped); atomically commit R49.

[Requirements](R49-flusher-start-SPEC.md) · [Plan](R49-flusher-start-PLAN.md)
