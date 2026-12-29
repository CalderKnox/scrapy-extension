# R62 TASK

**Detach all retired registry entries before running cleanup callbacks.**

- [x] Confirm a forced victim teardown can abort registry cleanup on `BaseException`.
- [x] Detach/retire victims before lock-free best-effort disconnect.
- [x] Add clear-registry and LRU interruption regressions.
- [x] Verify focused tests (60 passed), Ruff, strict mypy, and atomically commit R62.

[Requirements](R62-registry-teardown-basex-SPEC.md) · [Plan](R62-registry-teardown-basex-PLAN.md)
