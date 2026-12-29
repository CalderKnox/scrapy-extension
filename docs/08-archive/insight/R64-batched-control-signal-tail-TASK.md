# R64 TASK

**Keep unwritten items available for retry after a flush interruption.**

- [x] Confirm a control exception from `store()` drops the unattempted snapshot tail.
- [x] Restore the tail before propagating any `BaseException`.
- [x] Add a KeyboardInterrupt retry-order regression.
- [x] Verify focused tests (53 passed), Ruff, strict mypy, and full suite before atomically committing R64.

[Requirements](R64-batched-control-signal-tail-SPEC.md) · [Plan](R64-batched-control-signal-tail-PLAN.md)
