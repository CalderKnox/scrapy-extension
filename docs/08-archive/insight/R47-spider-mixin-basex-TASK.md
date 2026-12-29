# R47 TASK — Spider mixin BaseException-safe backend teardown

**Release the shared manager even if a spider component interrupts shutdown.**

- [x] Confirm the lifecycle leak and affected cleanup ordering.
- [x] Add process-control exception regression tests.
- [x] Make component and manager teardown BaseException-safe.
- [x] Run focused tests (102 passed), Ruff, strict mypy, and full pytest
  (3,891 passed, 43 skipped).
- [x] Record evidence and create the atomic R47 commit.

[Requirements](R47-spider-mixin-basex-SPEC.md) · [Plan](R47-spider-mixin-basex-PLAN.md)
