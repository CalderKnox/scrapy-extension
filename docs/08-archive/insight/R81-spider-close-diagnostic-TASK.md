# R81 TASK

**Finish spider cleanup even when reporting a close error fails.**

- [x] Confirm logger BaseException can interrupt SpiderMixin sibling teardown.
- [x] Isolate component and manager close diagnostics.
- [x] Add a scheduler-error/logger-interrupt teardown regression.
- [x] Verify focused tests (105 passed), Ruff, strict mypy, and full suite before atomically committing R81.

[Requirements](R81-spider-close-diagnostic-SPEC.md) · [Plan](R81-spider-close-diagnostic-PLAN.md)
