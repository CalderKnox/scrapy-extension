# R73 TASK

**Disconnect all spider signal handlers before propagating an interrupt.**

- [x] Confirm lifecycle signal teardown can skip a sibling handler.
- [x] Complete teardown and preserve the original registration error.
- [x] Add registration-rollback and sibling-disconnect regressions.
- [x] Verify focused tests (104 passed), Ruff, strict mypy, and full suite before atomically committing R73.

[Requirements](R73-spider-signal-basex-SPEC.md) · [Plan](R73-spider-signal-basex-PLAN.md)
