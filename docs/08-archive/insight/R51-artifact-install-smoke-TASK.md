# R51 TASK

**Test both release archives in clean environments to catch missing dependencies.**

- [x] Confirm wheel-only metadata smoke leaves release install paths untested.
- [x] Add isolated wheel/sdist install-import verification and regression test.
- [x] Verify focused tests (67 passed), Ruff, YAML parsing, and full pytest
  (3,899 passed, 43 skipped); commit atomically.

[Requirements](R51-artifact-install-smoke-SPEC.md) · [Plan](R51-artifact-install-smoke-PLAN.md)
