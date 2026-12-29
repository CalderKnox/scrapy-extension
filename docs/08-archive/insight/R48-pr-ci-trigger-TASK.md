# R48 TASK — Pull-request CI admission gate

**Run CI on pull requests so contributors see failures before merge.**

- [x] Confirm workflow/documentation trigger drift.
- [x] Add the PR trigger and a focused workflow-contract regression.
- [x] Run focused tests (66 passed), Ruff, YAML parsing, strict mypy, and full
  pytest (3,892 passed, 43 skipped); commit R48 atomically.

[Requirements](R48-pr-ci-trigger-SPEC.md) · [Plan](R48-pr-ci-trigger-PLAN.md)
