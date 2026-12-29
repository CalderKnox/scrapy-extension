# R77 TASK

**Release an SQS client if setup stops before it becomes available.**

- [x] Confirm pre-publication SQS candidates can escape cleanup on interruption.
- [x] Close only unpublished candidates while preserving primary failures.
- [x] Add generation-interrupt, cleanup-priority, and published-identity regressions.
- [x] Verify focused tests (133 passed), Ruff, strict mypy, and full suite before atomically committing R77.

[Requirements](R77-sqs-candidate-abort-SPEC.md) · [Plan](R77-sqs-candidate-abort-PLAN.md)
