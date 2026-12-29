# R74 TASK

**Close Pulsar clients interrupted between creation and caching.**

- [x] Confirm Pulsar child handles can escape before cache publication.
- [x] Close only unpublished producer/consumer candidates and preserve primary failure.
- [x] Add deterministic interrupted push/pop publication regressions.
- [x] Verify focused tests (97 passed), Ruff, strict mypy, and full suite before atomically committing R74.

[Requirements](R74-pulsar-child-candidate-SPEC.md) · [Plan](R74-pulsar-child-candidate-PLAN.md)
