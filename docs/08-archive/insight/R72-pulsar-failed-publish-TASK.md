# R72 TASK

**Remove only the Pulsar resources owned by the failed connection attempt.**

- [x] Confirm post-publication Pulsar failure can retain a zombie generation.
- [x] Roll back only the failed generation and preserve its causal error.
- [x] Add post-publication and stale-replacement regressions.
- [x] Verify focused tests (85 passed), Ruff, strict mypy, and full suite before atomically committing R72.

[Requirements](R72-pulsar-failed-publish-SPEC.md) · [Plan](R72-pulsar-failed-publish-PLAN.md)
