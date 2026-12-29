# R71 TASK

**Withdraw the Elasticsearch client if connection setup fails after publication.**

- [x] Confirm post-publication failure can leave an Elasticsearch zombie generation.
- [x] Roll back only the failed generation and preserve its causal error.
- [x] Add post-publication ordinary/control failure regressions.
- [x] Verify focused tests (122 passed), Ruff, strict mypy, and full suite before atomically committing R71.

[Requirements](R71-elasticsearch-failed-publish-SPEC.md) · [Plan](R71-elasticsearch-failed-publish-PLAN.md)
