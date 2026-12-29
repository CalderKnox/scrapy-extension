# R65 TASK

**Keep each Elasticsearch client private until it is ready for use.**

- [x] Confirm overlapping direct connects can overwrite or leak a client generation.
- [x] Serialize direct lifecycle calls and publish only fully initialized candidates.
- [x] Add event-driven single-flight and disconnect-serialization regressions.
- [x] Verify focused tests (120 passed), Ruff, strict mypy, and full suite before atomically committing R65.

[Requirements](R65-elasticsearch-connect-generation-SPEC.md) · [Plan](R65-elasticsearch-connect-generation-PLAN.md)
