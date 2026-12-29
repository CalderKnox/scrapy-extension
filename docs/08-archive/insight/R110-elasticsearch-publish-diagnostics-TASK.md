# R110 TASK

**Keep the live Elasticsearch connection usable if success logging fails.**

- [x] Audit Elasticsearch publication and abort boundaries.
- [x] Preserve published clients through RuntimeError, KeyboardInterrupt, and SystemExit diagnostics.
- [x] Retain genuine pre-publication abort cleanup.
- [x] Verify focused tests, Ruff, strict mypy, full suite, and atomically commit.

[Requirements](R110-elasticsearch-publish-diagnostics-SPEC.md) · [Plan](R110-elasticsearch-publish-diagnostics-PLAN.md)
