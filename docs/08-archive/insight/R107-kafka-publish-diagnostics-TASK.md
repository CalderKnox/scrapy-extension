# R107 TASK

**Keep the live Kafka connection usable if success logging fails.**

- [x] Audit all four Kafka post-publication success diagnostics.
- [x] Preserve complete generations across RuntimeError, KeyboardInterrupt, and SystemExit diagnostics in every mode.
- [x] Retain real construction/abort behavior.
- [x] Verify focused tests, Ruff, strict mypy, full suite, and atomically commit.

[Requirements](R107-kafka-publish-diagnostics-SPEC.md) · [Plan](R107-kafka-publish-diagnostics-PLAN.md)
