# R108 TASK

**Keep the live MongoDB connection usable if success logging fails.**

- [x] Audit MongoDB shared post-publication success logging and discard path.
- [x] Preserve published client graphs through RuntimeError, KeyboardInterrupt, and SystemExit diagnostics in all modes.
- [x] Retain genuine pre-publication failure cleanup.
- [x] Verify focused tests, Ruff, strict mypy, full suite, and atomically commit.

[Requirements](R108-mongodb-publish-diagnostics-SPEC.md) · [Plan](R108-mongodb-publish-diagnostics-PLAN.md)
