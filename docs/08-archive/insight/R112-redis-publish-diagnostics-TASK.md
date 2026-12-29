# R112 TASK

**Keep the live Redis connection usable if success logging fails.**

- [x] Re-audit Redis's post-publication diagnostic and candidate cleanup boundaries.
- [x] Preserve published generations through RuntimeError, KeyboardInterrupt, and SystemExit diagnostics.
- [x] Retain real pre-publication and control-error behavior.
- [x] Verify focused tests, Ruff, strict mypy, the full suite, and atomically commit.

[Requirements](R112-redis-publish-diagnostics-SPEC.md) · [Plan](R112-redis-publish-diagnostics-PLAN.md)
