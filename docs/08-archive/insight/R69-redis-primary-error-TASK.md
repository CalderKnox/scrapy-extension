# R69 TASK

**Keep the original Redis connection error visible through cleanup.**

- [x] Confirm Redis candidate close can mask a primary connection interrupt.
- [x] Preserve the primary failure only on the unpublished candidate cleanup path.
- [x] Add a KeyboardInterrupt-versus-SystemExit identity regression.
- [x] Verify focused tests (42 passed), Ruff, strict mypy, and full suite before atomically committing R69.

[Requirements](R69-redis-primary-error-SPEC.md) · [Plan](R69-redis-primary-error-PLAN.md)
