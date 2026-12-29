# R63 TASK

**Serialize MongoDB connection changes so callers see consistent handles.**

- [x] Confirm direct MongoDB lifecycle calls lack a single-flight ownership boundary.
- [x] Serialize connect, disconnect, and failed-connect retirement with one re-entrant lock.
- [x] Make a fully published client graph idempotent and refresh configuration caches for each new generation.
- [x] Add overlapping-connect and disconnect-mutate-reconnect regressions.
- [x] Verify focused tests (137 passed), Ruff, strict mypy, and full suite before atomically committing R63.

[Requirements](R63-mongodb-connect-generation-SPEC.md) · [Plan](R63-mongodb-connect-generation-PLAN.md)
