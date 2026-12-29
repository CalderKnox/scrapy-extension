# R84 TASK

**Close failed Memcached clients while preserving the probe error.**

- [x] Audit failed Memcached probe ownership and cleanup semantics.
- [x] Add a silent best-effort private-candidate close path.
- [x] Preserve regular and control-signal probe failures through hostile close paths.
- [x] Verify focused tests, Ruff, strict mypy, full suite, and atomically commit R84.

[Requirements](R84-memcached-failed-candidate-SPEC.md) · [Plan](R84-memcached-failed-candidate-PLAN.md)
