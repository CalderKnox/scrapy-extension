# R129 TASK

**Keep duplicate and retry decisions independent of monitoring failures.**

- [x] Preserve graceful misses and linearized Dupefilter decisions through diagnostics.
- [x] Preserve MemoryFilter LRU replacement and saturation insertion semantics.
- [x] Retain direct filter, backend, and monitor controls.
- [x] Verify focused tests, Ruff, strict mypy, full suite, and atomically commit.

[Requirements](R129-dupefilter-diagnostics-SPEC.md) · [Plan](R129-dupefilter-diagnostics-PLAN.md)
