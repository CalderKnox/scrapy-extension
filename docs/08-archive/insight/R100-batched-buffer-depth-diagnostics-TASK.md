# R100 TASK

**Keep buffer monitoring from disrupting batch writes.**

- [x] Audit buffer-depth fallback and age-worker liveness.
- [x] Isolate fallback logger interruption after ordinary monitor errors.
- [x] Preserve direct monitor control-exception propagation.
- [x] Verify focused tests, Ruff, strict mypy, full suite, and atomically commit.

[Requirements](R100-batched-buffer-depth-diagnostics-SPEC.md) · [Plan](R100-batched-buffer-depth-diagnostics-PLAN.md)
