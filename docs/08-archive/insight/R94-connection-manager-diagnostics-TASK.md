# R94 TASK

**Keep connection management independent of logging failures.**

- [x] Audit health, reconnect, retry, publication, close, monitor, and over-cap diagnostics.
- [x] Isolate logger-handler exceptions without broadening backend or monitor catches.
- [x] Add lifecycle and real-control-exception regressions.
- [x] Verify focused tests, Ruff, strict mypy, full suite, and atomically commit.

[Requirements](R94-connection-manager-diagnostics-SPEC.md) · [Plan](R94-connection-manager-diagnostics-PLAN.md)
