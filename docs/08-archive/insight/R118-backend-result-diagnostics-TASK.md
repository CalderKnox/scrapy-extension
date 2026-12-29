# R118 TASK

**Keep backend recovery and readiness results independent of logging.**

- [x] Preserve Redis's orphan-recovery `None` result after successful Lua cleanup.
- [x] Preserve Kafka's topic-ready first publish after cache commit.
- [x] Preserve Pulsar's timeout-empty `None` result.
- [x] Verify focused backend tests, Ruff, strict mypy, the full suite, and atomically commit.

[Requirements](R118-backend-result-diagnostics-SPEC.md) · [Plan](R118-backend-result-diagnostics-PLAN.md)
