# R70 TASK

**Manage the Kafka producer and admin client as one connection.**

- [x] Confirm Kafka direct connect/disconnect calls lack a generation boundary.
- [x] Serialize generation lifecycle and retire one-sided residuals before reconnecting.
- [x] Add repeated-connect, overlapping-connect, and connect/disconnect regressions.
- [x] Verify focused tests (125 passed), Ruff, strict mypy, and full suite before atomically committing R70.

[Requirements](R70-kafka-connect-generation-SPEC.md) · [Plan](R70-kafka-connect-generation-PLAN.md)
