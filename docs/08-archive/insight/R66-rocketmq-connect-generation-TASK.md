# R66 TASK

**Publish and retire the RocketMQ producer and consumer together.**

- [x] Confirm direct RocketMQ lifecycle calls can replace or orphan a client pair.
- [x] Serialize startup and shutdown, make complete pairs idempotent, and retire one-sided residuals.
- [x] Add repeated-connect, overlapping-connect, and connect/disconnect regressions.
- [x] Verify focused tests (119 passed), Ruff, strict mypy, and full suite before atomically committing R66.

[Requirements](R66-rocketmq-connect-generation-SPEC.md) · [Plan](R66-rocketmq-connect-generation-PLAN.md)
