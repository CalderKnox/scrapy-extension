# R53 TASK

**Close the RabbitMQ connection even if channel shutdown is interrupted.**

- [x] Confirm sibling resource leak under channel close interruption.
- [x] Add BaseException cleanup regressions and implementation.
- [x] Verify focused tests (93 passed), Ruff, and atomically commit R53.

[Requirements](R53-rabbitmq-close-basex-SPEC.md) · [Plan](R53-rabbitmq-close-basex-PLAN.md)
