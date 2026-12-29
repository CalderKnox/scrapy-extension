# R56 TASK

**Shut down both RocketMQ clients even if one interrupts cleanup.**

- [x] Confirm sibling shutdown leaks in disconnect and partial-connect cleanup.
- [x] Add control-exception regressions and shared shutdown implementation.
- [x] Verify focused tests (111 passed), Ruff, strict mypy, and atomically commit R56.

[Requirements](R56-rocketmq-shutdown-basex-SPEC.md) · [Plan](R56-rocketmq-shutdown-basex-PLAN.md)
