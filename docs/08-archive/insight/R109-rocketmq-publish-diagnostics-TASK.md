# R109 TASK

**Keep the live RocketMQ connection usable if success logging fails.**

- [x] Audit RocketMQ construction abort and generation-publication boundaries.
- [x] Isolate RuntimeError, KeyboardInterrupt, and SystemExit success diagnostics after publication.
- [x] Retain construction/startup failure cleanup.
- [x] Verify focused tests, Ruff, strict mypy, full suite, and atomically commit.

[Requirements](R109-rocketmq-publish-diagnostics-SPEC.md) · [Plan](R109-rocketmq-publish-diagnostics-PLAN.md)
