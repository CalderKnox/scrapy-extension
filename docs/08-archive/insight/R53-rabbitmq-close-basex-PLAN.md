# R53 PLAN

**Close the RabbitMQ connection even if channel shutdown is interrupted.**

Add direct close-helper regressions for channel and connection interruptions,
implement first-error cleanup parity with other backends, verify, and make one
atomic commit.

[Requirements](R53-rabbitmq-close-basex-SPEC.md) · [Checklist](R53-rabbitmq-close-basex-TASK.md)
