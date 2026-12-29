# R68 TASK

**Report the RabbitMQ connection failure even when cleanup also fails.**

- [x] Confirm candidate close can mask the original RabbitMQ publish failure.
- [x] Preserve the causal failure while still attempting candidate cleanup.
- [x] Add a KeyboardInterrupt-versus-SystemExit identity regression.
- [x] Verify focused tests (123 passed), Ruff, strict mypy, and full suite before atomically committing R68.

[Requirements](R68-rabbitmq-primary-error-SPEC.md) · [Plan](R68-rabbitmq-primary-error-PLAN.md)
