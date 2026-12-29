# R93 TASK

**Report the Kafka queue probe failure even if its temporary consumer fails to close.**

- [x] Audit temporary consumer cleanup against queue-length public errors.
- [x] Preserve failed-probe causes without suppressing successful-close control exceptions.
- [x] Verify focused tests, Ruff, strict mypy, full suite, and atomically commit.

[Requirements](R93-kafka-temp-consumer-cleanup-SPEC.md) · [Plan](R93-kafka-temp-consumer-cleanup-PLAN.md)
