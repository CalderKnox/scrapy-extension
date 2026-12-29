# R55 TASK

**Attempt every Kafka client close before reporting the first interrupt.**

- [x] Confirm that Kafka disconnect short-circuits sibling closes on `BaseException`.
- [x] Add the all-client cleanup regression and implementation.
- [x] Verify focused tests (98 passed), Ruff, strict mypy, and atomically commit R55.

[Requirements](R55-kafka-close-basex-SPEC.md) · [Plan](R55-kafka-close-basex-PLAN.md)
