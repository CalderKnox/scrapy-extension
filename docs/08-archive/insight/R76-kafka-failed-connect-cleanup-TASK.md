# R76 TASK

**Close both Kafka clients without obscuring the original startup failure.**

- [x] Confirm failed Kafka cleanup skips siblings after a control exception.
- [x] Attempt all detached candidates and preserve causal failed-connect errors.
- [x] Add direct and failed-connect control-exception regressions.
- [x] Verify focused tests (128 passed), Ruff, strict mypy, and full suite before atomically committing R76.

[Requirements](R76-kafka-failed-connect-cleanup-SPEC.md) · [Plan](R76-kafka-failed-connect-cleanup-PLAN.md)
