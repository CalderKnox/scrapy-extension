# R76 SPEC — Kafka failed candidate cleanup

**Close both Kafka clients without obscuring the original startup failure.**

Kafka failed connection cleanup must detach both candidates, attempt both
closes, and preserve the causal connection error. Direct cleanup retains its
first control exception only after attempting every sibling.

[Plan](R76-kafka-failed-connect-cleanup-PLAN.md) · [Checklist](R76-kafka-failed-connect-cleanup-TASK.md)
