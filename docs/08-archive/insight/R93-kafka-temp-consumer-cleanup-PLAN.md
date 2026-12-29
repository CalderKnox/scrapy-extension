# R93 PLAN

**Report the Kafka queue probe failure even if its temporary consumer fails to close.**

Separate failure and success cleanup semantics, retain causal QueueError identity and successful close-control behavior, verify, and atomically commit.

[Requirements](R93-kafka-temp-consumer-cleanup-SPEC.md) · [Checklist](R93-kafka-temp-consumer-cleanup-TASK.md)
