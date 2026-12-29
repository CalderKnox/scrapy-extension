# R76 PLAN

**Close both Kafka clients without obscuring the original startup failure.**

Confirm producer close can skip admin cleanup and mask connect failure, make
failed cleanup attempt all detached handles while suppressing secondary control
errors, add identity regressions, verify, and atomically commit.

[Requirements](R76-kafka-failed-connect-cleanup-SPEC.md) · [Checklist](R76-kafka-failed-connect-cleanup-TASK.md)
