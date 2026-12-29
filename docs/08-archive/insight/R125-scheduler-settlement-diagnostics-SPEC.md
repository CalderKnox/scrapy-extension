# R125 SPEC

**Keep scheduler settlement failures and redelivery tokens visible if logging fails.**

Scheduler ack/nack settlement failures retain their documented `False` and redelivery-token result despite diagnostic failure; direct queue controls remain observable.

[Plan](R125-scheduler-settlement-diagnostics-PLAN.md) · [Checklist](R125-scheduler-settlement-diagnostics-TASK.md)
