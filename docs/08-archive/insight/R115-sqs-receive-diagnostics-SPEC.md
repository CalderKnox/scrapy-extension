# R115 SPEC

**Return the SQS delivery token even if the capacity warning fails.**

Once SQS has received a message and created its acknowledgement token, the in-flight-capacity warning cannot make `pop_with_ack()` report failure or lose that token; tracking and broker controls remain observable.

[Plan](R115-sqs-receive-diagnostics-PLAN.md) · [Checklist](R115-sqs-receive-diagnostics-TASK.md)
