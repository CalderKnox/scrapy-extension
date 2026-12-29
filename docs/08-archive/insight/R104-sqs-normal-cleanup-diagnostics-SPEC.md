# R104 SPEC

**Keep SQS disconnect best effort when error reporting fails.**

SQS normal disconnect keeps ordinary close failures best-effort when their diagnostic logger interrupts; direct close control exceptions remain observable after detach.

[Plan](R104-sqs-normal-cleanup-diagnostics-PLAN.md) · [Checklist](R104-sqs-normal-cleanup-diagnostics-TASK.md)
