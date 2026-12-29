# R77 SPEC — SQS candidate publication abort

**Release an SQS client if setup stops before it becomes available.**

An SQS client candidate interrupted after construction but before generation
publication must close best-effort and preserve the primary failure. A fully
published generation remains authoritative and is never treated as a private
candidate.

[Plan](R77-sqs-candidate-abort-PLAN.md) · [Checklist](R77-sqs-candidate-abort-TASK.md)
