# R57 PLAN

**Preserve the first interrupt while waiting for SQS leases to drain.**

Confirm the detached-client leak during an interrupted lease drain, add a
deterministic interrupted-wait regression, retain the first control exception
through teardown, verify, and make one atomic commit.

[Requirements](R57-sqs-drain-basex-SPEC.md) · [Checklist](R57-sqs-drain-basex-TASK.md)
