# R115 PLAN

**Return the SQS delivery token even if the capacity warning fails.**

Audit the SQS receive-to-token boundary, isolate the post-success capacity diagnostic, add BaseException regression coverage, verify the full suite, and atomically commit.

[Requirements](R115-sqs-receive-diagnostics-SPEC.md) · [Checklist](R115-sqs-receive-diagnostics-TASK.md)
