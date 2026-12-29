# R111 PLAN

**Keep the live RabbitMQ connection usable if success logging fails.**

Audit RabbitMQ's connection linearization boundary, isolate the post-publication success diagnostic, add BaseException regression coverage, verify the full suite, and atomically commit.

[Requirements](R111-rabbitmq-publish-diagnostics-SPEC.md) · [Checklist](R111-rabbitmq-publish-diagnostics-TASK.md)
