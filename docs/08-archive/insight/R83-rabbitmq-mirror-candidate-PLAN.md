# R83 PLAN

**Release the RabbitMQ channel and connection if a startup warning interrupts setup.**

Confirm mirrored candidate warning can interrupt before outer ownership and
leak handles, clean the private pair best-effort, add a deterministic warning
interruption regression, verify, and atomically commit.

[Requirements](R83-rabbitmq-mirror-candidate-SPEC.md) · [Checklist](R83-rabbitmq-mirror-candidate-TASK.md)
