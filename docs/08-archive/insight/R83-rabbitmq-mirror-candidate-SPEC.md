# R83 SPEC — RabbitMQ mirrored candidate warning abort

**Release the RabbitMQ channel and connection if a startup warning interrupts setup.**

A RabbitMQ mirrored-queue candidate that has not returned to outer publication
must close channel and connection if diagnostics raise a control exception,
while preserving that causal exception.

[Plan](R83-rabbitmq-mirror-candidate-PLAN.md) · [Checklist](R83-rabbitmq-mirror-candidate-TASK.md)
