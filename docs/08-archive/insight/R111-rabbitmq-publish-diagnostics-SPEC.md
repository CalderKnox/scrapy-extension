# R111 SPEC

**Keep the live RabbitMQ connection usable if success logging fails.**

Once a RabbitMQ connection and channel generation is published, its success diagnostic cannot make `connect()` report failure; real construction, publication, and retirement controls remain observable.

[Plan](R111-rabbitmq-publish-diagnostics-PLAN.md) · [Checklist](R111-rabbitmq-publish-diagnostics-TASK.md)
