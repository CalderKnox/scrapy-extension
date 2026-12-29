# R116 SPEC

**Protect RabbitMQ resources and operation results from logging failures.**

RabbitMQ diagnostics cannot either leak a prepared private candidate after a successful QoS call or reclassify a broker-delivered, tokenized message as a failed receive; direct QoS, broker, and tracking controls remain observable.

[Plan](R116-rabbitmq-operation-diagnostics-PLAN.md) · [Checklist](R116-rabbitmq-operation-diagnostics-TASK.md)
