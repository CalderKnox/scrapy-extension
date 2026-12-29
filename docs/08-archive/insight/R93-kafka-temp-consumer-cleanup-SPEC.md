# R93 SPEC

**Report the Kafka queue probe failure even if its temporary consumer fails to close.**

A Kafka queue-length probe failure remains the public outcome even if closing its private temporary consumer raises a control exception; successful probes retain close-control visibility.

[Plan](R93-kafka-temp-consumer-cleanup-PLAN.md) · [Checklist](R93-kafka-temp-consumer-cleanup-TASK.md)
