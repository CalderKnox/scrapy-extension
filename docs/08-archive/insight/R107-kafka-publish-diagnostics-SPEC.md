# R107 SPEC

**Keep the live Kafka connection usable if success logging fails.**

Once Kafka producer and admin clients are published, every success diagnostic across all deployment modes cannot abort that complete generation; real construction failures retain abort cleanup.

[Plan](R107-kafka-publish-diagnostics-PLAN.md) · [Checklist](R107-kafka-publish-diagnostics-TASK.md)
