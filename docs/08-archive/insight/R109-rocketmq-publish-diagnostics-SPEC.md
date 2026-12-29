# R109 SPEC

**Keep the live RocketMQ connection usable if success logging fails.**

Once RocketMQ producer and consumer startup completes and their generation is published, success diagnostics cannot abort or shut down that live pair; real pre-publication failures retain cleanup.

[Plan](R109-rocketmq-publish-diagnostics-PLAN.md) · [Checklist](R109-rocketmq-publish-diagnostics-TASK.md)
