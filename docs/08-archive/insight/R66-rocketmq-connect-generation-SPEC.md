# R66 SPEC — RocketMQ direct connection generations

**Publish and retire the RocketMQ producer and consumer together.**

RocketMQ's producer and consumer are one lifecycle generation. Direct
`connect()` and `disconnect()` must serialize startup, publication, retirement,
and shutdown. A complete live pair makes a later `connect()` a no-op; a
one-sided residual is retired before a fresh generation is attempted.

[Plan](R66-rocketmq-connect-generation-PLAN.md) · [Checklist](R66-rocketmq-connect-generation-TASK.md)
