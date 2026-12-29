# R55 PLAN

**Attempt every Kafka client close before reporting the first interrupt.**

Confirm the public Kafka disconnect sibling leak, add a deterministic
control-exception regression, implement close-all cleanup, verify, and make
one atomic commit. Keep partial-connect cleanup as the next isolated slice.

[Requirements](R55-kafka-close-basex-SPEC.md) · [Checklist](R55-kafka-close-basex-TASK.md)
