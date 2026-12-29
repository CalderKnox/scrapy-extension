# R84 PLAN

**Close failed Memcached clients while preserving the probe error.**

Confirm the failed-probe cleanup masks causal exceptions, isolate only that
private-candidate cleanup from normal close semantics, add deterministic
control-signal regressions, verify, and atomically commit.

[Requirements](R84-memcached-failed-candidate-SPEC.md) · [Checklist](R84-memcached-failed-candidate-TASK.md)
