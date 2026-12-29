# R84 SPEC — Memcached failed probe candidate cleanup

**Close failed Memcached clients while preserving the probe error.**

A Memcached client candidate that fails its private `stats()` probe must be
closed best-effort without allowing close-time control exceptions or diagnostics
to replace the probe's causal failure.

[Plan](R84-memcached-failed-candidate-PLAN.md) · [Checklist](R84-memcached-failed-candidate-TASK.md)
