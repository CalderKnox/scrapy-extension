# R105 SPEC

**Keep Memcached cleanup best effort when error reporting fails.**

Memcached normal disconnect and stale private-candidate cleanup keep ordinary close failures best-effort despite diagnostic interruption; direct close controls remain observable.

[Plan](R105-memcached-normal-cleanup-diagnostics-PLAN.md) · [Checklist](R105-memcached-normal-cleanup-diagnostics-TASK.md)
