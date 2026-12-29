# R129 SPEC

**Keep duplicate and retry decisions independent of monitoring failures.**

Dupefilter graceful misses, linearized reservations/retry decisions, monitor fallbacks, and MemoryFilter LRU/saturation updates retain their semantic results despite diagnostic failure; direct filter, backend, and monitor controls remain observable.

[Plan](R129-dupefilter-diagnostics-PLAN.md) · [Checklist](R129-dupefilter-diagnostics-TASK.md)
