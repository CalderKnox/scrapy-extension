# R122 SPEC

**Keep queue recovery and monitoring fallbacks usable when warnings fail.**

Queue snapshot close/startup fallbacks and post-pop monitor fallbacks retain their documented best-effort or completed-result semantics despite logger handler failure; direct strategy, storage, and monitor control exceptions remain observable.

[Plan](R122-queue-fallback-diagnostics-PLAN.md) · [Checklist](R122-queue-fallback-diagnostics-TASK.md)
