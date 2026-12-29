# R62 PLAN

**Detach all retired registry entries before running cleanup callbacks.**

Confirm forced registry teardown holds stale handles and aborts on control
exceptions, detach under the manager lock and disconnect outside it, add
clear-registry and LRU regressions, verify, and make one atomic commit.

[Requirements](R62-registry-teardown-basex-SPEC.md) · [Checklist](R62-registry-teardown-basex-TASK.md)
