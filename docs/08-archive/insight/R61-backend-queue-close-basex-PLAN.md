# R61 PLAN

**Keep queue shutdown, snapshotting and cleanup reachable after an interrupt.**

Confirm an interrupted queue-close phase can permanently skip later cleanup,
make all close phases independent while retaining the first control exception,
add deterministic begin-close and snapshot regressions, verify, and make one
atomic commit.

[Requirements](R61-backend-queue-close-basex-SPEC.md) · [Checklist](R61-backend-queue-close-basex-TASK.md)
