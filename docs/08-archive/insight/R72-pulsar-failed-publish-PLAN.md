# R72 PLAN

**Remove only the Pulsar resources owned by the failed connection attempt.**

Confirm a logging failure after Pulsar publication leaves a zombie client,
make rollback identity/generation guarded, preserve the causal exception during
best-effort cleanup, add deterministic post-publication and stale-cleanup
regressions, verify, and atomically commit.

[Requirements](R72-pulsar-failed-publish-SPEC.md) · [Checklist](R72-pulsar-failed-publish-TASK.md)
