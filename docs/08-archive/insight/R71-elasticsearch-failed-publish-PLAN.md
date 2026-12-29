# R71 PLAN

**Withdraw the Elasticsearch client if connection setup fails after publication.**

Confirm a post-publication control exception leaves a closed client published,
centralize failed-connect rollback with identity-based detach and
primary-error-preserving cleanup, add deterministic post-publication
regressions, verify, and atomically commit.

[Requirements](R71-elasticsearch-failed-publish-SPEC.md) · [Checklist](R71-elasticsearch-failed-publish-TASK.md)
