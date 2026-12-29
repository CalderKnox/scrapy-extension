# R71 SPEC — Elasticsearch failed-publish rollback

**Withdraw the Elasticsearch client if connection setup fails after publication.**

Any Elasticsearch `connect()` failure must leave no published client
generation. If failure occurs after candidate publication, detach only that
candidate, close it best-effort, and preserve the original connection failure
over cleanup errors.

[Plan](R71-elasticsearch-failed-publish-PLAN.md) · [Checklist](R71-elasticsearch-failed-publish-TASK.md)
