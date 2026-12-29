# Runbooks

**Check delivery and storage records before retrying a timed-out write.**
The write may already have succeeded. Follow the [operations runbook](runbook.md)
to reconcile the records and decide when to resume.

## Contents

| Situation | First action |
| --- | --- |
| A crawl stalls | [Check worker and broker state](runbook.md#operator-quickstart-five-minute-triage) |
| A write times out | [Identify which operation still owns the work](runbook.md#timeout-ownership) |
| Workers are ready to restart | [Verify recovery](runbook.md#recovery-checks) |
| A deployment is planned | [Check configuration and persisted state](runbook.md#deployment-and-maintenance-preflight) |
| A release is ready | [Follow the release procedure](runbook.md#cutting-a-release) |

## What belongs here

- Build, release, and deployment procedures
- Monitoring, alerting, and on-call procedures
- Incident response and rollback procedures

Keep runbooks actionable: commands first, explanation second. Configuration
and environment lookup tables belong in [07-reference/](../07-reference/).
