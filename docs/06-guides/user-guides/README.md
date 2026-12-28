# User Guides

**Check whether the upgrade changes how workers find or read saved data.**
Use the [migration guide](migration-guide.md) to classify the change before
scheduling downtime.

- **Settings only** — validate the new values and restart workers consistently.
- **Keys, snapshots or payload formats** — plan a backup, stop writers and
  verify the backlog before resuming the crawl.
- **Unexpected results** — follow the [recovery checks](../../05-runbooks/runbook.md#recovery-checks).
