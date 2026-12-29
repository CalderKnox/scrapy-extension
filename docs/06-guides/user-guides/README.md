# User Guides

**Plan downtime around changes to persisted data.** Use the
[migration guide](migration-guide.md) to check whether workers will
locate and decode existing requests the same way after the upgrade.

- **Settings only** — validate the new values and restart workers consistently.
- **Keys, snapshots or payload formats** — plan a backup, stop writers and
  verify the backlog before resuming the crawl.
- **Unexpected results** — follow the [recovery checks](../../05-runbooks/runbook.md#recovery-checks).
