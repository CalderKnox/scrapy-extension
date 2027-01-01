# Documentation

**For a new deployment, verify one Redis crawl before adding workers.**
Start with the [quick start](../README.md#quick-start). For an existing
deployment, read the [migration guide](06-guides/user-guides/migration-guide.md)
first. A new queue name can leave pending requests behind.

## Common paths

| Task | Start here | Then check |
| --- | --- | --- |
| Run a spider | [Runnable examples](../examples/README.md) | [Guides](06-guides/) |
| Choose a backend for each role | [Backend matrix](07-reference/backend-matrix.md) | [Settings and defaults](07-reference/configuration.md) |
| Add workers | [Which strategies share state](../README.md#per-feature-cross-worker-behavior) | [When requests are acknowledged](../README.md#ack-and-durability-matrix) |
| Diagnose a stalled crawl or interrupted shutdown | [Runbook](05-runbooks/runbook.md) | [Recovery checks](05-runbooks/runbook.md#recovery-checks) |
| Upgrade or cut a release | [Changelog](../.github/CHANGELOG.md) | [Migration guide](06-guides/user-guides/migration-guide.md) · [Release runbook](05-runbooks/runbook.md#cutting-a-release) |
| Implement a backend | [Backend interfaces](03-api/backend-interfaces.md) | [Plugin guide](06-guides/developer-guides/backend-plugins.md) |

## Contents

Each section index lists the documents it contains.

| Section | What you'll find |
| --- | --- |
| [00-rfcs/](00-rfcs/) | Proposals for review before implementation |
| [03-api/](03-api/) | Interface contracts, package exports and schemas |
| [04-playbooks/](04-playbooks/) | Step-by-step procedures for recurring tasks |
| [05-runbooks/](05-runbooks/) | Deployment, monitoring and incident response |
| [06-guides/](06-guides/) | Tutorials, migrations and contributor workflows |
| [07-reference/](07-reference/) | Configuration, backend capabilities and terminology |
| [08-archive/ (GitHub only)](https://github.com/azwpayne/scrapy-extension/tree/main/docs/08-archive/) | Superseded documents and project history |

The source distribution excludes the archive, including the
[September 2026 risk review](https://github.com/CalderKnox/scrapy-extension/blob/53b1f8c910219e93d5f154b28a297475fd05378f/docs/08-archive/insight/insight-2026-09-24.md)
and [maintainer plans and review records](https://github.com/CalderKnox/scrapy-extension/tree/53b1f8c910219e93d5f154b28a297475fd05378f/docs/08-archive/insight/).
