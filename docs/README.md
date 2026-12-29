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
| Propose a change | [Requests for comments](00-rfcs/) | [Architecture decision records](01-adrs/) |

## Contents

Each section index lists the documents it contains.

| Section | What you'll find |
| --- | --- |
| [00-rfcs/](00-rfcs/) | Proposals for review before implementation |
| [01-adrs/](01-adrs/) | Project-wide architecture decisions and their rationale |
| [02-design/](02-design/) | Components, data flows, diagrams and local design decisions |
| [03-api/](03-api/) | Interface contracts, package exports and schemas |
| [04-playbooks/](04-playbooks/) | Step-by-step procedures for recurring tasks |
| [05-runbooks/](05-runbooks/) | Deployment, monitoring and incident response |
| [06-guides/](06-guides/) | Tutorials, migrations and contributor workflows |
| [07-reference/](07-reference/) | Configuration, backend capabilities and terminology |
| [08-archive/ (GitHub only)](https://github.com/azwpayne/scrapy-extension/tree/main/docs/08-archive/) | Superseded documents and project history |

The source distribution excludes the archive, including the
[September 2026 risk review](https://github.com/azwpayne/scrapy-extension/blob/main/docs/08-archive/insight/insight-2026-09-24.md)
and [maintainer plans and review records](https://github.com/azwpayne/scrapy-extension/tree/main/docs/08-archive/insight/).

## Where does my document go?

Choose the [section](#contents) by what the reader needs to do. For example,
put the exact value of a setting in the reference, the steps to change it in a
playbook, and the recovery procedure if it fails in a runbook. Link between
those documents rather than copying the setting's definition.

### ADRs versus design decisions

Record a project-wide or externally visible commitment in an architecture
decision record (ADR). Keep a local implementation choice in a design note.

| Decision | [ADR](01-adrs/) | [Design note](02-design/01-decisions/) |
| --- | --- | --- |
| Who owns it? | Named decision makers | Design or code author |
| What needs explaining? | Alternatives, consequences and why the project chose this option | Constraints, chosen option and implementation impact |
| How does it change? | Supersede it with another ADR; preserve the original | Update the note, keep a short history and link the governing ADR |

Promote a design note to an ADR if it starts to affect other components,
security, compliance or long-term compatibility. Link the new ADR from the note.

### Conventions

1. Copy the destination directory's `_template.md`. Use one topic per file,
   named `kebab-case.md` or `NNNN-<slug>.md` for RFCs and ADRs.
2. Replace every placeholder. Keep the template's metadata below the title:
   `Status`, `Owner`, `Last reviewed`/`Last updated`, `Related`. Use ISO dates
   (`YYYY-MM-DD`).
3. Add the file to the section's `README.md`. Prefer relative links so readers
   can navigate in a checkout as well as on GitHub.

### Document quality

Use a **pyramid structure** so readers can act on the opening paragraph.

1. **Lead with the answer.** State the decision, outcome or safest first action
   immediately after the metadata.
2. **Group the reasons.** Give each major risk or choice its own heading.
   Use a table when readers need to compare options.
3. **Put evidence next to the claim.** Follow each recommendation with the
   relevant command, test or example. Link to detailed contracts.

For example, open a migration guide with when to stop workers, group changes
by whether they affect saved data, then show how to verify each migration.

Every visible directory under `docs/` needs both `README.md` and `_template.md`,
including nested sections. Before opening a pull request, check links, indexes
and Markdown against [.markdownlint.yaml](../.markdownlint.yaml). The
[CI documentation job](../.github/workflows/ci.yml) checks directory structure,
required ADR/design links and Markdown before any other job runs.
