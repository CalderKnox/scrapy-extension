# Documentation

Start here. This directory holds everything beyond the [project README](../README.md)
— proposals, decisions, design, API contracts, reference, and operational material
— organized in lifecycle order. Pick the row that matches your job in the
shortest-path table below; each section README then links to the documents in
that section.

## Common paths

| If you are... | Start with |
| --- | --- |
| New to the project | [Guides](06-guides/) and the [runnable examples](../examples/README.md) |
| Integrating a backend | [Backend interfaces](03-api/backend-interfaces.md), [configuration reference](07-reference/configuration.md), and [backend matrix](07-reference/backend-matrix.md) |
| Operating a deployment | [Runbook](05-runbooks/runbook.md) |
| Upgrading an existing deployment | [Migration guide](06-guides/user-guides/migration-guide.md) |
| Writing a backend plugin | [Plugin guide](06-guides/developer-guides/backend-plugins.md) |
| Proposing an architectural change | [RFCs](00-rfcs/) and [ADRs](01-adrs/) |

## Contents

Directories are numbered in lifecycle order — from proposing a change to
operating the built system:

| Directory                      | Purpose                                            |
| ------------------------------ | -------------------------------------------------- |
| [00-rfcs/](00-rfcs/)           | Proposals for significant changes, open for review |
| [01-adrs/](01-adrs/)           | Architecture decision records (ADRs)               |
| [02-design/](02-design/)       | System design: components, diagrams, data flows    |
| [03-api/](03-api/)             | API contracts and schema reference                 |
| [04-playbooks/](04-playbooks/) | How-to guides for recurring tasks                  |
| [05-runbooks/](05-runbooks/)   | Operational procedures: deploy, monitor, respond   |
| [06-guides/](06-guides/)       | Developer, user, and tutorial guides               |
| [07-reference/](07-reference/) | Reference material: glossary, configuration        |
| [08-archive/ (GitHub archive)](https://github.com/azwpayne/scrapy-extension/tree/main/docs/08-archive/) | Superseded and historical documents |

Each visible documentation directory has a `README.md` describing what
belongs there and a local `_template.md` scaffold to copy when creating a
document. Templates are
directory-specific, but use the same metadata order, heading style, and
placeholder conventions.

To add a document: choose the section using the table below, copy that
section's `_template.md`, replace every placeholder, then add the new file to
the section README. Keep links relative so the docs remain usable in a source
checkout and on GitHub. Run the documentation checks locally before opening a
pull request (the same checks run first in `.github/workflows/ci.yml`).

The September 2026 risk review is archived in the
[GitHub-only archive](https://github.com/azwpayne/scrapy-extension/blob/main/docs/08-archive/insight/insight-2026-09-24.md).
Maintainer execution history — round-based SPEC/PLAN/TASK records and the
insight ledger — lives in the
[archive directory on GitHub](https://github.com/azwpayne/scrapy-extension/tree/main/docs/08-archive/insight/);
archived files are excluded from the release sdist.

## Conventions

- One topic per file, named in `kebab-case.md`; RFCs and ADRs use
  `NNNN-<slug>.md` numbering.
- Follow the document's section template metadata block directly below the
  title (`Status`, `Owner`, `Last reviewed`/`Last updated`, `Related`). Use ISO
  dates (`YYYY-MM-DD`) and links rather than copied text.
- Every directory is indexed by its `README.md`, which GitHub renders
  automatically when browsing; `_template.md` files are scaffolds, not
  documents.
- Prefer linking from prose over duplicating content.

## Document quality

Every directory must contain both `README.md` and `_template.md`. The
documentation job in `.github/workflows/ci.yml` runs before every other CI job
and lints Markdown with
[.markdownlint.yaml](../.markdownlint.yaml).

`README.md` is mandatory at the second and third directory levels under
`docs/` (`docs/<section>/` and `docs/<section>/<subsection>/`). These indexes
are the navigation contract. Deeper directories follow the same convention
when they exist; this tree stops at the third level.

## ADRs versus design decisions

These are complementary records with different levels of authority:

| Use | `01-adrs/` | `02-design/01-decisions/` |
| --- | --- | --- |
| Scope | Cross-cutting or externally visible architecture | Local implementation or component trade-off |
| Authority | Durable project decision with named deciders | Working design note owned by the design/code author |
| Change policy | Append a superseding ADR; do not rewrite history | Update the note as the design evolves, keeping a short history |
| Required context | Alternatives, consequences, and governance rationale | Constraints, chosen option, and implementation impact |
| Relationship | May be linked from design docs | Link to the governing ADR when one exists |

If a design note gains cross-cutting impact, security or compliance weight, or
a long-lived compatibility promise, promote it to an ADR and leave a link in
the original note. An ADR should not record a transient choice that is only
relevant to one module.

## Where does my document go?

| You want to...                                   | Put it in       |
| ------------------------------------------------ | --------------- |
| Propose a significant change before building it  | `00-rfcs/`      |
| Record a decision that was made                  | `01-adrs/`      |
| Describe how the system works                    | `02-design/`    |
| Pin down an interface, schema, or API contract   | `03-api/`       |
| Walk someone through a recurring task            | `04-playbooks/` |
| Document how to operate the system in production | `05-runbooks/`  |
| Onboard a contributor or explain team workflow   | `06-guides/`    |
| Look up terms, configuration, or environment details | `07-reference/` |
| Find superseded or retired documents             | `08-archive/`   |
