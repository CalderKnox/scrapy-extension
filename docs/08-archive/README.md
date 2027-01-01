# Archive

> Status: archived
> Date: 2026-09-14
> Replaced by: active documents in [`docs/`](../README.md)

**Use the archive to trace past decisions.** For current behavior, start
with the [documentation index](../README.md). Archived checklists record
what maintainers planned at the time.

## Review history

Use the [execution index](https://github.com/CalderKnox/scrapy-extension/blob/53b1f8c910219e93d5f154b28a297475fd05378f/docs/08-archive/insight/EXECUTION-INDEX.md) to trace completed work and the [finding ledger](https://github.com/CalderKnox/scrapy-extension/blob/53b1f8c910219e93d5f154b28a297475fd05378f/docs/08-archive/insight/LEDGER.md) to look up individual findings.

## Contents

| Document | Description |
| -------- | ----------- |
| [audit/](audit/) | Point-in-time audit reports (cross-validation, prioritized findings, resource lifecycle) |
| [insight/](https://github.com/CalderKnox/scrapy-extension/tree/53b1f8c910219e93d5f154b28a297475fd05378f/docs/08-archive/insight/) | Round-based SPEC/PLAN/TASK records, deep-insight reports, execution index, and ledger |
| [codebase-maps/](codebase-maps/) | Source-bound architecture maps and deep-code snapshots |
| [superpowers/](https://github.com/CalderKnox/scrapy-extension/tree/53b1f8c910219e93d5f154b28a297475fd05378f/docs/08-archive/superpowers/) | Historical implementation plans and design specs |
| [Changelog round notes](changelog-round-notes.md) | Pre-1.0 changelog round narratives moved out of `[Unreleased]` |
| [November 2026 codebase map](codebase-maps/codegraph-deep-map-2026-11-25.md) | Historical snapshot of commit `d0b49f1` |
| [Codebase deep insight](codebase-deep-insight.md) | Historical 2026-07 component deep dive, superseded by the active architecture docs |
| [Devil's Critic Code Review 2026-06-15](code-review-2026-06-15.md) | Round-81 full-codebase critical review |

Move documents here when they no longer reflect current practice. Add a short
note in the document (or its section README) naming the replacement and date
of archival. Active ADRs and RFCs stay in place and are marked superseded
rather than moved.

## Archive conventions

- Preserve historical filenames and content; index or annotate rather than
  rewriting history.
- Keep a metadata block directly below each title when adding a new archive
  index entry: `Status: archived`, `Date: YYYY-MM-DD`, and `Replaced by:`.
- `_template.md` files are scaffolds, not archival records.
