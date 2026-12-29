# Archived Insights

> Status: archived
> Date: 2026-09-14
> Replaced by: current source, RFCs, ADRs, and active documentation

**Start with the [ledger](LEDGER.md) to see how a finding was resolved.**
Use the [execution index](EXECUTION-INDEX.md) to trace the work. Match
the topic as well as the round number because some numbers recur.

These records preserve how the system evolved and why hardening work was
undertaken. Treat current source code and active documentation as authoritative
when an archived record differs from present behavior.

## Navigation

- [Execution index](EXECUTION-INDEX.md) — consolidated round and work-unit
  map; the quickest way to locate a historical change.
- [Insight ledger](LEDGER.md) — findings marked landed, refuted, deferred, or
  duplicate; check this before reopening an old concern.
- [Deep-insight report](INSIGHT.md) — dated evidence and themes.
- [R145 deep-insight report](DEEP-INSIGHT-2026-09-24-R145.md) — 2026-09-24
  post-R144 maintenance audit; 14 runtime-verified open findings.
- [Baseline spec](SPEC.md) · [baseline plan](PLAN.md) — original hardening
  pass context.
- [Changelog round notes](../changelog-round-notes.md) — pre-1.0 changelog
  round narratives (Rounds 8, 8d, 9, and 10) moved out of `[Unreleased]`.
- [Archive root](../README.md)

Round records use the `PLAN-*`, `SPEC-*`, and `TASK-*` prefixes. Later numbered
records (`R35`–`R143` and onward) are grouped by subject in the execution index;
the filename remains the stable identifier.

These files are maintainer history, not a public roadmap. To revive a finding,
open a current RFC or ADR and link back to the relevant archived evidence.
The September 2026 risk review is archived in
[insight-2026-09-24](insight-2026-09-24.md).
