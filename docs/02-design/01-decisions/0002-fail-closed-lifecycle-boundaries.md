# Decision 0002: fail-closed lifecycle boundaries

- **Status:** accepted
- **Owner:** scrapy-extension maintainers
- **Last reviewed:** 2026-12-25
- **Related:** [Decision 0001](0001-generation-fenced-delivery.md), [architecture checks](../00-architecture/current-architecture.md)
- **Scope:** lifecycle ownership, settlement, validation, redaction, and snapshots

Every cross-component boundary must fail closed and make ownership explicit:
retry observer attachment once, gate multi-step publication, track ownership
by exact identity tokens, validate exact scalar types, and commit snapshots
manifest-last. Use the summary table as the shortest path; the sections below
hold the full record.

## Start here

| Boundary | Rule | Detail |
| --- | --- | --- |
| Observer attachment | Retry once, then settle or release conservatively | Decision item 1 |
| Publication and leases | Record multi-step work in one gate with bounded repair | Decision item 2 |
| Ownership identity | Track allowances, reservations, handoffs, and settlements by exact identity tokens | Decision item 3 |
| Validation and redaction | Inspect only exact safe scalar types; emit static diagnostics | Decision item 4 |
| Snapshots | Commit manifest-last, validate chunks and digest, confirm deletion by absent read-back | Decision item 5 |

## Context

Provider callbacks, caller-controlled wrappers, and interrupted control flow cross
component boundaries. If one boundary loses ownership or publishes an ambiguous
result, the extension can leak a handle, double-settle a delivery, or restore
untrusted state. These failure modes recur across brokers, datastores, queues,
and scheduler teardown.

## Decision

Every cross-component boundary must fail closed and make ownership explicit:

1. Retry observer attachment once; if attachment still fails, settle or release
   the source conservatively and retire the settlement group.
2. Record multi-step publication, leases, claims, and backlog snapshots in one
   gate section, with bounded repair before re-raising an interruption.
3. Track retry allowances, reservations, handoffs, and replacement settlements
   by exact identity tokens rather than weak references or mutable flags.
4. Inspect only exact safe scalar types at redaction and validation boundaries;
   convert hostile or unrepresentable input to static diagnostics.
5. Commit snapshots manifest-last, validate every chunk and digest, and confirm
   retirement deletes with an absent read-back.

Client and handle closes remain outside locks and start only after admitted work
has drained. A stale receipt is a no-op; a failed cleanup remains retryable.

## Alternatives considered

- **Best-effort cleanup:** rejected because an interrupted or ambiguous cleanup
  can strand ownership and make a later retry unsafe.
- **Per-component conventions:** rejected because callback, lease, and redaction
  boundaries would diverge and produce incompatible recovery behavior.
- **Global locking:** rejected because SDK calls and user callbacks can block or
  re-enter; the lock would trade data safety for deadlock and liveness failures.

## Consequences

The implementation carries more explicit receipts, gates, and recovery paths,
but each operation has a deterministic owner and retry outcome. Public errors
are less diagnostic for hostile input by design: fixed redacted messages take
precedence over echoing attacker-controlled values. Tests are organized around
these invariants rather than individual SDK implementations.

## Implementation and evidence

- [Architecture checks](../00-architecture/current-architecture.md)
- [Foundation and boundary tests](../../../tests/test_refine_foundation_4.py)
- [Scheduler settlement tests](../../../tests/test_refine_scheduler_4.py)
- [Dupefilter close/clear tests](../../../tests/test_refine_dupefilter_5.py)
- [Snapshot tests](../../../tests/test_refine_queue_snapshot.py)
- [Manager retirement tests](../../../tests/test_refine_infra_5.py)
