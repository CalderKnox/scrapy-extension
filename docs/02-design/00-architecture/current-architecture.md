# Architecture checks

- **Status:** active
- **Owner:** scrapy-extension maintainers
- **Last reviewed:** 2026-12-25
- **Related:** [architecture index](README.md), [Decision 0002](../01-decisions/0002-fail-closed-lifecycle-boundaries.md)

**Keep resources alive until their work finishes.** Publish a result only
when the next component can safely rely on it. If recovery cannot identify
the owner, stop before repeating cleanup. [Decision 0002](../01-decisions/0002-fail-closed-lifecycle-boundaries.md)
explains how to handle uncertain ownership.

## Architecture summary

| Boundary | Invariant | Evidence |
| --- | --- | --- |
| Component loading | Backend imports and capabilities remain explicit and lazy. | [Component boundaries](../../../tests/test_component_boundaries.py), [lazy imports](../../../tests/test_lazy_imports.py) |
| Connection lifetime | Acquired handles remain owned until admitted work drains. | [Manager leases](../../../tests/test_connection_manager_leases.py) |
| Publication | Durability receipts and snapshot manifests publish only after their payload is safe. | [Push receipts](../../../tests/test_push_durability_contract.py), [snapshot commits](../../../tests/test_snapshot_repository.py) |
| Recovery | Invalid state is fenced; confirmed state can be retried without double cleanup. | [Snapshot safety](../../../tests/test_snapshot_safety.py), [transactional close](../../../tests/test_snapshot_transactional_close.py) |

## Cross-cutting invariants

The following rules apply across backends, queues, scheduler, and pipeline:

- **Observer attachment:** retry one rejected registration, then settle the
  public operation or conservatively release the source exactly once.
- **Ownership and rollback:** repair claims, leases, counters, and backlog
  snapshots before propagating an interruption; close SDK handles outside locks.
- **Identity ledgers:** stale receipts are no-ops, while active owners remain
  retained until their final release.
- **Fail-closed boundaries:** hostile types, malformed metadata, and unsafe
  numeric values produce static redacted diagnostics rather than invoking
  arbitrary protocols.
- **Snapshot integrity:** write immutable chunks first, commit the manifest last,
  validate the assembled digest, and confirm deletion with an absent read-back.

See [Decision 0002](../01-decisions/0002-fail-closed-lifecycle-boundaries.md)
for context, alternatives, and consequences. The [test suite](../../../tests/)
is the authoritative executable contract index.
