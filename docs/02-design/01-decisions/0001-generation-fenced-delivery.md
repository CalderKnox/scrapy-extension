# Decision 0001: Generation-fenced delivery

- **Status:** accepted
- **Owner:** scrapy-extension maintainers
- **Last reviewed:** 2026-12-25
- **Related:** [Decision 0002](0002-fail-closed-lifecycle-boundaries.md), `scrapy_extension.backends._generation`
- **Scope:** broker delivery acknowledgement and deduplication marker publication

A replacement broker client can reuse a delivery ID while the original request
is still in flight, and a deduplication marker can outlive a worker that
accepted a request into memory. Generation-fenced delivery binds settlement to
the backend incarnation that issued a delivery and publishes deduplication
markers only after worker-crash durability is proven.

| Concern | Fence |
| --- | --- |
| Delivery reuse across client replacement | Per-message acknowledgement tokens are bound to the issuing backend incarnation, so a reconnect cannot settle a delivery on a replacement client. |
| Deduplication marker survival | Only an operation-bound receipt with proven worker-crash durability triggers dependent dedup-marker publication or source acknowledgement. |

## Context

A replacement broker client can reuse a delivery ID while the original request
is still in flight. A deduplication marker can also outlive a worker that
accepted a request into memory.

## Decision

Bundled message queues issue per-message acknowledgement tokens bound to the
backend incarnation that issued them. Settlement is accepted only by that
generation; a replacement client cannot settle the original delivery. Queue
routes produce an operation-bound receipt, and only proven worker-crash
durability may trigger dependent deduplication-marker publication or source
acknowledgement. A stale receipt is a no-op and a failed cleanup remains
retryable.

## Consequences

Concurrent request handling and reconnect paths are safe without double
settlement, and deduplication markers are not published for unproven
durability. Operations must carry generation identity and durability receipts
rather than relying on the lifetime of a client or worker process.

## Evidence

- [Settlement tests](../../../tests/test_bound_ack_token.py)
- [Durability tests](../../../tests/test_push_durability_contract.py)
