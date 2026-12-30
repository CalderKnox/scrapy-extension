# Decision 0001: Generation-fenced delivery

- **Status:** accepted
- **Owner:** scrapy-extension maintainers
- **Last reviewed:** 2026-12-25
- **Related:** [Decision 0002](0002-fail-closed-lifecycle-boundaries.md), `scrapy_extension.backends._generation`
- **Scope:** broker delivery acknowledgement and deduplication marker publication

## Context

A replacement client can reuse a delivery ID. A shared deduplication marker
can outlive the worker that accepted a request into memory.

## Decision

Bind settlement to the receiving generation. Require proof of worker-crash
durability before publishing a dependent marker or acknowledging the source.

## Consequences

Recovery needs both the issuing identity and the operation receipt.

## Evidence

- [Settlement tests](../../../tests/test_bound_ack_token.py)
- [Durability tests](../../../tests/test_push_durability_contract.py)
