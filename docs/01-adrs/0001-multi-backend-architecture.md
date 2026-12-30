# ADR-001: Multi-Backend Architecture for Scrapy Extension

- **Status:** accepted
- **Date:** 2026-05-01
- **Deciders:** scrapy-extension maintainers
- **Supersedes:** None

## Context

A crawler may use a broker for delivery and a different service for
fingerprints or items. Switching one service should leave the spider and
other components unchanged.

## Decision

Define interfaces by capability. Per-component adapters would duplicate
integration work. A single interface with optional methods would defer
unsupported operations to runtime. Feature flags alone would make each
caller responsible for checking support.

## Consequences

Deployments can share a connection across compatible roles. A queue-only
broker needs a second service for deduplication or storage.

See the [backend matrix](../07-reference/backend-matrix.md),
[interface contracts](../03-api/backend-interfaces.md), and
[delivery decision](../02-design/01-decisions/0001-generation-fenced-delivery.md).
