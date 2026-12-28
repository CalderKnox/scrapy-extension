# Design decisions

**Verify ownership before settling work.** The first decision covers broker
reconnects and duplicate markers. The second covers failures during a
handoff, shutdown or snapshot.

## Start here

| Decision | Topic | Status |
| --- | --- | --- |
| [0001](0001-generation-fenced-delivery.md) | Generation-fenced delivery | Accepted |
| [0002](0002-fail-closed-lifecycle-boundaries.md) | Fail-closed lifecycle boundaries | Accepted |

Cross-cutting or durable architecture decisions live in the
[architecture decision records](../../01-adrs/).
