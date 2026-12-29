# Design decisions

**If ownership is uncertain, stop before settling or repeating work.**
Check which client received a delivery and whether the queue or snapshot
can survive a crash.

## Start here

| Decision | Topic | Status |
| --- | --- | --- |
| [0001](0001-generation-fenced-delivery.md) | Generation-fenced delivery | Accepted |
| [0002](0002-fail-closed-lifecycle-boundaries.md) | Fail-closed lifecycle boundaries | Accepted |

Cross-cutting or durable architecture decisions live in the
[architecture decision records](../../01-adrs/).
