# Design

**Queue admission, delivery and item storage can succeed independently.**
Publish a shared duplicate marker only after durable admission. Settle a
delivery through the client that received it. Check item writes separately
because a download can finish before storage succeeds.

## Start here

| Question | Section |
| --- | --- |
| What invariants must hold across components? | [Architecture checks](00-architecture/) |
| Why was a local implementation choice made? | [Delivery decisions](01-decisions/) |
| Which interfaces do modules expose? | [Module interfaces](02-modules/) |
| What behavior is specified? | [Behavioral specifications](03-specs/) |
| What cross-cutting decision governs this? | [Architecture decision records](../01-adrs/) |
