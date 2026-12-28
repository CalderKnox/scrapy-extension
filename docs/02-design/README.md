# Design

**Trace a request through admission, delivery and storage separately.**
The scheduler needs proof of durability before publishing a shared duplicate
marker. Only the client that received a delivery can settle it, and a
successful download can precede an item write.

## Start here

| Question | Section |
| --- | --- |
| What invariants must hold across components? | [Architecture checks](00-architecture/) |
| Why was a local implementation choice made? | [Delivery decisions](01-decisions/) |
| Which interfaces do modules expose? | [Module interfaces](02-modules/) |
| What behavior is specified? | [Behavioral specifications](03-specs/) |
| What cross-cutting decision governs this? | [Architecture decision records](../01-adrs/) |
