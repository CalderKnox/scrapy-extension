# R90 SPEC

**Keep the background flusher running if error reporting fails.**

The Batched age-flush worker must survive diagnostic failures after it has caught an ordinary backend error and restored the retry tail.

[Plan](R90-batched-age-flusher-diagnostics-PLAN.md) · [Checklist](R90-batched-age-flusher-diagnostics-TASK.md)
