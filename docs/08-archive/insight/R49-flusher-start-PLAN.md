# R49 PLAN — Batched age-flusher start recovery

**Allow another flush attempt if the background thread fails to start.**

1. Add a deterministic first-start failure regression.
2. Roll back the provisional thread reference in a `BaseException` handler.
3. Verify focused storage tests, lint, strict types, full pytest, and make one
   atomic commit.

[Requirements](R49-flusher-start-SPEC.md) · [Checklist](R49-flusher-start-TASK.md)
