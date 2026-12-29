# R78 PLAN

**Discard late connections when the manager has already closed.**

Confirm late candidate disconnect can mask the close-wins outcome, suppress
cleanup control exceptions only on that discard path, add an event-driven race
regression, verify, and atomically commit.

[Requirements](R78-manager-close-wins-SPEC.md) · [Checklist](R78-manager-close-wins-TASK.md)
