# R78 SPEC — ConnectionManager close-wins candidate cleanup

**Discard late connections when the manager has already closed.**

When ConnectionManager close wins while a backend connection is in flight, its
candidate cleanup is best effort. A cleanup control exception must not replace
the causal released/discarded connection result.

[Plan](R78-manager-close-wins-PLAN.md) · [Checklist](R78-manager-close-wins-TASK.md)
