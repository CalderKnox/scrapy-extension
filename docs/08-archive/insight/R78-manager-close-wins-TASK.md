# R78 TASK

**Discard late connections when the manager has already closed.**

- [x] Confirm close-wins candidate cleanup can mask the released outcome.
- [x] Preserve the causal discard error across control-exception cleanup.
- [x] Add a deterministic in-flight connect/close regression.
- [x] Verify focused tests (61 passed), Ruff, strict mypy, and full suite before atomically committing R78.

[Requirements](R78-manager-close-wins-SPEC.md) · [Plan](R78-manager-close-wins-PLAN.md)
