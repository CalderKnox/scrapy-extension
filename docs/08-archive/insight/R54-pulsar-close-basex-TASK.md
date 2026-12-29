# R54 TASK

**Finish closing Pulsar resources before propagating an interrupt.**

- [x] Confirm that a Pulsar close `BaseException` skips detached sibling handles.
- [x] Add the full-handle cleanup regression and implementation.
- [x] Verify focused tests (72 passed), Ruff, strict mypy, and atomically commit R54.

[Requirements](R54-pulsar-close-basex-SPEC.md) · [Plan](R54-pulsar-close-basex-PLAN.md)
