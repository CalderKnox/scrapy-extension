# R106 TASK

**Keep the live Pulsar connection usable if success logging fails.**

- [x] Audit Pulsar publication linearization and abort boundaries.
- [x] Keep post-publication RuntimeError, KeyboardInterrupt, and SystemExit diagnostics from aborting live generations.
- [x] Retain real pre-publication abort cleanup semantics.
- [x] Verify focused tests, Ruff, strict mypy, full suite, and atomically commit.

[Requirements](R106-pulsar-publish-diagnostics-SPEC.md) · [Plan](R106-pulsar-publish-diagnostics-PLAN.md)
