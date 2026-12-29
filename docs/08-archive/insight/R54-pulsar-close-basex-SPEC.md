# R54 SPEC — Pulsar detached-handle BaseException cleanup

**Finish closing Pulsar resources before propagating an interrupt.**

When a Pulsar consumer, producer, or client close raises
`KeyboardInterrupt`/`SystemExit`, `disconnect()` must still attempt every
detached handle. It must retain and re-raise the first control exception only
after all sibling cleanup has run. Ordinary close `Exception`s remain logged
and suppressed; lifecycle state remains detached before cleanup starts.

[Plan](R54-pulsar-close-basex-PLAN.md) · [Checklist](R54-pulsar-close-basex-TASK.md)
