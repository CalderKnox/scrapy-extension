# R106 SPEC

**Keep the live Pulsar connection usable if success logging fails.**

Once a Pulsar generation is published, pure success diagnostics cannot abort or roll back its live client; real non-diagnostic pre-publication failures retain abort cleanup.

[Plan](R106-pulsar-publish-diagnostics-PLAN.md) · [Checklist](R106-pulsar-publish-diagnostics-TASK.md)
