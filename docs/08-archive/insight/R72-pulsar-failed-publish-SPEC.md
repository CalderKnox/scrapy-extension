# R72 SPEC — Pulsar failed-publish rollback

**Remove only the Pulsar resources owned by the failed connection attempt.**

Every failed Pulsar connection attempt must leave no generation it owns
published. Post-publication failures must detach only the matching client and
generation, best-effort retire its handles, and preserve the original failure
over cleanup control exceptions.

[Plan](R72-pulsar-failed-publish-PLAN.md) · [Checklist](R72-pulsar-failed-publish-TASK.md)
