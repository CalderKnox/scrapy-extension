# R108 PLAN

**Keep the live MongoDB connection usable if success logging fails.**

Move the shared success diagnostic outside connection failure cleanup, isolate it, cover every deployment mode and diagnostic error class, verify, and commit.

[Requirements](R108-mongodb-publish-diagnostics-SPEC.md) · [Checklist](R108-mongodb-publish-diagnostics-TASK.md)
