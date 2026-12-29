# R112 PLAN

**Keep the live Redis connection usable if success logging fails.**

Audit Redis's publication boundary, isolate its post-publication success diagnostic, add BaseException regression coverage, verify the full suite, and atomically commit.

[Requirements](R112-redis-publish-diagnostics-SPEC.md) · [Checklist](R112-redis-publish-diagnostics-TASK.md)
