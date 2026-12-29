# R97 PLAN

**Keep Elasticsearch disconnect best effort when close error reporting fails.**

Isolate the ordinary-close diagnostic only, retain direct close-control behavior, verify both paths, and atomically commit.

[Requirements](R97-elasticsearch-disconnect-diagnostics-SPEC.md) · [Checklist](R97-elasticsearch-disconnect-diagnostics-TASK.md)
