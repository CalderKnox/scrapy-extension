# R97 SPEC

**Keep Elasticsearch disconnect best effort when close error reporting fails.**

Elasticsearch normal disconnect remains best-effort after an ordinary client-close error even if its diagnostic logger interrupts; direct close control exceptions remain observable after detach.

[Plan](R97-elasticsearch-disconnect-diagnostics-PLAN.md) · [Checklist](R97-elasticsearch-disconnect-diagnostics-TASK.md)
