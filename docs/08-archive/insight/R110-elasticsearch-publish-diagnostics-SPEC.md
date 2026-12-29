# R110 SPEC

**Keep the live Elasticsearch connection usable if success logging fails.**

Once an Elasticsearch client generation is published, success diagnostics cannot abort or close that live client; real pre-publication failures retain abort cleanup.

[Plan](R110-elasticsearch-publish-diagnostics-PLAN.md) · [Checklist](R110-elasticsearch-publish-diagnostics-TASK.md)
