# R65 PLAN

**Keep each Elasticsearch client private until it is ready for use.**

Confirm overlapping Elasticsearch connects can overwrite a candidate and make
failure cleanup close another generation, keep the candidate private behind a
shared lifecycle lock, publish after complete initialization, add deterministic
connect/connect and connect/disconnect regressions, verify, and atomically
commit.

[Requirements](R65-elasticsearch-connect-generation-SPEC.md) · [Checklist](R65-elasticsearch-connect-generation-TASK.md)
