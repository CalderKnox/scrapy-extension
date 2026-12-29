# R52 PLAN

**Check every Pulsar host and port before opening a connection.**

Parse each endpoint as an authority with the standard library, preserve valid
host/host:port compatibility, add malformed endpoint and mutated-settings
regressions, verify, and atomically commit.

[Requirements](R52-pulsar-endpoint-validation-SPEC.md) · [Checklist](R52-pulsar-endpoint-validation-TASK.md)
