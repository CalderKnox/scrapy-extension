# R69 PLAN

**Keep the original Redis connection error visible through cleanup.**

Confirm failed Redis candidate cleanup can replace a health-check control
exception, suppress cleanup control errors only in the unpublished abort path,
add an exception-identity regression, verify, and atomically commit.

[Requirements](R69-redis-primary-error-SPEC.md) · [Checklist](R69-redis-primary-error-TASK.md)
