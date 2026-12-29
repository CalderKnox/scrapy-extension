# R68 PLAN

**Report the RabbitMQ connection failure even when cleanup also fails.**

Confirm the unpublished-candidate publish-failure handler lets close-time
`BaseException` replace the registration failure, suppress only cleanup errors
on that abort path, add an identity-preserving control-exception regression,
verify, and atomically commit.

[Requirements](R68-rabbitmq-primary-error-SPEC.md) · [Checklist](R68-rabbitmq-primary-error-TASK.md)
