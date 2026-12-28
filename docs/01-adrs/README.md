# Architecture decision records

**Select backends by capability.** A single connection can serve multiple
roles when the backend supports them. Separate services can handle queueing,
duplicate filtering and storage independently.

| ADR | Title | Status |
| --- | ----- | ------ |
| [0001](0001-multi-backend-architecture.md) | Multi-Backend Architecture for Scrapy Extension | Accepted |

## Templates and related records

[ADR template](_template.md) · [Component decision template](../02-design/01-decisions/_template.md)
