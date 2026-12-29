# Architecture decision records

**Choose each backend by the operations it supports.** A single service
can handle queueing, duplicate filtering and storage. Split those roles
when a service supports only part of the workload.

| ADR | Title | Status |
| --- | ----- | ------ |
| [0001](0001-multi-backend-architecture.md) | Multi-Backend Architecture for Scrapy Extension | Accepted |

## Templates and related records

[ADR template](_template.md) · [Component decision template](../02-design/01-decisions/_template.md)
