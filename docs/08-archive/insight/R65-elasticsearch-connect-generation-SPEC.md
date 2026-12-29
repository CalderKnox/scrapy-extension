# R65 SPEC — Elasticsearch direct connection generations

**Keep each Elasticsearch client private until it is ready for use.**

Elasticsearch direct lifecycle calls must create one private client candidate
per connection generation. Only a candidate that has passed its health check
and index initialization may be published with its immutable snapshot.
Overlapping `connect()` calls share that generation, and `disconnect()` waits
for its initialization before retiring it.

[Plan](R65-elasticsearch-connect-generation-PLAN.md) · [Checklist](R65-elasticsearch-connect-generation-TASK.md)
