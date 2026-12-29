# R121 SPEC

**Preserve backend error and disconnect contracts when logging fails.**

Pure diagnostics cannot replace RocketMQ's mandated queue-depth or completed-disconnect contracts, nor prevent Queue snapshot persistence or safe clean-start after an over-cap decision; direct controls remain observable.

[Plan](R121-contract-diagnostics-PLAN.md) · [Checklist](R121-contract-diagnostics-TASK.md)
