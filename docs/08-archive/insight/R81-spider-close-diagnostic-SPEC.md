# R81 SPEC — Spider close diagnostic isolation

**Finish spider cleanup even when reporting a close error fails.**

Diagnostic logging of ordinary component close failures must not interrupt
later SpiderMixin component or manager teardown when a logger handler raises a
control exception.

[Plan](R81-spider-close-diagnostic-PLAN.md) · [Checklist](R81-spider-close-diagnostic-TASK.md)
