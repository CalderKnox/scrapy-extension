# R80 SPEC — Plugin retry field ownership

**Keep plugin retry settings separate from manager retry controls.**

Third-party backend settings fields named `retry_attempts` and `retry_delay`
remain public plugin configuration. Only explicit `manager_retry_*` aliases or
global controls configure ConnectionManager when those names collide.

[Plan](R80-plugin-retry-field-collision-PLAN.md) · [Checklist](R80-plugin-retry-field-collision-TASK.md)
