# R51 SPEC — Release artifact installation smoke

**Test both release archives in clean environments to catch missing dependencies.**

CI builds both wheel and sdist but only checks wheel metadata with
`--no-deps`; it never imports package code and never installs the sdist.
Each artifact must instead install with dependencies into its own venv and
perform an isolated (`-I`) import plus distribution-version check.

[Plan](R51-artifact-install-smoke-PLAN.md) · [Checklist](R51-artifact-install-smoke-TASK.md)
