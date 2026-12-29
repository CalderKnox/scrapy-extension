# R48 PLAN — Pull-request CI admission gate

**Run CI on pull requests so contributors see failures before merge.**

1. Add the missing `pull_request` trigger without changing job topology.
2. Update the job comment to describe push/PR execution.
3. Verify workflow trigger presence with a focused regression test, then run
   lint and the relevant test suite before one atomic commit.

[Requirements](R48-pr-ci-trigger-SPEC.md) · [Checklist](R48-pr-ci-trigger-TASK.md)
