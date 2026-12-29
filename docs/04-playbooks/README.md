# Playbooks

**Test delivery and storage separately.** A queue acknowledgement can
precede an item write. Use the [maintainer playbook](playbook.md) to
identify which component owns each operation and what to test on failure.

## Contents

| Document | Description |
| -------- | ----------- |
| [Playbook](playbook.md) | Maintainer workflow: docs map, insight scan loop, iteration discipline |

## What belongs here

- Task-oriented how-tos for recurring engineering work
- One topic per playbook, linked from this index

Contributor onboarding belongs in
[06-guides/developer-guides/](../06-guides/developer-guides/). Procedures for
operating the system in production belong in [05-runbooks/](../05-runbooks/).
