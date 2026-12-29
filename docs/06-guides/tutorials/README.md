# Tutorials

**A second crawl should skip a request the first crawl already handled.**
Run the same spider twice in a fresh Redis namespace to verify that the
duplicate history survives between processes.

## Contents

| Document | Description |
| -------- | ----------- |
| [First distributed crawl](first-crawl.md) | Configure Redis-backed components and run a local crawl |

## Related

For an existing deployment, check the [migration guide](../user-guides/migration-guide.md)
before changing a namespace. A fresh namespace hides the existing backlog.
