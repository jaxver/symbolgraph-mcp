---
id: HARNESS-ADR-0021
status: accepted
---
# ADR 0021: Bounded generation retention and staging recovery

Amends [ADR 0020](0020-shared-part-store-and-pinned-retention.md).

## Context

The reference corpus state directory reached 22.3 GB with 28 abandoned staging directories
and 13 distinct published generations protected by live worktree pins. The index size
checks apply to individual indexes, not the whole state directory.

## Decision

- After acquiring the repository writer lock, `index` and `update` remove abandoned
  staging directories before starting work. Readers never use staging. Recovering staging
  also triggers the existing age-guarded sweep of unlinked shared parts.
- On successful `index` and `update`, including no-op runs, retain all generations within
  the reader grace window after publication (`SYMBOLGRAPH_READER_GRACE_SECS`, default
  900 seconds).
  Outside that window, retain at most `SYMBOLGRAPH_RETAINED_GENERATIONS` generations
  (default 3, minimum 1). The generation being indexed or updated takes priority, then
  live pins, then unpinned generations. Within each group, keep the newest first.
- Pins are a preference, not an exemption from the limit. A checkout whose generation
  was evicted must rebuild on demand. State can temporarily exceed the generation limit
  during the grace window; expiry is enforced on the next successful index or update,
  not by a timer. This is not a global disk quota.
