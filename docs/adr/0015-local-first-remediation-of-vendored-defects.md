---
id: ADR-0015
---
# ADR 0015: Local-first remediation of vendored TokenSave defects

- Status: accepted (2026-10-07)
- Extends: ADR 0002 (derivative source reuse and update strategy) with the
  defect-remediation policy that 0002 implied but never stated.

## Context

The vendored engine carries defects that upstream either lacks (e.g. Rust
inherent-impl `Implements` refs, `impl_of`-class relationship gaps,
name-substring seeding) or fixes on a different schedule and shape (e.g.
C# accessor calls #637, receiver-typed call resolution #642). Waiting for
upstream blocks product correctness; contributing upstream first blocks on
external review and reindexing timelines we do not control.

## Decision

1. **Remediate locally, in our vendored tree.** Correctness gaps in the
   engine are fixed in `vendor/tokensave/` (or the owned seam) as ordinary
   local patches on top of the vendored base. We do not gate fixes on
   upstream acceptance, and we do not push into upstream branches.
2. **Keep every local patch re-mergeable.** Patches are confined to
   extractor/resolver seams, versioned via extractor version strings
   (`...@7.15.0-product.{N}`), and enumerated per merge by diffing a
   pristine upstream-tag worktree against the vendored tree.
3. **Upstream releases are adopted by 3-way merge, not rebase-to-upstream.**
   New upstream versions are merged over the vendored tree; ours-only files
   are restored; semantic overlaps are reconciled manually (upstream fix
   wins on equivalent behavior, local patch survives when it is a superset).
   Both test suites (owned `retrieval-core` lib tests and the vendored
   `integration` target) must pass before promotion.
4. **Benchmark-gated promotion.** Engine changes (merge or local fix) are
   promoted to the served binary only after the paired benchmark corpora
   run clean: no incorrect answers, no budget violations, no regression
   beyond the established ±2-episode run variance.
5. **When a local patch is later subsumed by an upstream fix, drop our
   copy** and note the reconciliation in the merge commit.

## Consequences

- Correctness lands on our schedule; upstream remains a fast-follow source
  of validated fixes rather than a blocker.
- The patch set stays small and auditable per release; drift is enumerated,
  never assumed.
- Promotion is never a build step alone — the benchmark gate is part of the
  definition of done.
