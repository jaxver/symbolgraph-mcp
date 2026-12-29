# ADR 0019: Upstream TokenSave post-7.15.0 batch merge (PR #3) and its review fixes

Status: accepted. Records the reconciliation decisions of the merge and the gate evidence the merge
lacked when it landed.

- **Vendored base.** `vendor/tokensave/` carries upstream `v7.15.0..4b8c6c7` (25 commits) merged
  3-way over our patches (ADR 0015). The package version and extractor version strings still say
  `7.15.0`; the merge base for the next upstream merge is recorded below, never the `v7.15.0` tag.
- **Second batch `4b8c6c7..c7e1689` (26 commits, 2026-10-16..19)** merged 3-way the same way: CPU
  usage profiles (#718), opt-in stale branch-index cleanup (#695), runtime branch-context switching
  (#694), `tokensave verify` (#708), edit reindexing through `sync_single_files` (#713), sandboxed
  shutdown signals (#712), metamorphic stability tests (#715). No local patch overlaps it. The
  product's extraction, ranking and resolution paths are untouched; the CPU profiles govern
  TokenSave's own indexer, not `retrieval index`. Upstream's new `AGENTS.md` is excluded: agent
  guidance inside `vendor/` would steer agents working in this repository. **Next merge base:
  `c7e1689`.**
- **Name-bound C# property-read refs dropped.** Upstream #681 binds member reads only through a
  typed receiver and never falls back to a bare name, which our no-hidden-name-fallback boundary
  requires. the reference corpus loses 1,444 of 108,998 edges (46,008 nodes unchanged); no offline
  relationship, impact or delivered fact changed (see evidence).
- **Upgrading requires a full `index`.** The C# extractor is `7.15.0-product.4`. An index written by
  `product.3` is rejected by `update` and by every query with `index_migration_required` until
  `retrieval index <repo> --state-dir <dir>` rebuilds it (ADR 0005, ADR 0018). Nothing reindexes
  automatically; the merge commit's "reindex on next sync" wording was wrong.
- **Mid-name boost scoped to substring rescues.** The fix for
  `name_prefix_definition_outranks_mid_name_mentions` gives the seed floor and the +4 mid-name boost
  only to name-substring matches the FTS window never surfaced. That also removed the boost from
  in-window interfaces: `find UpdateOrchestrator` dropped `IUpdateOrchestrator` from its top 20.
  An interface named `I` + a leading-word match of the query now earns the leading-word boost
  (C# interface convention). Both directions are pinned by tests in `ranked_search_tests`.
- **Test-environment fixes found by the full suite.** The retrieval-core tests rebuild the C# worker
  once per test process (a stale Debug build failed three `graph_evidence` tests); the TokenSave
  agent-picker tests run with an isolated `PATH` (a host `omp` was detected); the reference corpus Pester
  regressions resolve `git` instead of `git.exe` and had never run on Linux. T020's "no `Drivers`"
  assertion was stale (also failing on `3581d00` and the promoted `eba3dc3`): `Drivers()` is a
  `[RelayCommand]` member, an honest `text_contains` match; T020 now asserts that every
  `exact_name` result ranks above every `text_contains` result.

## Evidence

`docs/comparison/005-upstream-batch-merge-gates.md`.
