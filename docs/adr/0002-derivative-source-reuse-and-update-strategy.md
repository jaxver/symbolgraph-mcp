---
id: ADR-0002
---
# ADR 0002: Derivative source reuse and update strategy

Status: accepted; exact-source vendoring route selected and first in-process extraction slice verified

Date: 2026-08-19

## Decision

Build the product as a source-level derivative of TokenSave `7.10.0` at commit
`b4aba43026c17138101d5d34840fc48db6234fb8`, with the unmodified source/build kept
as a comparison control. Reuse the mature discovery, parsing, graph, indexing,
storage, migration, synchronization, and repository-state machinery in-process where
it passes the product tests. Put it behind an independently owned, deep retrieval
module whose interface is the six task-shaped tools and the equivalent CLI.

The selected implementation route is an exact tracked-source import under
`vendor/tokensave/`, referenced as an in-workspace path dependency. The import matches
upstream source tree `cf0af6c2d77dfb85c9ef464aea4e0def7b83bcb0`; the owned root
workspace also applies the inherited vendored-libSQL patch and seeds its dependency
lock from the upstream 7.10.0 lockfile. This preserves a reproducible, auditable base
while allowing later inherited edits to appear as ordinary local diffs. The product
must not depend on a separately installed TokenSave executable, expose TokenSave's
agent-facing tool surface, or use the Phase 0 subprocess adapter at runtime.

The first verified vertical slice calls
`tokensave::extraction::CSharpExtractor` in-process behind `retrieval-core`; the owned
`retrieval-cli` returns bounded, versioned exact-symbol results. This proves the source
boundary and build route, not the persistent index, graph, lifecycle, or complete
Stage 2 gates.

The exact product seam owns repository/index identity, stable IDs, schemas, errors,
provenance, budgets, cancellation, lifecycle, ranking, and result semantics. Reused
engine modules are adapters/implementation behind that seam; their low-level database
types, migrations, and tool choreography are not public product contracts. This keeps
the product interface deep (small surface, substantial inherited and local
implementation), preserves locality for C# fixes, and makes inherited versus local
behavior auditable.

The existing [`0001-tokensave-integration-route.md`](0001-tokensave-integration-route.md)
remains authoritative for the Phase 0 evaluator: its hidden one-shot subprocess is a
control adapter. This ADR supersedes its production-route recommendation only after
the product workspace exists; it does not remove or rewrite frozen evaluator evidence.

## Why this route

The Phase 0 evidence establishes that TokenSave already provides substantial
indexing/graph machinery and that the direct evaluator path can run 20 cases, while
also exposing decision-relevant C# caller/test weaknesses. Rebuilding indexing,
storage, migrations, synchronization, and branch/worktree behavior before measuring a
reuse blocker would spend ownership effort without addressing the observed product
need. The product's differentiator is correctness and depth for a narrow C# retrieval
interface, not a new graph database.

The derivative base is the same exact current-stable revision recorded in
`tokensave-baselines.json`. Keeping an
unmodified derivative-base control prevents inherited upstream changes from being
misreported as local product wins.

## Alternatives considered

### Direct external TokenSave library dependency

**Disposition: conditional, not the default.** The upstream Rust crate exposes useful
types, but the Phase 0 research found source-level coupling to Tokio, native grammars,
tree-sitter dependencies, libSQL patches, and internal database types without a
stability promise. A direct dependency is acceptable only if Stage 2 proves a clean
seam, reproducible lockfile, migration ownership, and sufficient test isolation.

### Maintained source fork / minimal extraction

**Disposition: selected and imported.** It provides in-process reuse, an auditable patch
stack, independent product packaging, and control over the owned seam while preserving
proven mature behavior. Copy/fork only the necessary source and retain upstream
copyright/license notices. Do not move or rewrite modules merely for aesthetic
reorganization.

### Hidden TokenSave subprocess or MCP adapter

**Disposition: evaluator-only.** It is the accepted Phase 0 integration seam because
host process termination supplies a clear timeout/cancellation boundary. It is not the
production architecture: an external executable adds installation/version drift,
process and serialization overhead, and a second public tool choreography. Keep it to
unmodified controls and migration references.

### Clean-sheet Rust engine

**Disposition: rejected absent a measured blocker.** It would duplicate discovery,
parsing, graph resolution, FTS, schema/migrations, locking, and worktree behavior.
Reconsider only through a new ADR when a measured correctness, security,
reliability, performance, licensing, or maintenance blocker shows that reuse costs
more than replacement. The burden includes a side-by-side ownership-cost analysis and
control results.

## Inheritance and local-change policy

1. Pin the upstream source commit and tree, release metadata, artifact digests,
   dependency lockfile, and license files before import.
2. Run the unmodified exact-base control and inherited tests before changing behavior.
3. Add characterization tests around discovery, hashing, parsing, graph queries,
   storage/migrations, synchronization, branches/worktrees, and errors.
4. Change inherited code only for a measured correctness, reliability, security,
   performance, interface, or maintenance reason. Start with the seven known
   the reference corpus regressions and compiler-resolvable C# facts.
5. Keep local product types and adapters separate from inherited implementation. Do
   not leak TokenSave node IDs, database files, migrations, or low-level tools as a
   compatibility promise.
6. Record every inherited edit in a patch inventory with upstream path, change class,
   reason, failing test/measurement, characterization test, license status, and sync
   action. Keep patches small enough to review and reapply.
7. Add or update a third-party notice before any distributable build. No private
   source, session data, credentials, absolute paths, or repository-specific ranking
   branches may enter the derivative.

## Upstream update procedure

For each candidate TokenSave release:

1. Record tag/commit/tree, artifact digest, schema/migration version, dependency
   changes, license/notice files, and build tool versions. Preserve the historical
   7.9.0 record without treating it as the active baseline.
2. Build and run the unmodified candidate as a current upstream control on the same
   synthetic and human-verified reference-corpus cases and fair-run environment.
3. Run inherited characterization, migration, lock, branch/worktree, and index-state
   tests before applying local patches.
4. Rebase or cherry-pick the local patch stack in a separate auditable change. Keep
   upstream import and product behavior changes distinguishable.
5. Run the derivative-base control, derivative product, evaluator, protocol, full and
   incremental indexing, cancellation/timeout, and performance suites. Compare
   correctness before latency or bytes.
6. Accept the new pin only when no unexplained compiler-resolvable regression exists,
   license obligations are satisfied, migration/state behavior is understood, and
   maintenance cost remains justified. Otherwise reject the release and record why.
7. Update the baseline manifest, reuse map, capability matrix, third-party notice, and
   redacted comparison report together.

## Required remaining Stage 2 evidence

The vendored engine compiles as an in-process dependency and the first owned query
slice is tested. Stage 2 must still supply:

- complete inherited crate/module inventory and transitive license audit;
- reproducible clean-clone build verification for the committed lockfile;
- unmodified derivative-base control results;
- inherited test and characterization results;
- local patch inventory and third-party notice;
- a working owned retrieval seam used by both CLI and MCP (CLI exact-find exists; MCP
  execution remains pending);
- proof that the product runtime does not shell out to an external TokenSave;
- measured reasons for every adapted or replaced inherited module.

Until that evidence exists, the unmodified controls remain `pinned_not_run`, and
capability cells remain `unknown`, `documented`, or narrowly `verified` only where an
executable test covers the current vertical slice.

## Consequences

### Benefits

- Preserves high-leverage mature indexing machinery and focuses local effort on C# graph
  correctness, provenance, interface depth, and lifecycle guarantees.
- Provides a fair exact-base control and a small patch stack for future upstream sync.
- Keeps the agent-facing interface independent of TokenSave while allowing internal
  reuse and migration of proven storage behavior.
- Makes unknowns and inherited technical debt visible instead of hiding them behind a
  clean-sheet claim.

### Costs and risks

- Source coupling and upstream churn can impose substantial merge, migration, and
  dependency maintenance cost.
- Internal TokenSave types may make the seam shallower than intended if not wrapped by
  owned domain types.
- License/notice obligations and platform-native dependencies must be audited before
  packaging.
- In-process failures can affect the product process; cancellation, corruption
  recovery, and generation publication need explicit tests.
- If the inherited engine cannot meet compiler-resolved C# gates, a narrow Roslyn
  worker or a measured replacement seam may be required.

## Revisit triggers

Reopen this ADR if any of the following is demonstrated with reproducible evidence:

- inherited storage/indexing cannot satisfy required state-safety or atomic-generation
  guarantees without an unsafe compatibility promise;
- license, dependency, or platform constraints make source reuse undistributable or
  materially harder to maintain than replacement;
- inherited C# extraction cannot be corrected through a narrow seam and a measured
  replacement is lower-cost and more reliable;
- upstream release churn makes the maintained patch stack exceed the documented
  ownership budget;
- the product would need the external TokenSave process at runtime to satisfy a gate.

Each revisit must preserve prior controls and compare ownership cost, correctness,
security, and operational evidence. Do not infer a clean-sheet requirement from an
unverified unknown.

## 2026-08-29 amendment: lazy MCP incremental refresh

The owned core already reused unchanged file parts through `update_index`, but
the MCP adapter previously only reported a stale immutable generation and
required a separate CLI update. The pinned TokenSave control no longer uses a
filesystem watcher: it performs a startup catch-up and a lazy per-call
staleness check with a 30-second cooldown because its former watcher caused
severe CPU and memory pressure in large ignored trees.

The Product MCP adapter now follows the smaller lazy design. Before a tool
call, one per-repository gate checks freshness at most once every 30 seconds
and invokes the existing incremental updater only when the published
generation is stale. Concurrent callers share the gate. Missing indexes are
still explicit and require `index`; there is no hidden full-index fallback.
If the worktree changes during refresh, immutable publication still rejects
the candidate generation and the tool returns an honest stale-index result
rather than serving mismatched evidence. No seventh MCP tool or repository
mutation is introduced.

## 2026-09-21 amendment: MCP migration recovery

The lazy gate now distinguishes an absent index from an unusable published generation.
Missing state still returns `missing_index` and never triggers hidden initial indexing. When
status or incremental update instead reports `index_migration_required` or corrupt reusable
generation state, the configured MCP lifecycle performs a full immutable rebuild before
retrying the requested query. This keeps extractor/schema upgrades self-healing without
reintroducing a watcher, mutating the target repository, or serving stale evidence.
