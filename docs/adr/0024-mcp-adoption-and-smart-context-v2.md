---
id: ADR-0024
---
# ADR 0024: Tier 1 MCP adoption ergonomics and Tier 2 `smart_context_v2`

- Status: Accepted (2026-12-22)
- Amends: ADR 0010 (tool-surface guidance & metadata), ADR 0022 (stale-index handling in MCP adapter).

## Context

In real sessions across Pi, Antigravity, Codex, and Claude Code (where native tools such as `read`, `grep`, and `find` compete directly with MCP servers), `symbolgraph-mcp` saw lower adoption than peer code-graph MCP servers even though its C# compiler semantics and offline ranking were stronger:

1. **Missing MCP discovery affordances:** `initialize` omitted `instructions` and rejected protocol version `2024-11-05`. Tool entries emitted `"meta"` instead of MCP's `"_meta"`, so `anthropic/alwaysLoad: true` never reached clients. Read-only annotations omitted `destructiveHint`, `idempotentHint`, and `openWorldHint`.
2. **Schema activation energy:** Every query tool required `limit`, `max_bytes`, and `timeout_ms` (and `code_relationships` also required `direction` and `depth`), causing early schema rejections and extra friction compared with single-argument `query` tools.
3. **Abandonment on recoverable index states:** Under ADR 0022, any edit to a checkout or fresh linked worktree made the next MCP query return `isError: true` (`stale_index` / `missing_index`). In real sessions, an early `isError: true` teaches agents to stop calling the MCP server for the rest of the session.
4. **No workspace auto-binding:** When configured globally without `--repo`, `serve --stdio` never queried MCP `roots/list`.
5. **Follow-up read loops after `code_context`:** In large mixed repos, `code_context` could still leave agents calling `read_file`/`grep` to bridge nearby snippets in the same file, follow multi-endpoint flows, skip generated scaffolding, or diagnose dead-end dynamic dispatch.

## Decision

Keep the owned six-tool MCP surface (`repo_status`, `code_find`, `code_context`, `code_relationships`, `code_impact`, `code_tests`), keep `RetrievalProfile::baseline()` unchanged for parity comparisons, and ship two additive improvements:

### Tier 1 — MCP real-session adoption ergonomics

1. **Protocol & discovery metadata:**
   - Accept `2024-11-05` in `SUPPORTED_PROTOCOL_VERSIONS`.
   - Emit concise task-first `instructions` on `initialize`.
   - Fix `"meta"` → `"_meta"` on `tools/list` entries so `anthropic/alwaysLoad: true` is honored.
   - Emit full read-only `annotations` (`readOnlyHint: true`, `destructiveHint: false`, `idempotentHint: true`, `openWorldHint: false`, `title`).
2. **Server-side defaults & direction inference:**
   - Make `limit`, `max_bytes`, `timeout_ms`, `depth`, and `direction` optional across the six MCP request schemas and handlers. Keep only the semantic input required (`question`, `query`, `symbol`, or `kind`).
   - Apply adaptive `code_context` defaults based on `indexed_file_count_hint` (`< 200`: 6 / 16 KiB, `< 2000`: 10 / 24 KiB, `>= 2000`: 12 / 32 KiB).
   - Infer `code_relationships.direction` from `kind` when omitted (`outgoing` for `callees`, `incoming` otherwise). Explicit invalid values (e.g., `timeout_ms: 0`) still fail with `invalid_request`.
3. **Graceful stale-with-banner & background-indexing guidance:**
   - Add `QueryOptions { allow_stale: bool }` in `retrieval-core` and `*_persisted_with_options` entry points; existing `*_persisted_with_profile` and CLI commands remain fail-closed (`allow_stale: false`).
   - Default `serve --stdio` runs with `allow_stale: true`: when the exact fingerprint generation is absent but a compatible latest published generation exists, serve it with `isError: false`, trigger detached background refresh, and emit `index_stale_served` plus bounded `dirty_files` (max 20 paths) rendered as a top-of-response warning banner. Incompatible extractors still return `index_migration_required`.
   - When no index exists in default MCP mode, start a detached build and return `isError: false` background-indexing guidance (`status: "indexing_in_background"`, `code: "missing_index"`, `retryable: true`).
   - Add `--strict-index` to `symbolgraph serve` to restore fail-closed `isError: true` behavior for strict control gates.
4. **MCP `roots/list` fallback:**
   - When `--repo` is omitted and the client advertises `capabilities.roots`, request `roots/list` after `notifications/initialized`, bind the first `file://` root dynamically, and kick off detached warm-up if `--state-dir` is configured.

### Tier 2 — `smart_context_v2` (gated by `RetrievalProfile::smart_context_v2`, on in `shipped_default`)

1. **Generated-file demotion:** Demote generated paths (`.g.cs`, `.g.i.cs`, `.designer.cs`, `.generated.`, `.pb.go`, `.pb.rs`, `_pb2.py`, `.pulsar.go`, `/obj/`, `/generated/`) by `0.20x` unless the query names the file, and exclude them from graph glue.
2. **Multi-endpoint flow tracing:** When a query names 2+ identifiers, run a bounded BFS (depth ≤ 4, visited ≤ 200) across `Calls` (falling back to `Uses`/`Implements`) between top anchor pairs, promote bridge nodes into the candidate pool, and emit `flow_path:` entries plus a `flow_trace` plan step.
3. **Intra-file graph glue:** Add up to 16 1-hop `Calls` neighbors of the top 4 root nodes when they live in the top 6 ranked files and are non-generated definitions.
4. **Read-equivalent contiguous cluster merging:** Merge overlapping or nearby (`gap <= 25` lines) `code_context` snippets from the same file into one contiguous snippet strictly capped at `<= 8192` bytes (preserving `code-context-response.v2.schema.json`).
5. **Query-time dynamic-dispatch boundary detection:** Purely read-only regex scan over comment- and string-interior-blanked snippets (`crates/retrieval-core/src/dynamic_boundaries.rs`) detecting `computed_call`, `reflection_invoke`, `typed_bus_dispatch`, and `delegate_or_event_dispatch`. Runs only when a multi-endpoint flow trace found no static path or flow/relationship intent produced `<= 1` graph edge. Never mutates or fabricates graph edges; reports exact `path:line` via `dynamic_boundary:` warnings and `dynamic_dispatch_boundary_detected` in `unsupported_semantics`.

## Intentionally Deferred (Tier 3)

- Shared local daemon / file watcher.
- SCIP artifact ingestion for non-C# languages.
- Single-tool default MCP collapse.
- Cloud Spanner / tracked repo metadata / heuristic C# framework name-matching.

## Consequences

- Downstream MCP clients receive instructions, proper `_meta` loading hints, full annotations, ergonomic single-argument calls, and non-abandonment handling on stale or unindexed checkouts.
- Strict evaluators and CLI callers keep fail-closed semantics via `QueryOptions::default()` and `--strict-index`.
- `smart_context_v2` can be ablated cleanly against `benchmarks/retrieval_hillclimb/profiles/pre-tier2.json` and `baseline.json`.

## Addendum (2026-12-22): Polish pass after initial Pi-harness evaluation

1. **Demote `repo_status`:** Removed `anthropic/alwaysLoad` from `repo_status`, rewrote its description to *"Skip for normal queries"*, instructed agents in `SERVER_INSTRUCTIONS` not to call `repo_status` before normal queries, and sharpened `code_context` as the primary one-shot tool.
2. **Type-dependency fallback & empty-impact hint:** In `collect_graph_stages`, when `smart_context_v2` and `intents.impact` yield zero `code_impact` results (typical for class/interface targets), automatically query incoming `References` for the target and any matching `I<Name>` interface already in evidence (emitting `impact_affected` items with reason `"type_dependent_for_question"`). `render_impact` now points callers to `code_relationships(kind='references' | 'implementations')` when `results` is empty.
3. **Process-local racy-clean warm caches:** Added bounded (≤ 8 entries) stat-validated caches in `fingerprint_repository_uncached` and `validate_generation_database`, guarded by a 2-second mtime racy-clean window so fresh edits, WAL frames, and tampered/rebuilt files always fall back to full SHA-256 verification and `quick_check()`.

## Addendum (2026-12-22): Determinism, pooled DB/graph caching, secondary cluster cap, and fallback refinements

1. **Deterministic candidate ordering:** Replaced pure score sorting in `smart_context::sort_by_score_map` with deterministic tiebreaking (`sort_by_score_with_tiebreak` keyed by `(file_path, start_line, qualified_name, id)`), and sorted intra-file graph glue candidates and composition-root promotions before truncation to eliminate cross-process `HashMap` ordering flips.
2. **Secondary cluster merge cap:** Kept `8_192` bytes for the top-1 merged evidence cluster (`idx == 0`) while capping secondary clusters (`idx > 0`) at `CLUSTER_MERGE_SECONDARY_MAX_BYTES = 4_096` bytes to preserve `del@1` gains without trimming tail diversity (`del@5`/`del@10`).
3. **Warm-latency pooling and O(L) windowing:**
   - Reused validated read-only `Arc<Database>` handles in `VALIDATED_DB_CACHE` (≤ 8 entries, still checking file existence, WAL frames, size limit, and racy-clean stat key per call).
   - Added a bounded `PARSED_GRAPH_CACHE` (≤ 2 immutable generations) storing `Arc<Vec<Node>>`, `Arc<Vec<Edge>>`, and `Arc<Vec<UnresolvedRef>>` to eliminate repeated full-table reloads and redundant SHA-256 re-digests during composed graph sub-calls.
   - Replaced the O(L × W × T) nested loop in `smart_context::best_snippet_window` with an O(L) bitmask sliding window.
   - Threaded a per-request source `file_cache` across snippet extraction and cluster merging so each source file is read at most once per `code_context` call.
4. **`smart_context_v2` fallback refinements:**
   - Normalized constructor targets to their enclosing class in `collect_graph_stages`'s empty-impact `References` fallback, derived bare and qualified `I<Name>` interface targets, and ordered results constructors-first with per-owner deduplication.
   - Anchored constructor snippets at `start_line` so parameter lists and dependency wiring are not skipped.
   - Promoted cross-file production composition roots calling `>= 2` query anchors on multi-anchor flow queries, and capped test-path symbols at 1 in `context_from_find` when `>= 2` production symbols exist and tests were not requested.
   - Added same-file prefix-sibling glue for short module-level wrapper functions (`<= 15` lines, `<prefix>_*` within `±30` lines, cap 6).
5. **Generation-scoped reference resolution and Roslyn worker caches:** Added lazy `CachedRefResolution` inside `ParsedGenerationGraph`/`ExtractedRepository` (skipping repeated 180k-ref `ReferenceResolver::resolve_all` rebuilds on every relationship query), a bounded `SEMANTIC_WORKER_CACHE` (≤ 64 entries keyed by immutable `(repository_identity, generation, operation, symbol, limit, fidelity, with_dispatch)`), and qualified-interface-first single-hit short-circuiting in `collect_graph_stages`'s empty-impact `References` fallback.

## Addendum (2026-12-24): Sibling-worktree read fallback, incremental seeding, and shipped-default tool order

1. **Sibling-worktree read fallback (non-strict mode):** Added `latest_sibling_generation` so an unindexed checkout sharing `repository_identity` with another published checkout/worktree serves immediately from the newest compatible sibling generation (with `index_stale_served` + `dirty_files` banners) while background indexing completes. Strict mode (`allow_stale: false`) continues to fail closed with `MissingIndex`.
2. **Incremental sibling publish seeding:** When `publish_index_for` finds no local generation and exact `reuse_sibling_generation` misses (e.g., different branch/HEAD), it seeds file parts (and matching vectors) from `latest_sibling_generation` in both directions (main ↔ linked worktree), avoiding cold full re-extraction.
3. **Shipped-default tool ordering:** Under `smart_context_v2` (shipped default), `tools/list` orders `code_context` first and `repo_status` last; `RetrievalProfile::baseline()` keeps the exact `contracts/product/mcp-tools.v1.json` order.

## Addendum (2026-12-28): Stateless MCP `2026-07-28` discovery fields for Codex 0.180

Codex 0.180 opens bare local MCP servers with `server/discover` (`protocolVersion: 2026-07-28`) instead of `initialize`; its `rmcp` client rejected the server with `invalid server/discover result: missing field ttlMs`. Added required `ttlMs` + `cacheScope` to `server/discover` and `resultType` + `ttlMs` + `cacheScope` to `tools/list` responses so stateless clients can load the six tools.
