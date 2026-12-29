---
id: ADR-0004
---
# ADR 0004: Owned six-tool interface and adapter seam

Status: accepted for Stage 1

Date: 2026-08-19

## Context

The product must be easier for an agent to select and compose than the upstream
TokenSave tool surface, while still reusing the pinned engine where it saves work.
The exact source base is TokenSave `7.10.0`, commit
`b4aba43026c17138101d5d34840fc48db6234fb8`. The current workspace proves an
in-process C# exact-find path and one direct-caller path: `retrieval-core` calls the
vendored `CSharpExtractor` and `ReferenceResolver`; `retrieval-cli query find` and
`query relationships` serialize bounded results.

## Decision

The owned v1 contract has exactly six task-shaped operations:
`repo_status`, `code_find`, `code_context`, `code_relationships`, `code_impact`,
and `code_tests`. The names and meanings are owned by this product; TokenSave
tools, node IDs, database files, migrations, and call choreography are not public
compatibility promises.

`retrieval-core` is the single domain seam for requests, responses, budgets,
provenance, errors, and lifecycle. The CLI and `retrieval-protocol` stdio MCP
adapter call that seam rather than duplicate retrieval or ranking logic.
Serialization is versioned by the product schemas, with a common query-response
envelope.

## Current slice and pending work

`code_find` has an exact/fuzzy-name C# path through the vendored v7.10 source and
both adapters. `retrieval serve --stdio` negotiates supported MCP protocol versions
through the current `2026-07-28` discovery/initialization flow, lists exactly the
six owned tools, serves `code_find`, returns JSON-RPC parse/method errors, remains
available after malformed input, and shuts down cleanly. Tool arguments reject
unknown fields and enforce the implemented operation's explicit response and time
budgets; full JSON Schema validation remains adapter work. `repo_status` reads
an explicitly configured external generation without refreshing it, and `code_find`,
`code_context`, `code_relationships`, and `code_tests` use the same persisted core seam when the
server is configured with `--state-dir`; stale and missing generations remain typed
errors rather than falling back to fresh extraction. `code_relationships`
has depth-one incoming callers and outgoing callees using owned canonical C# names,
inherited resolution, and an owned field-receiver refinement when same-named C#
methods would otherwise collide. Compiler-resolved interface implementations use
the narrow Roslyn worker. The same `code_relationships` tool now accepts incoming
`references` queries for C# types and returns distinct `references`/`constructs`
edges with exact compiler and use-site provenance; no seventh tool was added.
`code_tests` returns direct-call test evidence without
adding naming-only substitutions. The current `code_context` path composes bounded
symbol discovery with repository-contained declaration snippets and provenance.
Its default `detail: compact` mode keeps discovery candidates lightweight and hydrates
only selected evidence at up to 40 lines/2 KiB per snippet; callers can explicitly
request `detail: expanded` for 180 lines/12 KiB. Persisted questions can compose
bounded tests, callers, and impact stages inside the same public call. Qualified
identities extracted from the question remain the anchor for those stages, so graph
evidence does not silently drift to a bare-name match. The final serializer clears
hydrated snippet text from lowest-priority evidence, then omits evidence if needed,
until the caller's byte budget is met; result counts and truncation remain explicit.
Only fresh queries whose requested graph stage needs a persisted generation report
`graph_context_planning_pending`. Other relationship kinds and depths remain staged
work. `code_impact` v1 is limited to a persisted current-snapshot,
depth-one direct-caller review radius for one qualified symbol. It separately marks
test-path callers as likely candidate tests and explicitly returns `baseline: null`;
file, Git-diff, transitive, and public-contract impact require a later versioned contract.
The adapter returns per-call deadline errors and bounds concurrent
calls; MCP cancellation aborts the corresponding adapter task. Cooperative
cancellation cannot yet stop already-running blocking extraction, so work may continue
after the adapter reports a timeout or cancellation.

Structured relationship evidence is a wire-shape change, so successful
`code_context` responses use response schema version 2. The version-1 response
schema remains frozen; the input request stays at version 1, and common typed error
envelopes retain their shared version-1 contract.

## Feature 003 composition-routing characterization

The pinned TokenSave 7.10 control has no `max_bytes` argument. Its
`tokensave_context` handler accepts task-shaped context with optional
`include_code`, `max_code_blocks`, and `max_code_lines`; it is not a direct
replacement for the product response contract. Private main-shell probes showed
that unguided TokenSave returned 0/2 facts after 12 calls, while source-guided
TokenSave still returned 0/2 in 7 calls. Product returned 2/2 in 7 calls when
the startup question was routed to `App.OnStartup` with expanded selected
evidence. The owned six-tool interface therefore remains unchanged: the
product composes a bounded startup answer within `code_context`, while the
evaluator gives each surface only its supported request controls.

The deterministic 24-case single-context comparison at the pinned reference-corpus
revision reproduced the changed budget seam directly: Product returned five correct,
nineteen partial, and zero incorrect raw-evidence answers, while the official TokenSave
7.10 control returned zero correct, twenty-four partial, and zero incorrect. One Product
case (`dev-amb-discover-011`) returned `response_budget_too_small` at its exact 16,384-byte
budget before final response compaction; the faithful Rust regression now returns a
bounded structured response. This is diagnostic retrieval evidence, not the unavailable
pinned-Luna workflow, and no jointly-correct efficiency claim is derived from it.

## Consequences

This keeps the public surface small while allowing inherited indexing and parsing
to remain behind a deep owned module. Every new operation must add a core contract
and adapter conformance test; adding a seventh agent-visible tool requires a new
ADR.

References: [`mcp-tools.v1.json`](../../contracts/product/mcp-tools.v1.json),
[`query-response.v1.schema.json`](../../contracts/product/query-response.v1.schema.json),
[`code-find-request.v1.schema.json`](../../contracts/product/code-find-request.v1.schema.json),
[`code-find-response.v1.schema.json`](../../contracts/product/code-find-response.v1.schema.json),
[`code-relationships-request.v1.schema.json`](../../contracts/product/code-relationships-request.v1.schema.json),
[`code-relationships-response.v1.schema.json`](../../contracts/product/code-relationships-response.v1.schema.json),
and [`ADR 0002`](0002-derivative-source-reuse-and-update-strategy.md).

## Module-scoped context intent (2026-09-30)

An opening `In <qualified module/namespace>, ...` can request definitions
within that scope rather than the container as an exact symbol. When the
qualifier does not resolve to a definition, `code_context` retains only indexed
definition descendants of that qualified scope and marks their evidence
`qualified_scope_for_question`. Existing exact definitions still take precedence;
missing scopes/symbols remain observable qualified misses. No bare-name fallback
or shared-ranker change is introduced.

A scope is not a callable graph anchor. Scoped declaration evidence is returned
with `graph_context_planning_pending` when the question also requests a graph
stage; callers must name an actual declaration for relationship evidence.
All response schemas, budgets, and CLI/MCP core routing remain unchanged.

The regression uses an independently constructed Python module, an unrelated
same-name function, and explicit missing-symbol/scope controls. It reproduces
the baseline empty result before the fix without relying on corpus identifiers.

The opening scope also survives compound questions naming multiple declarations.
It is parsed independently of the direct-symbol lookup heuristic, then applied
before the public evidence limit. The regression names both synchronous and
asynchronous entrypoints: previously an unrelated same-name function occupied
a slot and displaced an in-scope lambda wrapper. Scope filtering restores the
wrapper without changing shared ranking. Compound missing-scope controls still
report qualified misses.

Explicit opening scopes now constrain persisted context candidate sourcing as
well as final evidence selection. Each query retains its existing ranker
(task ContextBuilder or focused ranked_node_search); the owned seam widens
the search window until enough canonical in-scope candidates survive or the
validated database node count is exhausted. Filtering is stable and happens
before the focused-query and aggregate candidate quotas. Scoped task gathering
does not apply the global two-per-file diversity cap before scope filtering.
Unscoped requests retain the existing path and quotas. This is bounded adaptive
overfetch, not a scoring change; database-side scope filtering is the upgrade
path if broad-match scoped requests show unacceptable latency.

A public persisted-context regression adds 24 unrelated copies of a Python
module. Previously the scoped async implementation vanished at both 12 KiB and
64 KiB response budgets. It now survives together with both entrypoints and
all three wrappers, within the eight-item limit and requested byte bounds.
