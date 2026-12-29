---
id: ADR-0010
---
# ADR 0010: Tool-surface guidance (TokenSave pattern)

- Status: implemented (2026-08-29)
- Supercedes: the "guidance belongs in the harness prompt" assumption behind
  ADR 0009's prompt-first fixes (0009's extraction and ambiguity fixes stand;
  its prompt-carried field contract is now shipped in the tool surface).

## Context

The product's only client-visible guidance surface is the MCP tool contract
(`tools/list` names, descriptions, and JSON-Schema request shapes). Downstream
users are arbitrary MCP clients we cannot inject a system prompt into, so any
contract that lives only in the episode-runner harness prompt is invisible to
them and makes the benchmark measure a bespoke agent rather than the product.

Vendored TokenSave (the reference control) ships its guidance *in the tool
surface*: multi-sentence tool descriptions, rich per-property JSON-Schema
descriptions that teach usage and truncation semantics, MCP `annotations`
(`readOnlyHint`/`title`), and `anthropic/alwaysLoad` on the core search and
context tools. Its harness prompt only adds task framing and budgets.

Our surface shipped six one-liner descriptions ("Find bounded code symbols")
and request schemas with empty `query`/`question`/`symbol`/`kind` properties;
every field contract and retrieval convention lived only in
`retrieval/workflow_episode.py::build_prompt`.

## Decision

Ship the durable retrieval contract in the MCP tool surface, following the
TokenSave layout, at a bounded token cost:

1. **Tool descriptions** are expanded from one-liners to 2-4 sentence
   semantics: what each tool returns (exact declared names, repository-relative
   paths, spans, resolution kinds), when to use it, and the ambiguity contract
   ("all bounded candidates are listed; ambiguity is never collapsed to a
   single winner"). Implemented in
   `crates/retrieval-protocol/src/lib.rs::tool_definitions`.
2. **Request-schema property descriptions** document every input:
   `query`/`question`/`symbol` disambiguation, `kind`/`direction` pairing,
   `references` targets the qualified class type not its constructor,
   `detail` compact/expanded + when to expand, per-call `limit`/`max_bytes`
   expansion rule, `timeout_ms` bounds. Implemented in the six
   `contracts/product/*-request.v1.schema.json` files (embedded at build time).
3. **MCP annotations** mirror TokenSave: `readOnlyHint` + `title` on all six
   tools, `anthropic/alwaysLoad` on `repo_status`, `code_find`, and
   `code_context` (the always-front-loaded core).
4. **The harness `build_prompt` stops duplicating the contract**: it keeps task
   framing, eval answer-contracts (verbatim restatement, ambiguity/negative
   scoring phrases the oracle checks), per-episode routing recipes, and eval
   budgets. It no longer restates the tool field contract.
5. **Eval-scoring mechanics stay out of the product**: the oracle's
   answer-level requirements ("explicitly state that multiple qualified
   candidates exist", word bans on `only`/`unique`, exact-identifier
   restatement) remain harness-prompt text; the product surface only states
   the honest-behavior semantics they derive from.

Added context is bounded: ~same tokens the harness prompt dropped, and shipped
once per session (`tools/list`) rather than only inside a benchmark prompt.

## Consequences

- Every downstream MCP client now receives the field contract, truncation and
  expansion semantics, and ambiguity honesty in the schemas, without needing
  our prompt.
- Product binary SHA changes (`3665fd7d…` → `a46e96ea…`): the tool surface is
  part of the shipped artifact; index/engine behavior is otherwise unchanged.
- The benchmark's authoritative comparison must re-run at `max` with the final
  surface (same-model paired product/control), because any prior product
  numbers measured a different (prompt-only) surface. No further surface
  changes before that run.
- Adding a seventh tool or changing tool names/contracts now requires an ADR
  and schema/version churn, per the interface rules.

## Validation

- `python3 -m unittest tests.test_workflow_episode`: 118 pass (new
  `test_tool_contract_lives_in_request_schemas` asserts the contract ships in
  the schemas and the prompt no longer duplicates it).
- `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets
  --all-features -- -D warnings`, `cargo test --workspace --all-features` all
  green.
- Live `tools/list` against `target/release/retrieval serve --stdio` shows six
  tools with annotations, alwaysLoad flags, and fully documented properties.

## 2026-08-29 amendment: separate machine and model representations

The paired `max` baseline preserved 20/24 correct answers but used 615,929
model tokens and exposed 794,984 bytes of MCP results to the model. A global
row cap reduced deterministic payload by only 0.69% and could hide evidence,
so it was rejected.

Successful responses now keep the complete versioned response in
`structuredContent` while `content[0].text` carries a smaller projection for
the model:

- `repo_status` remains complete because changing it altered the agent's
  initial retrieval trajectory.
- `code_find` uses compact keyed JSON and retains qualified names, signatures,
  kinds, paths, line ranges, match reasons, counts, truncation, and warnings.
- Context, relationship, impact, and test results use line-oriented evidence
  while retaining signatures, snippets, resolution kind, confidence,
  provenance, warnings, and truncation.

The Python extractor also reads up to 32 lines before a selected declaration,
but caps that lead-in so it can never displace the declaration body. This
restored the discovery-wrapper case without increasing the public response
schema.

Run `compact-keyed-final-20260829`, using product binary SHA-256
`5f76edbabc7b769c21cb2570979aba831f79130893bae80c7e9dd74c79880c8f`, completed
the same 24 development episodes at 20 correct, 4 partial, and 0 incorrect.
Compared with the paired product baseline, model tokens fell from 615,929 to
504,312 (−18.12%) and agent-visible MCP bytes fell from 794,984 to 512,935
(−35.48%). The six-tool interface and full `structuredContent` schemas are
unchanged.

The saved sessions were scored with `workflow-fact-atoms-v3`. Version 3 fixes
one scorer defect: a prohibited certainty phrase preceded by local negation
(for example, “not statically guaranteed”) is no longer treated as an
affirmative certainty claim. The same positive phrase without negation still
fails. Re-scoring changed only episode 016 from incorrect to correct; its two
required facts were already present. Both arms of the paired baseline were
also re-scored with v3 and their statuses were unchanged.
