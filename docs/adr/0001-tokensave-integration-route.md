---
id: ADR-0001
---
# ADR 0001: TokenSave integration route

Status: accepted for the Phase 0 evaluator spike; no production façade authorized

## Context

The retrieval evaluator needs deterministic graph queries without exposing TokenSave's full tool surface to Codex. The spike inspected the locally installed executable, upstream source and license, the public Rust surface, schema and migration behavior, synchronization, branches/worktrees, cancellation, and measured startup/query cost. Detailed evidence is preserved in `docs/research/tokensave-integration-evidence.md`.

Verified on 2026-08-19:

- Local TokenSave is `7.9.0`, MIT licensed. Upstream tag `v7.9.0` resolves to commit `3aee4820fc889a4d346892a953ced487661dec3`; `7.10.0` was already available and was not silently substituted.
- The Rust API exposes initialization, read-only/branch opening, synchronization, and query methods, but it also couples consumers to Tokio, native grammars, a tree-sitter Git dependency, a vendored libSQL patch, and internal database types.
- Database schema version 16 uses sequential exclusive migrations. Synchronization uses an atomic PID lock and dirty sentinel; readers use WAL/busy timeout behavior.
- Branch databases are opt-in. Untracked branches can fall back to an ancestor with a warning. Each worktree should have its own index; nested worktree mismatch can otherwise return stale or missing symbols.
- `tokensave serve` and `tokensave tool` dispatch through maintained engine methods without exposing tools to an agent. The MCP loop has no per-request cancellation token in 7.9.0, so a host must enforce deadlines and restart/kill a stuck child.
- Local one-shot observations were approximately 130 ms for status and 122 ms for search on a 67-file, 1.8 MB database. These observations are not an SLA.

## Decision

Use a hidden CLI subprocess adapter for Phase 0 direct queries. Pin the binary version and archive hash in any reproducible evaluation environment, require an explicit repository root, bound each call with a host timeout, record stderr and exit status as hashed evidence, and surface index/branch/worktree warnings. One-shot `tokensave tool` calls provide the clearest cancellation boundary. A later prototype may use one persistent `tokensave serve` child only if measured startup cost warrants the extra lifecycle code.

The adapter is evaluator infrastructure. It is not the future public façade API.

## Rejected alternatives

- Direct Rust linking: feasible, but unjustified coupling and no demonstrated stable library contract.
- Maintained fork: no required upstream change has been identified; a fork adds merge, migration, and security burden.
- Clean-sheet indexer: duplicates extraction, graph resolution, FTS, migrations, locking, branch/worktree behavior, and MCP dispatch without evidence of better semantics.

## Risks and open evidence

- The exact production pin should be chosen deliberately because local 7.9.0 is no longer latest.
- Per-call timeout enforcement and stale-index classification need exercised failure fixtures before production use.
- Direct engine precision/recall remains unknown until the draft cases are fixed to real repository commits and manually verified.
- A façade, fork, Roslyn backend, or repeated agent benchmark remains out of scope and requires a later decision.

