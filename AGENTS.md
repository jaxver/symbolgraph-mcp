# AGENTS.md

## Project

`symbolgraph-mcp` is a local-first code retrieval tool for coding agents. It indexes a repository into a symbol graph and answers six task-shaped questions over MCP (stdio) or a CLI. It is a derivative of [TokenSave](https://github.com/aovestdipaperino/tokensave), vendored under `vendor/tokensave/` (see `docs/provenance.md`), behind an independently owned interface.

Primary target: reliable retrieval for large mixed repositories, starting with compiler-resolvable C# relationships (a Roslyn worker in `workers/csharp-semantic/`).

## Layout

| Path | Role |
| --- | --- |
| `crates/retrieval-core` | Indexing, generations, ranking, C# semantic seam, query logic |
| `crates/retrieval-protocol` | MCP stdio server and request/response adapters |
| `crates/retrieval-cli` | The `symbolgraph` binary; same core calls as MCP |
| `contracts/product/` | JSON schemas for every request and response |
| `workers/csharp-semantic/` | Roslyn worker (.NET) for compiler-resolved C# facts |
| `vendor/tokensave/` | Vendored upstream engine; modifications listed in `docs/provenance.md` |
| `docs/adr/` | Decision history |

## Hard boundaries

- The product calls the vendored engine in process. It must not depend on an installed TokenSave executable or expose TokenSave's tool surface.
- Keep the agent-facing MCP surface at six tools (`repo_status`, `code_find`, `code_context`, `code_relationships`, `code_impact`, `code_tests`). A seventh needs an ADR.
- No hidden fallback from semantic relationships to name matching. Mark unresolved or ambiguous results honestly.
- Every relationship states its resolution kind: compiler-resolved, syntax-resolved, convention-derived, or runtime-unknown.
- Every response is bounded by caller-supplied budgets and carries repository-relative provenance. Public IDs contain no absolute paths.
- CLI and MCP call the same core interface; do not duplicate query logic.
- Index state lives outside the target repository by default. Never write metadata into an indexed checkout.
- No remote indexing or source upload.
- Changes inside `vendor/tokensave/` must be recorded in `docs/provenance.md`, and the diff against the upstream tag must stay reproducible.

## Workflow

1. Write a failing test first, then the minimal change, then refactor.
2. Run the narrowest test first, then the workspace.
3. Update contracts, ADRs and docs in the same change as behaviour.

Required before completion:

```text
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features
```

Tests that need the C# worker build it with `dotnet build` once per test process. Without a .NET SDK those tests report the worker as unavailable.

## Commits

Conventional Commits: `<type>(<scope>): <imperative summary>`. Do not commit local indexes, `target/`, `bin/`, `obj/`, or any output containing absolute user paths.
