# ADR 0023: Migrate vendored engine to `tokensave-core` 0.1.9

Status: accepted.

## Context

`vendor/tokensave/` previously carried the monolithic TokenSave `7.16.0` (`6ab9ca2`) crate, including unused CLI, MCP server, and agent-installer modules, plus a vendored `libsql 0.9.30` with a local double-close patch and a `git = ...` dependency on `tokensave-large-treesitters` that stalled Cargo's `libgit2` fetcher on submodules.

Upstream extracted the pure indexing, graph, and query engine into [`tokensave-dev/tokensave-core`](https://github.com/tokensave-dev/tokensave-core) (`v0.1.9`, commit `c06311a`), bringing:
- C# extraction and resolution fixes: positional `record` properties and base lists, attributes, unannotated interface visibility, same-type overload disambiguation, `partial` `reopens` edges, file-scoped `namespace X;`, nested local functions, `new T(...)` constructor resolution, non-duplicated qualified names (`src/Shop.cs::Cart::Add`), `record struct` as `struct`, and reduced receiver/BCL fallback noise (`#1233`, `#1310`, `#1109`).
- Database & lock fixes: `db::held_file` preserving SQLite POSIX locks when inspecting WAL headers (`#1372`), busy-timeout + transient lock retries, `ambiguous_calls` cleanup on incremental updates (`#1398`), and `.gitignore`/unindexable staleness fixes.
- Build & dependency hygiene: `libsql 0.10.0` (`core` feature only, dropping 73 unused network/TLS crates and resolving RustSec advisories), `serde_json 1.0.157`, and crates.io `tokensave-large-treesitters 0.5.0`.

## Decision

- Replace `vendor/tokensave/` with `tokensave-dev/tokensave-core` `0.1.9` (`c06311a`), preserving `LICENSE` (MIT) and excluding `.git`, `AGENTS.md` (per ADR 0019), `.github`, and `benchmarks`.
- Point `Cargo.toml` `tokensave` dependency at `package = "tokensave-core", path = "vendor/tokensave", default-features = false, features = ["lite"]` and keep `[patch.crates-io] libsql = { path = "vendor/tokensave/vendor/libsql" }`.
- Re-apply our local engine patches cleanly on top of `0.1.9`:
  - `src/db/queries/search.rs`: `search_executable_bodies_bm25`, `search_nodes_by_name_substring`, `search_nodes_by_name_substring_ranked`.
  - `src/tokensave/mod.rs` & `src/tokensave/query.rs`: `ranked_node_search`, `ranked_node_search_with`, `I`-prefix interface matching, in-window mid-name type definition boost, and `ranked_search_tests`.
  - `src/types.rs` & `src/extraction/ts_state.rs`: `issue_unique_node_id` / `peek_unique_node_id` and `emitted_use_node_ids`.
  - `src/extraction/csharp_extractor.rs`, `python_extractor.rs`, `rust_extractor.rs`: `state.issue_node_id(...)`, Python duplicate `Use` dedup + `visit_named_lambda_assignment`, Rust inherent `impl` `Implements` refs alongside upstream `Reopens`.
  - `src/resolution/resolver.rs`: Python dot-segmented import indexing + `Calls` accepting `Class | InnerClass`, Rust `Implements` accepting `Struct | Enum`, and namespace-qualified C# static calls (`Namespace.Type.Method()`) in `try_csharp_typed_match`.
- Bump `CSHARP_EXTRACTOR_VERSION`, `PYTHON_EXTRACTOR_VERSION`, and `RUST_EXTRACTOR_VERSION` to `core-0.1.9-product.1`, so existing persisted indexes require `symbolgraph index` rebuild (`index_migration_required`).

## Verification

- `cargo fmt --all -- --check`: passed.
- `cargo clippy --workspace --all-targets --all-features -- -D warnings`: passed (0 workspace warnings).
- `cargo test --workspace --all-features`: 256 passed, 0 failed (`1` CLI unit, `1` CLI integration, `225` `retrieval-core`, `29` `retrieval-protocol`).
- `cargo test --manifest-path vendor/tokensave/Cargo.toml --no-default-features --features lite --lib ranked_search_tests`: 8 passed, 0 failed.
- Pester public seam & MCP suites: 32 passed, 0 failed (`IndexLifecyclePublicSeam`, `CodeContextPublicSeam`, `RelationshipsPublicSeam`, `RelatedTestsPublicSeam`, `CodeImpactPublicSeam`, `InterfaceImplementationsPublicSeam`, `McpProtocol`), plus `check_request_lifecycle.py` (4/4 PASS).
- `csharp-dispatch` (10 targets): `recall=1.0`, `unexpected=0`, `forbidden_hits=0`, `certain_dispatch_errors=0`, `errors=0`, `passes=true`.
- The reference corpus full index: `27.0s`, `index.db` size `150 MB`.
- The reference corpus canonical eval (81 scored cases):
  - vs `r0` baseline: WORKFLOW Recall `1.55x` (`0.647`), Precision `2.36x` (`0.220`), F1 `2.15x` (`0.329`) at `0.98x` bytes; OVERALL F1 `1.84x` (`0.331`) at `0.97x` bytes.
  - vs pre-upgrade `r7` (`smart_context` on `7.16.0`): `development` `+0/-0` (`F1 1.02x`), `paraphrase` `+0/-0` (`F1 1.00x`), `engine` `+0/-0` (`F1 1.01x`), `legacy` `+2/-4` (`F1 0.94x`).
