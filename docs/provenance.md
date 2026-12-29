# Provenance of `vendor/tokensave/`

`vendor/tokensave/` is a copy of [`tokensave-core`](https://github.com/tokensave-dev/tokensave-core)
(MIT, Copyright (c) 2025 Enzo Lombardi), extracted upstream from
[TokenSave](https://github.com/aovestdipaperino/tokensave), with local modifications.

| | |
| --- | --- |
| Upstream tag | `v0.1.9` |
| Upstream commit | `c06311a` |
| Licence file | `vendor/tokensave/LICENSE` (sha256 `08e7979a...22aa0`), unchanged from upstream |

This replaces the previous monolithic TokenSave `7.16.0` (`6ab9ca2`) base described in
older ADRs. See [ADR 0023](adr/0023-migrate-vendored-engine-to-tokensave-core-0-1-9.md)
for the migration rationale and test evidence.

## Local modifications

On top of `tokensave-core` `v0.1.9` (`c06311a`), the following areas carry local changes:

| File(s) | What changed |
| --- | --- |
| `src/db/connection.rs`, `src/db/mod.rs`, `src/db/queries/{mod,edges,files,nodes,search,unresolved}.rs` | Staging bulk-write tuning, incremental SQLite reflink/delta update support, search ranking helpers (`search_executable_bodies_bm25`, `search_nodes_by_name_substring`, `search_nodes_by_name_substring_ranked`), and FFI bulk-loader wiring |
| `src/db/staging_ffi.rs` | New module: direct `sqlite3_bind` FFI bulk loader for staging writes, hardened for exclusive access |
| `vendor/libsql/src/connection.rs`, `vendor/libsql/src/local/impls.rs` | Minimal hook exposing the underlying raw SQLite connection handle for `staging_ffi.rs` |
| `src/tokensave/mod.rs`, `src/tokensave/query.rs` | `ranked_node_search` / `ranked_node_search_with`, `I`-prefix interface matching, in-window mid-name type-definition boost, and `ranked_search_tests` |
| `src/types.rs`, `src/extraction/ts_state.rs` | Same-line unique node IDs (`issue_unique_node_id` / `peek_unique_node_id`) and `emitted_use_node_ids` |
| `src/extraction/{csharp,python,rust}_extractor.rs` | Unique same-line node IDs, extractor hot-path tuning, C# root-overload hardening, Python duplicate `Use` deduplication and `visit_named_lambda_assignment`, Rust inherent `impl` `Implements` references |
| `src/resolution/resolver.rs` | Python dot-segmented import indexing and `Class \| InnerClass` call matching, Rust `Implements` matching for `Struct \| Enum`, namespace-qualified C# static calls, and hopeless-reference pruning |
| `Cargo.toml`, `Cargo.lock` | `tokensave-core` manifest and lockfile updated for local `staging_ffi.rs` dependencies |

## Omissions

| Path | Why |
| --- | --- |
| `.git/`, `target/` | VCS metadata and build outputs |
| `AGENTS.md`, `codegraph/` | Agent guidance inside `vendor/` would steer agents working in this repository (ADR 0019) |
| `.github/` | Upstream CI workflows not used in this repository |
| `benchmarks/` | Upstream benchmark datasets and assets not needed to build or audit the engine |
| `docs/superpowers/` | Upstream planning notes; not needed to build or audit |
| `scripts/` | Upstream helper scripts not used by this product |
| `vendor/tree-sitter-cobol/`, `vendor/tree-sitter-protobuf/`, `vendor/tree-sitter-wgsl/` | Upstream ships these grammar sources with no licence file. They are compiled only under `lang-cobol`, `lang-protobuf`, and `lang-wgsl`, which this product never enables (`default-features = false, features = ["lite"]`) |

## Retained nested vendor directories

| Path | Licence | Status |
| --- | --- | --- |
| `vendor/libsql/` (`0.10.0`, commit `0653c578`) | MIT (`LICENSE.md`, sha256 `cecf5898...8152`) | Active; root `Cargo.toml` patches `libsql` to it |
| `vendor/tree-sitter-actionscript/` (commit `12fc0c4c`) | MIT (`LICENSE`, sha256 `090444ac...b50`) | Retained; not compiled under `lite` |
| `vendor/tree-sitter-gdscript/` (commit `495cf07d`) | MIT (`LICENSE`, sha256 `d724405c...75f`) | Retained; not compiled under `lite` |

## What the product enables

`Cargo.toml` builds `tokensave-core` with `default-features = false, features = ["lite"]`.
Upstream supports many more languages; this product claims tested behaviour only where
[`README.md`](../README.md) says so.
