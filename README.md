# symbolgraph-mcp

[![CI](https://github.com/jaxver/symbolgraph-mcp/actions/workflows/ci.yml/badge.svg)](https://github.com/jaxver/symbolgraph-mcp/actions/workflows/ci.yml)

Part of [agentic-dev-stack](https://github.com/jaxver/agentic-dev-stack).

Local-first code retrieval for coding agents. It indexes a repository into a symbol graph and answers six task-shaped questions over [MCP](https://modelcontextprotocol.io) (stdio) or a CLI. It is built for large mixed C#, Python and Rust repositories, with compiler-resolved C# relationships from a Roslyn worker.

It is a derivative of [`tokensave-core`](https://github.com/tokensave-dev/tokensave-core) (MIT, extracted from [TokenSave](https://github.com/aovestdipaperino/tokensave)): the indexing, parsing and storage engine is vendored and called in process behind an independently owned interface. See [Relationship to tokensave-core](#relationship-to-tokensave-core).

**Status: experimental, v0.1.0.** It was developed inside a larger private evaluation repository and extracted from it. See [What is and is not verified](#what-is-and-is-not-verified).

## What it answers

Under the shipped `smart_context_v2` default profile, MCP `tools/list` advertises `code_context` first and `repo_status` last (`RetrievalProfile::baseline()` keeps the contract manifest order):

| MCP tool | Question |
| --- | --- |
| `code_context` | What bounded context best answers this development question? (primary one-shot tool) |
| `code_find` | Where is this symbol or concept defined? |
| `code_relationships` | What calls, implements or references this symbol? (callers, callees, implementations, references) |
| `code_impact` | What is affected if this symbol changes? |
| `code_tests` | Which tests exercise this symbol? |
| `repo_status` | Does the index match this repository, commit, branch and worktree? Is it stale? |

Budget parameters (`limit`, `max_bytes`, `timeout_ms`, `depth`, `direction`) are optional in MCP calls — adaptive server defaults apply automatically, and explicit invalid values still fail with `invalid_request`. Every response carries repository-relative provenance and states how each relationship was resolved: `compiler_resolved`, syntax-resolved, convention-derived, or runtime-unknown. A relationship the tool cannot resolve is reported as unresolved or ambiguous; it is never silently replaced by a name match. Request and response shapes are JSON Schemas in [`contracts/product/`](contracts/product).

Index state is kept outside the repository (`--state-dir`), in immutable generations backed by a content-addressed shared part store (schema v3 binary zlib parts) with linked-worktree isolation and sibling-worktree generation reuse/seeding: one writer publishes atomically and readers see a consistent generation. Nothing is written into the indexed checkout and nothing leaves the machine.

## Build

Requires Rust 1.95 (pinned by `rust-toolchain.toml`).

```bash
cargo build --release          # target/release/symbolgraph
```

### C# compiler semantics (optional)

Without the worker, C# is indexed at syntax level, and queries that need the compiler (`code_impact` dispatch callers, compiler-resolved callers and references) return an explicit `C# semantic worker is unavailable` error. To enable it, build the worker with a .NET SDK (`net10.0`; the worker references the SDK's bundled Roslyn assemblies and restores nothing from NuGet):

```bash
dotnet build workers/csharp-semantic/CSharpSemantic.Worker/CSharpSemantic.Worker.csproj -c Release
export SYMBOLGRAPH_CSHARP_WORKER=$PWD/workers/csharp-semantic/CSharpSemantic.Worker/bin/Release/net10.0/CSharpSemantic.Worker.dll
```

A release binary looks for the worker at `SYMBOLGRAPH_CSHARP_WORKER`, then as `CSharpSemantic.Worker.dll` beside the executable. Debug builds also try the worker's build output in the source checkout. The worker never builds or runs the target repository's code. Protocol details: [`workers/csharp-semantic/README.md`](workers/csharp-semantic/README.md).

## Use

```bash
symbolgraph index  /path/to/repo --state-dir /path/to/state     # full index
symbolgraph update /path/to/repo --state-dir /path/to/state     # incremental (reflink/delta SQLite)
symbolgraph status /path/to/repo --state-dir /path/to/state

symbolgraph query find          --repo /path/to/repo --state-dir /path/to/state --query Report
symbolgraph query relationships --repo /path/to/repo --state-dir /path/to/state --symbol Sample.Report.Build --kind callers
symbolgraph query impact        --repo /path/to/repo --state-dir /path/to/state --symbol Sample.Report.Build
```

On the synthetic fixture in `crates/retrieval-core/testdata/csharp-dispatch/repo`, with the worker enabled, `query impact` reports:

- `Sample.DirectUser.Run <- Sample.Report.Build (direct_caller)`
- `Sample.Mixed.Both <- Sample.Report.Build (direct_caller)`
- `Sample.Controller.Execute <- Sample.Report.Build (possible_dispatch_caller)`

`Controller.Execute` reaches `Report.Build` only through an interface, so it is reported as a possible dispatch caller rather than a direct one. With the worker disabled the same query fails with `C# semantic worker is unavailable`.

### As an MCP server

```json
{
  "mcpServers": {
    "symbolgraph": {
      "command": "/path/to/symbolgraph",
      "args": ["serve", "--stdio", "--repo", "/path/to/repo", "--state-dir", "/path/to/state"],
      "env": { "SYMBOLGRAPH_CSHARP_WORKER": "/path/to/CSharpSemantic.Worker.dll" }
    }
  }
}
```

The server supports stateful `initialize` (`2024-11-05`+) and stateless MCP `2026-07-28` discovery (`server/discover` returning `resultType`, `ttlMs`, `cacheScope`, and `io.modelcontextprotocol/serverInfo`), plus `tools/list` (six tools, returning `resultType`, `ttlMs`, and `cacheScope`) and `tools/call`. When `--repo` is omitted and the client advertises `capabilities.roots`, it queries `roots/list` to bind the workspace dynamically.

By default, stale indexes serve immediately with a warning banner listing `dirty_files` while a background refresh runs, and unindexed checkouts reuse a compatible sibling-worktree generation when available or start background indexing with non-error guidance. Pass `--strict-index` to restore fail-closed `isError: true` behavior. CLI commands are always fail-closed.

## What `smart_context_v2` adds

Enabled in the shipped default profile (ablatable via `RetrievalProfile::baseline()`):

- Generated-file demotion (`.g.cs`, `.designer.cs`, `.generated.`, `.pb.go`, `_pb2.py`, `/obj/`, etc.)
- Bounded multi-endpoint flow tracing across `Calls`/`Uses`/`Implements`
- Intra-file graph glue and read-equivalent contiguous snippet cluster merging (8 KiB top-1 cap, 4 KiB secondary cap)
- Read-only query-time dynamic-dispatch boundary detection (`computed_call`, `reflection_invoke`, `typed_bus_dispatch`, `delegate_or_event_dispatch`)
- Sibling-worktree generation reuse/seeding across primary checkouts and linked worktrees

See [ADR 0024](docs/adr/0024-mcp-adoption-and-smart-context-v2.md) for details.

## Languages

| Language | How it is indexed |
| --- | --- |
| C# | tree-sitter syntax graph, plus compiler-resolved callers, implementations, references and dispatch through the Roslyn worker |
| Python | tree-sitter syntax graph; relationships are syntax-resolved |
| Rust | tree-sitter syntax graph; relationships are syntax-resolved |

The vendored engine can parse many more languages, but this product builds it with `default-features = false, features = ["lite"]` only and makes no claim about other languages. Only C# has compiler-level semantics.

## Optional: embedding candidates

A profile can add [Potion Code](https://huggingface.co/minishlab/potion-code-16M-v2) static embeddings (MIT, run in process) as an extra candidate source. This is **off by default**: on the author's private reference corpus it produced no significant gain (ADR 0016). To try it:

```bash
export SYMBOLGRAPH_MODEL_CACHE=$HOME/.cache/symbolgraph-mcp/models   # optional; this is the default
tools/models/fetch-potion.sh                                       # downloads and sha256-verifies the pinned files
symbolgraph --profile profiles/semantic-potion.json index /path/to/repo --state-dir /path/to/state
```

The tool never downloads anything at query time. With the model missing, a profile that asks for it fails with `failed to read semantic model file`.

## What is and is not verified

Run on Linux for this release:

- `cargo fmt --all -- --check`: pass.
- `cargo clippy --workspace --all-targets --all-features -- -D warnings`: pass (0 warnings).
- `cargo test --workspace --all-features`: **292 passed, 0 failed** (252 `retrieval-core`, 37 `retrieval-protocol`, 1 CLI unit, 1 `explain_requires_state_dir`, 1 `mcp_stdio` end-to-end covering `initialize`, `server/discover` `2026-07-28`, `tools/list` order, `repo_status`, `code_find`, defaulted budgets, and explicit `invalid_request`).
- C# semantic worker build (`dotnet build ... -c Release`): pass (0 warnings, 0 errors).
- C# semantic worker integration tests (`dotnet run ... -c Release`): **31 passed, 0 failed**.
- `reuse lint` (REUSE 3.3): pass (403 / 403 files compliant).

Not verified here:

- **Accuracy numbers.** The ADRs cite precision, recall and latency measured on a private C# reference corpus. That corpus and its evidence files are not in this repository, so those numbers cannot be reproduced from here.
- **Windows and macOS.** The code has Windows-specific paths and was developed partly on Windows, but this release was verified on Linux.
- **Licence review.** [`docs/dependency-licences.md`](docs/dependency-licences.md) lists the declared licence of all 443 packages under `--all-features` (392 under default features). Nothing is GPL-only or AGPL; `option-ext` (MPL-2.0) and, when optional feature `eval-embedding-endpoint` is enabled, `webpki-roots` (CDLA-Permissive-2.0) need their notices kept with any binary release. That is an inventory of declared licences, not a legal review.
- **Python and Rust beyond syntax.** Relationships in those languages are syntax-resolved and say so.

## Developer surfaces

- `symbolgraph eval candidates` (hidden from `--help`) prints ranked candidate windows for offline ranking checks. It exists for benchmarking and is not agent-facing.
- The `eval-embedding-endpoint` Cargo feature adds a loopback embedding client for experiments. It is off by default.

## Relationship to tokensave-core

`vendor/tokensave/` is `tokensave-core` `v0.1.9` (commit `c06311a`, `libsql 0.10.0` core-only) with local modifications for staging FFI bulk loading, incremental reflink/delta updates, ranked search, same-line node ID uniqueness, C# root-overload hardening, and Python/Rust extractor and resolver fixes. [`docs/provenance.md`](docs/provenance.md) lists the local modifications and omissions. No upstream issues, patches or code samples have been sent to TokenSave. The product does not need a separately installed TokenSave and does not expose its tool surface.

Decisions are recorded in [`docs/adr/`](docs/adr), with the caveats in its README.

## Layout

| Path | Role |
| --- | --- |
| `crates/retrieval-core` | Indexing, generations, shared part store, ranking, `smart_context_v2`, dynamic-boundary detection, C# semantic seam |
| `crates/retrieval-protocol` | MCP stdio server (stateful + stateless `2026-07-28` discovery) and adapters |
| `crates/retrieval-cli` | The `symbolgraph` binary |
| `contracts/product/` | JSON Schemas for every request and response |
| `workers/csharp-semantic/` | Roslyn worker (.NET 10) |
| `vendor/tokensave/` | Vendored `tokensave-core` 0.1.9 engine |
| `profiles/` | Example retrieval profile |
| `tools/models/` | Pinned embedding-model fetch script |

## Related

- [agentic-dev-stack](https://github.com/jaxver/agentic-dev-stack) — umbrella manifest and architecture guide for the 9-repo stack
- [pi-agent-ops](https://github.com/jaxver/pi-agent-ops) — lightweight extensions and skills for individual `pi` agent sessions
- [agent-guardrails](https://github.com/jaxver/agent-guardrails) — anti-reward-hacking and shrink-only ratchet checks

## Licence

MIT, see [`LICENSE`](LICENSE). `tokensave-core` and other vendored components keep their own licences; see [`NOTICE`](NOTICE) and [`REUSE.toml`](REUSE.toml).
