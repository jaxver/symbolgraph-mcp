# Contributing

## Prerequisites

- **Rust:** `1.95.0` with `clippy` and `rustfmt` (pinned in `rust-toolchain.toml`).
- **.NET SDK (optional, for the C# semantic worker):** `10.0.x` or newer (the worker references
  Roslyn assemblies bundled with the SDK; no NuGet restore is required).

## Verification

Run the Rust checks before opening a PR:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features
```

When touching `workers/csharp-semantic/`:

```bash
dotnet build workers/csharp-semantic/CSharpSemantic.Worker/CSharpSemantic.Worker.csproj -c Release
dotnet run --project workers/csharp-semantic/CSharpSemantic.Worker.IntegrationTests/CSharpSemantic.Worker.IntegrationTests.csproj -c Release
```

## Commits & Pull Requests

- Use [Conventional Commits](https://www.conventionalcommits.org/): `<type>(<scope>): <imperative summary>`.
- Keep changes focused and add a test for behavior changes.
- Do not modify `vendor/tokensave/` without documenting the change in `docs/provenance.md`.
- Never commit secrets, personal paths, or proprietary source fixtures.
- Ensure `REUSE.toml` remains accurate if adding or changing vendored files.
