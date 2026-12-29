# Security Policy

## Reporting a Vulnerability

Please report suspected vulnerabilities privately through GitHub's
[Private Vulnerability Reporting / Security Advisories](https://github.com/jaxver/symbolgraph-mcp/security/advisories/new)
for `jaxver/symbolgraph-mcp`.

Please do not open a public issue for unpatched security vulnerabilities. Include a concise
description, reproduction steps, and affected commit or version.

## Scope & Threat Model

- **Local-only indexing:** `symbolgraph-mcp` indexes local checkouts into an external state
  directory (`--state-dir`) and never uploads source code or talks to remote services at query
  time.
- **No execution of target code:** The optional Roslyn worker
  (`workers/csharp-semantic/`) parses and analyzes loose `.cs` files in memory using the active
  .NET SDK's Roslyn assemblies. It never loads, restores, builds, or executes target repository
  projects or application code.
- **Path containment:** All MCP and CLI responses emit repository-relative paths only.
- **Vendored engine:** Issues affecting the vendored `tokensave-core` engine or `libsql` should
  be reported here if exploitable through `symbolgraph-mcp`; please note the upstream provenance
  in [`docs/provenance.md`](docs/provenance.md).
