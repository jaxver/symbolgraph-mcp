---
id: ADR-0006
---
# ADR 0006: Stable public repository, query, and symbol identifiers

Status: accepted and implemented for the Stage 1 query slice

Date: 2026-08-19

## Context

Agents need identifiers that survive an index refresh and do not expose machine
paths or storage implementation details. Overloads and same-named symbols must not
be merged. The initial exact-find slice emitted provisional path- and span-dependent
IDs. The Stage 1 checkpoint replaces those recipes while continuing to run
in-process against vendored TokenSave `7.10.0`, commit
`b4aba43026c17138101d5d34840fc48db6234fb8`.

## Decision

Public IDs are opaque, lowercase SHA-256 values (64 hexadecimal characters in
schema version 1) over documented canonical fields; they never contain an absolute
path or a storage-generation prefix.

- `repository_id` hashes a stable repository identity supplied by the repository
  adapter (for example, a normalized origin/identity), not a machine-local path.
- `generation_id` hashes that repository ID plus commit, branch/worktree,
  submodule/dirty-overlay state, configuration, extractor, and schema versions.
- `query_id` hashes schema version, operation, repository ID, generation ID, and
  normalized request fields including budgets and filters. It is a correlation ID,
  not a source-content identifier.
- `symbol_id` hashes schema version, repository ID, language, normalized
  repository-relative path, qualified name, kind, and canonical signature. The
  signature keeps overloads distinct; source spans remain provenance and do not
  change the ID when unrelated lines move.

Canonicalization and collision checks belong to `retrieval-core`. A collision or
ambiguous canonical identity is an explicit error; it is never silently merged by
short name. Any future encoding or field change requires a schema/contract version
and migration note.

## Current slice and pending work

`retrieval-core` now normalizes a Git origin plus repository-relative subpath for
`repository_identity`; unversioned synthetic fixtures use a path-independent
relative file-tree fallback. Symbol IDs include repository identity, language,
relative path, owned canonical C# qualified name, kind, and signature, but never a
source span. Find query text is trimmed and case-normalized before matching and ID
generation, and all implemented budgets participate in query IDs. Regression tests
prove the same Git-origin checkout copied to another machine path retains repository
and symbol IDs after unrelated line shifts.

Collision diagnostics, a caller-supplied identity for origin-less repositories,
and the full persistent-generation repository adapter remain pending. The
unversioned tree fallback is suitable for fixtures, not a durable identity claim
for unrelated repositories that happen to share the same file layout.

## Consequences

IDs remain safe to log and compare across generations while provenance still carries
repository-relative paths and spans. The implementation must retain enough
canonical fields to diagnose a digest collision without exposing source bodies or
absolute paths.

References: [`query-response.v1.schema.json`](../../contracts/product/query-response.v1.schema.json),
[`code-find-response.v1.schema.json`](../../contracts/product/code-find-response.v1.schema.json),
and the `Rust retrieval product goal`.
