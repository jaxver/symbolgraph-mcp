---
id: ADR-0005
---
# ADR 0005: Immutable generations and external index state

Status: accepted; initial lifecycle slice implemented

Date: 2026-08-19

## Context

An evaluated checkout must remain untouched, and readers must never observe a
partially refreshed graph. The inherited TokenSave store and synchronization code
are useful implementation material, but their database layout and migration
behavior are not product contracts. The current owned workspace is derived from
vendored TokenSave `7.10.0` at commit `b4aba43026c17138101d5d34840fc48db6234fb8`.

## Decision

Index state lives outside the target repository by default, with an explicit
`--state-dir` for deterministic tests and portable deployments. A writer builds and
validates a new staging generation, then publishes it atomically. Readers pin one
published generation for the lifetime of a query; a refresh or migration creates a
new generation and never edits a published generation in place. Abandoned staging
generations may be recovered or garbage-collected only after no reader references
them.

Generation identity must cover canonical repository identity, commit, branch and
worktree state, submodules, dirty-overlay hashes, include/exclude configuration,
extractor versions, and schema/configuration versions. A query must reject a stale
or mismatched generation by default and return a typed diagnostic rather than
silently falling back.

The reused TokenSave storage, locks, and migrations remain behind an owned adapter.
They can be retained or adapted after characterization tests; replacing them needs
measured evidence and a separate decision.

## Current slice and pending work

The current slice computes `index.repository_identity` from normalized Git origin
and repository-relative subpath when available, with a path-independent file-tree
fallback for unversioned fixtures. Its generation digest covers that identity,
schema and extractor versions, readable loose HEAD/ref state, repository-relative
C# paths, and file contents (therefore including dirty overlays).

The private state lookup key is distinct from that public identity. Git worktrees
use the same normalized origin/subpath identity, so moving a checkout does not
orphan its external state. Unversioned checkouts use a canonical-path key because
their public file-tree identity changes when files are added or deleted; path case
is folded only on Windows. This keeps incremental fixture state discoverable
without creating case-collisions on case-sensitive filesystems. Pre-schema-2
unversioned state that used the public identity as its directory key requires an
explicit full reindex.

`retrieval index <repo> --state-dir <path>` now extracts through the owned core,
persists the inherited TokenSave node/edge/reference representation in a libSQL
database under the external state directory, validates it, writes an owned
manifest, and atomically renames the staging directory to its immutable generation
name. A per-repository operating-system file lock excludes concurrent writers and
is released automatically after a process exit. Existing generations are validated
and reused rather than modified. The manifest binds the database with SHA-256,
repository/generation metadata, and node/edge/unresolved-reference counts; reuse
and full integrity reads verify all of those plus the database quick check. The
bounded warm-find tier verifies the digest, metadata, quick check, and node count it
actually consumes; status remains the explicit full-integrity operation. Published manifests
carry an explicit publication timestamp used only to select the last known
generation for stale status, rather than relying on filesystem mtimes.

`retrieval query find --state-dir <path>` computes the current fingerprint, opens
only the exactly matching published generation read-only, verifies the manifest-bound
database digest, absence of unbound WAL frames, quick check, repository/generation
metadata, and node count, then queries TokenSave's
persistent symbol index directly, and rechecks the fingerprint after the query to
close ordinary checkout-mutation races. Parent and namespace facts needed for owned
canonical names are loaded on demand rather than materializing the complete graph.
It rejects missing or stale state with typed errors. `retrieval status` performs the
more expensive full database/sidecar equivalence validation before reporting
ready/stale state and never refreshes implicitly. Incomplete `staging-*` directories are outside the published
`generations/` namespace and are ignored by readers. Skipped-file path, size, and
reason markers participate in generation hashing, so an oversized or bounded-out
source cannot change size while leaving status ready.

The implementation deliberately calls TokenSave's `Database` API rather than
`TokenSave::init` or `TokenSave::open`, because those higher-level APIs create a
`.tokensave` directory inside the evaluated checkout. The target repository remains
unchanged in the public lifecycle acceptance test. State-directory containment is
checked by resolving the nearest existing ancestor without creating the requested
path; the resolved path is also the path actually used for persistence.

The explicit `retrieval update <repo> --state-dir <path>` path stores an owned,
SHA-256-bound extraction part for each normalized C# file alongside every
generation. Each part contains source fingerprint/status, per-file warnings, and
the inherited node/edge/unresolved-reference facts. Update validates the previous
database and parts, reuses parts whose source fingerprint and status are unchanged,
extracts only changed/new indexed files, omits deleted parts, then re-aggregates all
parts in path order into a fresh staging database. It never patches a published
database in place. This avoids TokenSave edge-owner and append-only unresolved-ref
ambiguities while retaining its extractor and storage implementation.

Generation schema 2 makes file-part descriptors mandatory. Readers and update
reject older generation schemas or a different extractor version with
`index_migration_required`; an explicit `index` rebuild publishes schema 2 while
legacy generations may remain beside it. Sidecar paths are unique, aggregate
counts are checked, and canonical node/edge/unresolved-reference facts are compared
with the immutable database before publication, status, or update reuse succeeds.
File-part sidecars are update inputs, not query-authoritative facts: a warm query does
not parse or canonicalize them because the manifest-bound database alone determines
its response. Corrupt sidecars therefore fail full status and update while a query may
continue from an independently valid database; corrupt database bytes still fail every
read path.
Manifest, per-part, aggregate-part, and part-count limits bound reads from corrupt
or untrusted external state. Database bytes and declared graph-fact counts are also
bounded before the graph is materialized, and a staging generation must pass the
same sidecar/database equivalence checks before atomic publication.

The public update response reports the previous and new generation plus added,
changed, deleted, reused, and actually extracted file counts. An identical second
update validates and reuses every part and returns `published: false`. Acceptance
compares normalized persisted query results against a separate full index of the
same source snapshot.

The stdio MCP adapter checks persisted state before a bounded query at most once
per repository every 30 seconds. Stale compatible generations use incremental update;
an incompatible extractor/schema generation or corrupt reusable sidecar state triggers
a full immutable rebuild before the query. Missing indexes still fail explicitly instead
of silently indexing an unknown repository.

Still pending are a default OS cache location, garbage collection, general migration
across owned schema versions outside the configured MCP lifecycle, bounded fingerprint
latency, packed-ref and worktree metadata coverage, ignored/untracked policy, submodule
identities, and full crash-recovery tests. The
current reader re-fingerprints C# contents before and after the database query, so
`extraction_ms` is zero but fingerprint latency is still not the final warm-query
performance claim. On the pinned reference-corpus checkpoint, direct database search and
query-tier validation reduced the first supported-case evaluation median from 2,026 ms
to 1,289 ms without changing normalized facts for the 14 search cases. After the final
count and WAL integrity checks, five separate processes for a representative symbol
lookup measured a 1,296 ms median wall time (1,274--3,508 ms, including a cold first
process). These are diagnostic checkpoints rather than an apples-to-apples final claim;
the product remains slower than the TokenSave control and the 500 ms feedback target.

## Consequences

The product can evolve storage without exposing SQLite/libSQL details and makes
state mismatches observable. The initial slice covers single-writer exclusion,
atomic publication, interrupted-staging isolation, persisted reopen, corrupt exact
manifest detection, stale-index rejection, and MCP-triggered rebuild of incompatible
generations. Concurrent-reader stress, cleanup, lifecycle cancellation, and
larger-repository performance evidence remain required before the complete lifecycle
goal is claimed.

References: [`ADR 0002`](0002-derivative-source-reuse-and-update-strategy.md),
`tokensave-reuse-map.md`, and the
`Rust retrieval product goal`.
