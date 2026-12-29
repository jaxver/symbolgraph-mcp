# ADR 0020: Shared part store and pinned generation retention

## Status
Accepted (slice 1). Base+overlay `index.db` evaluated and deferred.

## Context
Each published generation stored a full `index.db` plus a `parts/` copy of every file part
(~545 MB + ~330 MB for the reference corpus). Worktrees of one origin share one state directory
(ADR 0005), so they publish into the same `generations/` and evicted each other under a fixed
retention of 3. State grew ~12 GB/week on the dev host.

## Decision
1. **Content-addressed part store.** Parts are written once to
   `<state-dir>/objects/parts/<sha[:2]>/<part_sha256>.json` (temp file + atomic rename) and
   hardlinked into each generation's `parts/`. Falls back to a copy if linking fails. Manifest
   and generation layout are unchanged, so old generations still open and need no migration.
   After a prune removes generations, store entries with link count 1 and older than 1 h are
   swept (the age guard covers a concurrent writer for another identity that has stored but not
   yet linked a part).
2. **Retention.** Keep the newest `SYMBOLGRAPH_RETAINED_GENERATIONS` (default 1), plus any
   generation published within `SYMBOLGRAPH_READER_GRACE_SECS` (default 900) so in-flight
   readers finish, plus any generation pinned by a live worktree.
3. **Worktree pins.** Each publish writes `<identity>/pins/<hash of worktree path>.json`
   (generation, path, time). A pin protects its generation while the worktree directory exists
   and the pin is younger than `SYMBOLGRAPH_PIN_TTL_SECS` (default 14 days). Expired or
   orphaned pins are deleted. Pruning runs under the existing writer lock.

## Measured (the reference corpus, 3.2k files, clones at one commit with 5 and 20 edited files)
Per additional worktree: ~875 MB before, ~555 MB after. Remaining cost is `index.db`.
Parts identical to the base: 3207/3238 (5 edits), 3193/3238 (20 edits). Worktrees on diverged
branches share far less, because a part's edges are resolved across the whole repository.

## Smaller `index.db`
Published generations drop the three `unresolved_refs` secondary indexes
(`from_node_id`, `reference_name`, `file_path`) and are `VACUUM`ed before hashing. Those indexes
served incremental writes and Rails route evidence only; generations are immutable and the read
path scans the table, so a query that did filter on them would stay correct, just slower.
Measured on the reference corpus: `index.db` 573 MB -> 396 MB (-31%); `find` results on the shrunken
index were identical to the previous build's for three queries. Per extra worktree: ~410 MB
(from ~875 MB before this ADR).

## Base + overlay `index.db`: deferred
Investigated read-only; not a drop-in. Blockers:
- Edges resolve across files, and a change in one file alters resolution of references in
  unchanged files, so an overlay cannot hold only changed-file rows.
- Node ids hash path, kind, name and line, so a line shift changes ids that base edges target.
- Edges, FKs and `EXISTS` guards assume one database; cascade deletes cross files.
- `read_generation_database` loads whole tables and the manifest binds one file by SHA-256 and
  row counts; FTS5 tables (`nodes_fts`, `executable_body_fts`), `vectors` and the dispatch
  cache would need union and tombstone logic. BM25 scores would shift.
- Unverified: `ATTACH` under `query_only`/WAL and temp views over attached schemas.
A spike would be required before committing; estimated ~15 retrieval-core sites plus engine
changes. Revisit if `index.db` per worktree remains the dominant cost.

## Consequences
- Weekly-clean's "keep 1 generation per identity" now conflicts with pins: it removes
  generations other worktrees rely on (they rebuild on demand). Pruning inside the product
  makes that external policy largely redundant.
- The store is shared across identities in one state dir; it is never written in place.
