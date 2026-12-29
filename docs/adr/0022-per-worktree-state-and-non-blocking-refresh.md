# ADR 0022: Per-worktree private state and non-blocking stale-index refresh

Status: accepted. Amends ADR 0005 (worktree state sharing), ADR 0020/0021 (worktree pin scope), and
the inline-refresh behavior of the MCP adapter.

## Context

Observed 2026-11-02 on 12 linked worktrees of the reference corpus origin: `code_find` calls returned
`timeout` ("tool request exceeded its deadline") at `timeout_ms=30000`.

1. ADR 0005 keyed private state by normalized origin and subpath, so every linked worktree shared one
   state directory and "latest published generation wins". Worktrees differ in content and HEAD, so
   each worktree's refresh published a generation that made every sibling stale. `update` on a
   2,500-file worktree took 42.5 s, and a sibling refresh immediately re-staled the other worktrees.
2. `RefreshGate::refresh_if_due` ran `update_index` inline under the caller's deadline. Any refresh
   longer than `timeout_ms` surfaced as `timeout`, and the detached retry then re-staled siblings.

## Decision

- **Private state key.** A linked worktree (`.git` is a gitfile whose admin directory contains
  `commondir`) is keyed by `linked-worktree-v1:<canonical path>`, like an unversioned checkout.
  Primary checkouts, plain clones and submodules keep the origin/subpath key. The public
  `index.repository_identity` is unchanged: still path-independent, identical across worktrees of one
  origin, and no absolute path enters public IDs.
- **No inline rebuild.** `refresh_if_due` still runs `repo_status` inline, but a stale or missing
  index starts the existing detached `refresh_or_build_blocking` pass and returns an `index_stale:` /
  `index_missing:` warning. The query then fails fast with the existing retryable `stale_index` /
  `missing_index` errors, matching the CLI. The warning is not cached, so the first call after the
  background pass publishes sees the fresh index.

## Consequences

- Moving or renaming a linked worktree orphans its state (ADR 0005's move-stability applies to
  primary checkouts only). Removed worktrees leave state directories behind; delete
  `<state-dir>/repositories/<key>` manually.
- Each queried worktree has its own published index (roughly 0.4–2 GB for the reference corpus). A first
  publication can reuse an existing generation with the same repository identity, Git HEAD marker,
  indexed content and profile; it copies the database and links the validated file parts into its
  own private state. New linked-worktree publishers for one repository share a writer lock. Until
  the background publication finishes, the first calls can return `missing_index`.
- A scheduled refresh-all helper only refreshes existing indexes and skips ones that are missing,
  so worktrees that are never queried cost nothing.
- Small repositories no longer get an inline refresh on the first stale query; they get one retryable
  `stale_index` error instead.
- The content-addressed shared part store (`<state-dir>/objects/parts/`, ADR 0020), vacuumed
  `index.db` (ADR 0020), and abandoned staging recovery / bounded generation retention (ADR 0021)
  still apply across per-worktree state directories.
