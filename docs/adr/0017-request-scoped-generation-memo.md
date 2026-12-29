---
id: ADR-0017
---
# ADR 0017: Request-scoped generation memo for composed persisted queries

- Status: accepted (2026-10-19)
- Extends: ADR 0005 (immutable generations and the stale-index guard). ADR 0005 is not edited.
- Finding: 13 (composed context request cost), `crates/retrieval-core/src/lib.rs`

## Context

A composed context request (`context_persisted*`) runs find, relationships, tests, impact and the
module-scoped wrapper loop. Each persisted stage fingerprinted the repository at start and again at
the end (`load_published_repository_with_profile`), and `ensure_index_current` fingerprinted it once
more. Each generation load validated the database twice (`validate_generation_database` plus the
digest check in `read_generation_database`). A wrapper-pair request measured about 9 fingerprints
and 5 full-database SHA-256 passes.

## Decision

1. `context_persisted_captured` enters a request-scoped memo: a `tokio::task_local!`
   (`GENERATION_MEMO`). Nested calls join the outer memo. Outside a memo, behavior is unchanged.
2. Fingerprints are pinned per exact input: repository path, identity override and embedding
   identity. A repeated call with the same input returns the pinned result.
3. Database digests are pinned per generation database path, so each file is hashed once per request.
4. Inside a memo, per-stage end re-checks (`load_published_repository_with_profile`,
   `ensure_index_current`) answer from the pin. They are not fresh observations.
5. The outermost memo performs the single end-of-request re-check: one fresh fingerprint per pin,
   after the response is built. A mismatch returns `StaleIndex`.

Rejected: threading a `PinnedGeneration` value through about 12 function signatures. It has the same
effect with a much larger diff.

## Consequences

- Per composed request: 2 fingerprints (one start pin, one end re-check) and 1 database digest.
  Tests `composed_context_fingerprints_and_validates_generation_once` and
  `context_persisted_identifies_module_level_scanner_wrappers_from_real_question` assert at most 2
  fingerprints (the earlier assertion of 1 did not budget the end re-check) and exactly 1 digest.
- ADR 0005 holds at the response boundary: the response is built from the pinned generation and is
  returned only if the repository still fingerprints to it after the last read. A change during the
  request is detected at the end instead of at each stage. Intermediate stages no longer fail fast.
- Unchanged: standalone `find` (one start fingerprint, asserted by
  `persisted_query_validates_freshness_once`) and standalone relationships, impact and tests (per-call
  checks). Standalone loads still hash the database twice. Scoping those entry points is a follow-up.
- The memo key is the fingerprint input, not the state directory. One request uses one state directory.

## Amendments

None.
