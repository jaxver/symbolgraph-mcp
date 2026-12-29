# ADR 0018: Review fixes to the spec-004 branch (PR #4)

Status: accepted. Records decisions where a fix deliberately differs from the review's suggested remedy.

- **Index migration is never rebuilt inside a query (review #2).** A stale extractor version returns
  `index_migration_required`; `index` is the only rebuild trigger. Rebuilding in a query deadline looped forever.
- **Hash-form repository arguments are verified (review #1).** A 64-hex argument must equal the bound repository's
  identity; a mismatch is `unknown_repository`.
- **Promoted ranking steps are profile flags that are ON in `baseline()` (review #20).**
  `same_class_demotion`, `name_family`, and `namespace_ties` predate the profile mechanism, so the promoted build
  (`eba3dc3`) already contains them and `baseline()` must reproduce it byte for byte. The flags exist so ablations
  can switch them off; serde defaults omitted keys to on. Turning them off in `baseline()` (the review's proposal)
  would change the reference build.
- **Name-family cap stays `limit - pool` (review #19).** Capping against final response slots would displace ranked
  candidates and break the no-new-truncation contract. The family search is now gated on snake_case and skipped when
  the cap is zero; search failures surface as `name_family_search_failed` warnings.
- **Depth-2 dispatch chains share one compiler worker process (review #15).** Links are answered by one batched
  callers request instead of one worker per link; skipped links, worker warnings and failures are reported and set
  `truncated` (review #17). Timeouts and cancellation propagate (review #6).
- **Embedding vectors are reused across publishes (review #32/#33).** A publish seeds from the latest validated
  generation; unchanged files skip extraction and keep their vectors when the embedding identity matches. A refresh of
  a semantic index reaches this republish path. `update_index` still refuses semantic generations because
  `UpdateRequest` carries no embedder; lifting that needs a protocol change and is deferred.
- **Evaluated agents never receive host credentials (review #27).** The `~/.pi/agent` snapshot excludes `auth.json`,
  `models.json` and secret-named files; the image gets only the nominated model catalog and a settings file stripped
  of host-only paths. Host-config runs therefore select the nominated model, and host-mode caches are invalidated.
