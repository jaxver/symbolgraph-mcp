---
id: ADR-0016
---
# ADR 0016: Spec 004 retrieval ranking, embedding and graph-evidence outcomes

- Status: accepted (2026-10-15), amended (2026-10-16) — **`dispatch_impact` is adopted into the default profile; no other candidate is**
- Extends: ADR 0007 (conditional Roslyn worker seam; amendment below `## Amendments`)
- Evidence: `docs/comparison/004-*.md`, night ledgers under `data/private/retrieval/hillclimb/`
  (private, not committed), queues `benchmarks/retrieval_hillclimb/queues/004-night-1*.json`

## Context

Spec 004 added a profile mechanism (`--profile`, `contracts/product/retrieval-profile.v1.schema.json`)
so ranking, semantic, and graph-evidence candidates can be measured against the promoted build
without changing it. The built-in `baseline` profile stays byte-identical to the promoted build
(verified on 84 canonical and 121 replay requests). A resumable night runner
(`benchmarks/retrieval_hillclimb/night.py`) gates each candidate offline (window/delivered Hit@10,
per-fact regressions, warm latency) and then compares paired agent arms before any adoption.

## Decision

Adopt `dispatch_impact` into the default profile (see the amendment below). Every other candidate
stays an opt-in profile, recorded with the evidence that decided it. Adoption needs a paired agent
result beyond run-to-run noise.

| Candidate (profile) | Offline | Agent arms | Outcome |
|---|---|---|---|
| Source fusion (`rrf`) | fails gate | none | Not adopted |
| Potion Code static embeddings (`semantic-potion`, `-reserve2`) | +2 delivered facts with reserved page slots, 0 lost; evidence-level Hit@10 dips (legacy −0.011, paraphrase −0.036); engine find +2.5 KB | dev set, 4 runs/arm: control 50 vs candidate 48 correct (no gain) | Not adopted; profile kept |
| CodeRankEmbed endpoint (`semantic-coderank`) | SC-006 not met | none | Dropped; GPU serve path kept as an evaluation tool only |
| Identifier cues + containment dedup (`cues-dedup`) | after the depth-6 fix: +3 facts legacy, +2 development, 0 lost | dev set, 2 runs/arm: 23 vs 25 correct, two episodes flipped (within noise) | Not adopted; profile kept |
| Connecting relationships (`connections`) | target met | all episodes, 2 runs/arm, then 12 runs/arm on the three regressed episodes (7 vs 5 correct for candidate); relationship calls did not drop | Not adopted |
| Nearest-first evidence (`nearest-first`) | no effect | dev set, 2 runs/arm: no difference | Not adopted |
| Exact mode (`exact-mode`) | 25/25 patterns match `rg` | all episodes, 2 runs/arm: 56 vs 55 correct, search calls rose (≈120 vs ≈86) | Not adopted |
| Per-part graph anchors (`part-anchors-2`, `-3`) | covers no extra facts | all 64 episodes, 4 runs per arm (256 runs), night 1e: `-2` 106 vs 105 correct; `-3` 110 vs 104 correct | Not adopted: no mechanism (agent calls and bytes identical to control); the +6 is noise |
| Possible-dispatch impact (`dispatch-impact`) | fixture recall 0.467 → 1.000, 0 forbidden hits, warm `code_impact` paired mean +1.7 % (95 % CI -2.4 to +5.8 %) | 8 C# impact questions, 4 runs/arm, maintainer-accepted oracle: facts 64/64 vs 27/64, fully-correct 32/32 vs 11/32 | **Adopted** (oracle accepted by the maintainer, T059) |

## Embedding source facts

- Potion Code (`minishlab/potion-code-16M-v2`, model2vec-rs, 256-d f16) loads in process; the
  `model2vec-rs` crate is recorded in `THIRD_PARTY_NOTICES.json`. The model files are fetched from a
  pinned revision by `tools/embedding-endpoint/` tooling and are not redistributed in this repository.
- CodeRankEmbed (768-d) ran through a local endpoint (`tools/embedding-endpoint/serve.py`, CUDA with
  hard memory limits, lock file, `smoke.py`). It lost no fact but cost an endpoint and a GPU, and SC-006
  was not met.
- Embedded candidates only enter retrieval when `semantic.source` selects them. The reserve option
  (`semantic.reserve`, 0–10, ≤ quota) places the nearest similarity candidates inside a tight page; it
  never displaces an exact-name first result.

## Measurement findings that shaped the decisions

1. **Agent-arm noise.** The same configuration scored 10 to 16 correct answers per run on the dev set (26.1 +/- 1.6 of 64 on all episodes);
   9 of 24 dev episodes flipped between correct and partial inside one arm. With 2 runs per arm only
   effects above about 3 answers are visible, and offline gains of 2–3 facts do not show up.
   Night 1b's +2.5 for `semantic-potion-reserve` (2 runs) vanished at 4 runs.
2. **Latency gates.** The 100 ms absolute warm gate is unreachable for the baseline (warm p95 about
   2.4 s; compiler-backed impact about 9–10 s). Gates use `max_p95_ratio` against the working baseline,
   measured warm through one `serve --stdio` session. A p95 over fewer than 20 calls is only the
   slowest call, so small partitions are gated on p50 instead.
3. **Placement over recall.** Potion surfaced the missing facts inside the 50-candidate window but not
   the delivered page; the reserve placement fix recovers them offline, which agent arms did not confirm.
4. **Cue depth.** Under refined profiles a focused sub-query that is itself a named identifier is read
   to depth 6 (`FOCUSED_CUE_DEPTH`); the baseline keeps depth 4.

## Design reference

The Graphify assessment informed the `connecting_relationships`, `part_anchors` and `nearest_first`
graph-evidence candidates (relationships connecting returned symbols, bounded per-part anchors,
distance-ordered evidence). Graphify code is not reused.

## Results added after the final nights

Night 1e (`004-night-1e.json`), all episodes, 4 runs per arm, target `correct_answers`, 33.6 M tokens.
Offline gates passed for both rounds (no fact lost, latency inside the ratio gate).

| Round | Control correct / points | Candidate correct / points | Verdict |
|---|---|---|---|
| `part-anchors-2` | 105 / 304 | 106 / 313 | no difference (z +0.2) |
| `part-anchors-3` | 104 / 302 | 110 / 318 | +1.0 SD; the two episode-level dips are noise (candidate and control calls and bytes are identical) |

Reading: `part-anchors-2` is indistinguishable from the control. `part-anchors-3` leads by 6 correct
answers (+16 points), which is 1.3 SD of the measured run-to-run noise, and its agent calls (3.94 vs 3.96)
and response bytes (14,960 vs 14,951) match the control, so the difference is not caused by the anchors.
Neither is adopted; the earlier "rejected" verdicts came from a per-episode rule that also rejects
identical runs (see `docs/comparison/004-benchmark-noise-floor.md`).

Impact-question set (`dispatch-impact`): 8 C# impact questions on the `csharp-dispatch` fixture,
4 runs per arm. The oracle was drafted by the implementer and then accepted by the maintainer (T059) as written. The tool description
was not held constant between arms, so the result is evidence the candidate answers these questions,
not a controlled isolation of the ranking change.

## Consequences

- The default build and the six-tool MCP surface are unchanged. Candidate profiles remain reproducible
  through the committed queues and profile files.
- Impact-question evidence on the dispatch fixture uses the maintainer-accepted oracle (T059). The
  fixture is 17 purpose-built files and no the reference corpus episode calls `code_impact`, so adopting
  `dispatch-impact` into the default is left to a separate decision.
- A larger or less noisy agent benchmark is the prerequisite for resolving differences of one or
  two answers. That is separate work.

## Amendments

### 2026-10-16 — `dispatch_impact` adopted into the default profile

Maintainer decision after accepting `fixtures/retrieval/csharp-dispatch/expected-impact.json` (T059).

- The CLI and MCP server run the built-in `default` profile when no `--profile` is given:
  `RetrievalProfile::shipped_default()` = `baseline()` with `dispatch_impact` on. `baseline()` stays the
  fixed reference that is measured against the promoted `eba3dc3` build; `id: default` is reserved.
- `code_impact` responses are `schema_version` 2 (`possible_dispatch_caller` results; analysis scope
  `current_snapshot_direct_and_dispatch_callers`) and the tool description mentions them. Other tools
  are unchanged.
- Cost accepted: warm `code_impact` on reference-corpus, 24 targets, paired per target: mean +1.7 % (95 % CI -2.4 to +5.8 %), p50 -0.4 %. The p95 of 24 calls is the 23rd slowest call and swings with Roslyn compile time (+5.1 % and +13.5 % in two runs of the same code; per-target noise is about 1.5 s), so the 10 % limit is judged on the paired mean. The 100 ms warm gate
  is already breached by compiler-backed impact in the baseline (about 9 to 10 s per query) and
  stays so.
- Rollback: `--profile benchmarks/retrieval_hillclimb/profiles/baseline.json` or `no-dispatch.json`.
- Tests: `profile::tests::shipped_default_is_baseline_plus_dispatch_impact_only`,
  `graph_evidence::tests::dispatch_*` (run against `shipped_default()`), and the protocol test
  `dispatch_impact_is_described_only_under_the_profile`.
- the reference corpus impact episodes (`an evaluation-repository fixture directory`, 13 questions, engine-derived
  oracle cross-checked in source, not maintainer-verified) measure the adopted behavior on the real
  repository: facts 148/148 vs 90/148 for `no-dispatch`, 4 runs per arm. The control agents almost never
  called `code_impact` (1 call vs 61), so part of the gain is tool-description attraction, not only the
  extra results.
- Other findings from the same pass: `part-anchors-3` changes nothing the agent sees (3.94 vs 3.96 calls,
  14,960 vs 14,951 response bytes), so its +6 correct answers are noise (1.3 SD). The verdict rule used
  in nights 1a to 1e rejected 35 of 35 A/A splits of identical runs, so those `rejected` verdicts carried
  no information; the rule is replaced by a noise-aware aggregate test and the earlier rounds are
  re-decided in `docs/comparison/004-benchmark-noise-floor.md`. No round shows a significant gain or
  harm, so no candidate other than `dispatch_impact` is adopted. 21 of 64 episodes were never answered
  correctly in 16 runs; most are real retrieval or answer misses (20 absent, 11 ranked-out, 10
  delivered-not-used facts), and only five oracle facts look beyond their question.
- ADR 0007 carries the worker-seam amendment.

### 2026-10-17 — two default-profile ranking fixes; unadopted candidates archived

From the chronic-miss probe (`docs/comparison/004-chronic-miss-probe.md`). Both are default-profile
flags (`baseline` unchanged):

- `production_callers_first`: `code_relationships` callers sort production callers ahead of test
  callers before the limit cuts (test callers stay reachable through `code_tests`). On
  `SupportBundleService.CreateBundle` with limit 3 the default returns three production callers;
  baseline returned two test methods.
- `ranked_name_substrings`: the single-word name-substring supplement reads the best name matches
  first (exact-case word-boundary prefix, prefix, substring, shorter first) instead of table order.
  For a PascalCase word it also puts exact-case prefix definitions ahead of FTS phrase hits, which
  stemming had filled with `supports_*`. `code_find Support` on reference-corpus now returns only
  `Support*` definitions; baseline returned none.
- Measured: `baseline` MCP parity with the promoted build is 0 differences in 222 calls on a quiet
  machine. Runs that overlapped Pester and the replay showed varying diffs that were identical
  when rerun alone. Pooled offline replay (1,225 agent requests): 0 facts lost; 2 facts newly
  delivered (`eval-case` at rank 13, `eval-case` at rank 33); 3 facts
  move up one rank. Delivered and window Hit@10 are unchanged in every partition, and so are
  response bytes and p95. No agent arm was run, because the expected gain (2 to 3 facts) is below
  the detectable difference at 4 runs per arm (about 4 facts). The flags are kept as correctness
  fixes for the observed misordering, not as a measured agent gain.
- Tests: `default_profile_lists_production_callers_before_test_callers_under_a_limit`,
  `default_profile_finds_identifier_prefix_definitions_behind_many_substring_matches`.

The candidates with no agent gain are removed from the product and archived at git tag
`archive/004-candidates` (commit `7cd4e18`): connections in `code_context` (US8,
`code-context-response.v3`), per-part graph anchors (US9), nearest-first evidence (US10) and
`code_find` literal/regex mode (US5, `exact_search.rs`, `code-find-request.v2`/`-response.v2`). Their profiles moved to
`benchmarks/retrieval_hillclimb/profiles/archive/`, which has a README with restore commands. The
profile schema no longer has `exact_mode`, `connecting_relationships`, `part_anchors` or
`nearest_first`, and profiles containing them are rejected. The kept opt-in profiles (`rrf`,
`cues-dedup`, `semantic-*`) are unchanged.

Oracle audit of the reference corpus impact episodes, 2026-10-17 (`docs/comparison/004-dispatch-impact.md`).
An independent source-only review confirmed 36 of 37 engine-derived facts. It removed one false
direct caller (a tree-sitter name match on `Stream.ReadAsync`) and added four dispatch callers that
`code_impact` misses. Rescored: default 146/160 facts and 42/52 fully correct, against 91/160 and 19/52
for `no-dispatch`. The adoption stands. The maintainer approved the audited oracle, so the episodes are
`verified`.

### 2026-10-17 — `compiler_call_fidelity` adopted into the default profile

Fixes the two engine faults found by the impact-oracle audit (`docs/comparison/004-dispatch-impact.md`,
"Engine fixes from the audit"). Root cause: the Roslyn worker ignored `<ImplicitUsings>`, so framework
types in files relying on SDK global usings bound as errors. One default-profile flag (`baseline`
unchanged; the worker request fields `implicit_usings`, `candidate_calls` and `report_rejected_calls`
are omitted from the wire when off):

- the worker adds the Microsoft.NET.Sdk default global usings when a project enables them;
- an overload-resolution failure with exactly one candidate method is reported as a weaker call
  (worker `medium`, response `likely`), with the compilation still marked partial;
- syntax call edges at lines where the compiler bound a same-named call to another method are dropped
  and counted in the warning `compiler_rejected_syntax_calls:N`. This is not a fallback to name
  matching; it removes name matches the compiler contradicts.

Measured: offline impact on the 13 approved reference-corpus episodes goes from 36/40 facts with one
forbidden direct caller to 40/40 with none; no other result changes. `baseline` MCP parity with the
promoted build: two full runs flagged 9 and 2 calls, different each time, all `capacity_exceeded`
queue races or load diffs, and every flagged call is identical when rerun alone. The pooled replay
(1,225 `find`/`context` requests) is identical in content. Cold CLI impact latency rises from a median
of 8.5 s to 9.8 s, because the compilation now binds the calls it used to skip.

Follow-up the same day. `compiler_call_fidelity` also sends `enclosing_member_callers`: a call
inside a lambda or local function is attributed to the enclosing member, as the syntax index already
does. Before, the worker named the anonymous function, the caller came back with an empty name, and it
was dropped with `compiler_caller_missing_from_syntax_index`. Separately, indexing no longer fails with
`CorruptManifest` when two declarations share kind, name and line, for example `IStore.Save` and
`Store.Save` on one line. The C#, Python and Rust extractors issue node IDs through a per-file
occurrence count, and only a repeated ID is rehashed. A fresh the reference corpus index has the same
content-derived generation ID as before, so existing IDs are unchanged. `baseline` MCP parity: 0
differences in 222 calls.

Found in the benchmark smoke test (2026-10-18): `code_relationships` with only `symbol_id` sent an
empty target name to the Roslyn worker, so C# compiler queries failed with "C# semantic worker
returned an invalid response". In the saved night-1e control and impact runs, 68 of 147 `symbol_id`
relationship calls failed this way, in the promoted build as well. Under `compiler_call_fidelity`, a
pinned target (`symbol_id` or a per-candidate pin for an ambiguous name) asks the compiler for its
canonical qualified name. `baseline` keeps the old path.

Three-arm agent benchmark, 2026-10-18 (`docs/comparison/004-agent-benchmark-2026-10-18.md`): `cf8b3bd`
with the default profile against the promoted build and TokenSave 7.10, fresh runs on the current
oracles. the reference corpus workflow 87.5 vs 77.0 vs 53.5 facts per run (new vs last z +4.0); the reference corpus
impact 37.5 vs 24.8 vs 16.5 of 40 (z +4.8); TokenSave corpus 7.6 vs 7.9 vs 5.8 of 10 (new vs last
z −0.6, no difference). The build is promoted.
