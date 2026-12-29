---
id: ADR-0013
---
# ADR 0013: Bounded derived-identifier candidates

Status: implemented; evaluation and generalization not established

## Context

The user authorized repairing broad-question relevance after the module-wrapper and excerpt-budget fixes. Read-only probes located the missing synchronous declaration in exact lookup but not in the whole-task or focused candidate pools. Increasing the per-file allowance did not recover it. Final ordering and byte packing cannot recover a declaration that was never acquired.

## Decision

Derive lexical identifier cues from natural-language `-ery` nouns, such as `discovery` → `discover` and `recovery` → `recover`, only for wrapper-family acquisition. Keep the baseline generic task/focused candidate ordering unchanged.

For unscoped synchronous/asynchronous wrapper questions, acquire method families separately from that ranked head. Reuse the existing exact-name database lookup, bounded to four cue names and 200 candidates. Verify asynchronous declarations and synchronous siblings by exact qualified identity and source file. Report incomplete lookup, ambiguity or missing siblings rather than infer uniqueness from truncated candidates. A resolved family uses the existing module-wrapper composer and its bounded, exact-target relationship traversal.

The shared graph composer also enforces the caller's total evidence limit across phases, preserving omission counts and explicit truncation.

Opening repository/module scope still applies. This is candidate acquisition, not relationship resolution: it neither invents edges nor bypasses missing/ambiguous semantic identities. The six-tool interface, immutable generations, provenance and caller response budgets are unchanged. No vendor ranker or extractor was modified.

The suffix rule is deliberately heuristic, not a general lemmatizer. It can derive false cues (`battery` → `batter`); exact-component filtering does not eliminate that linguistic ambiguity. The code marks this ceiling. Additional language rules or a lexicon require measured corpus failures, not speculation.

## Evidence

Two public persisted-context regressions use independent discovery and recovery modules, each with synchronous/asynchronous implementations, two wrappers and eight overlapping-word distractor modules. They require all four relevant declarations and intact wrapper delegation snippets under a four-result budget.

Initial candidate-ordering experiments showed that cue-first ranking displaced task evidence and interleaving left insufficient room for wrappers. The retained solution acquires exact-name families separately and keeps generic task/focused ordering unchanged; incomplete or ambiguous pools do not justify guessing missing declarations.

Public persisted-context regressions cover competing families, overlapping-word distractors, the bounded exact-name lookup ceiling, and aggregate evidence limits.

Local verification passes formatting, Clippy, and all workspace tests. Model-run statistics are intentionally omitted here; evaluation acceptance and sealed-agent generalization remain unestablished. No corpus precision/recall or efficiency claim is made.
