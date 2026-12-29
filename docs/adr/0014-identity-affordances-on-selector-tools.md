---
id: ADR-0014
---
# ADR 0014: Identity affordances live on exact-selector tools, never on evidence-synthesis tools

- Status: accepted (2026-10-07)
- Supersedes: the tentative "symbol_id everywhere" variant of the #646
  affordance that was briefly applied to `code_context` and then reverted
  (commit c742251 final state).

## Context

Upstream TokenSave #646 prints symbol ids in search output so an agent can
search, choose an id, and retrieve exactly that record. Our structured
`code_find` responses already carried `symbol_id`, but `compact_find`
dropped it and follow-up tools resolved follow-ups by qualified-name
comparison — so duplicate/overload identity mistakes and repeated
resolution were possible.

During the selector-affordance round we first exposed `symbol_id` on
`code_find` + `code_relationships` AND on `code_context` (as an
evidence anchor). Benchmarks regressed sharply: dev corpus fell from
17.5/41 average to 12–14/35 across four runs. Trajectory diffing showed
agents passing `symbol_id` to `code_context`, converting the evidence
composition from *question-shaped* to *anchor-shaped*: the pinned node
crowded out the question's actual targets. A soft-pin (inject the pinned
node at the top of the candidate pool without replacing the query) did not
fix it — the evidence selector still favored the anchor. Reverting
`symbol_id` from `code_context` restored 20/43 (best single run recorded)
and 17/41, with zero incorrect answers.

Upstream independently made the same choice: ids are accepted only on
record-retrieval tools (`tokensave_body`/`tokensave_node`), never on
their context tool.

## Decision

Record the rule as durable product guidance:

**Identity affordances (ids, pins) go on exact-selector tools;
evidence-synthesis tools must stay question-shaped, or agents trade
discovery for commitment.**

Concretely:

- `symbol_id` is exposed in `compact_find` output and accepted by
  `code_relationships` (and other exact selectors such as `code_tests`)
  to pin the exact definition, bypassing canonical-name ambiguity.
- `code_context` must never accept a pin: its query stays the sole driver
  of evidence composition.

## Consequences

- Selector tools gain exact identity; evidence synthesis keeps its
  question-shaped budget contract.
- Future tools must be classified at design time: exact selector
  (may accept ids) or evidence synthesis (may not). Adding an id parameter
  to an evidence-synthesis tool is a measured-regression class, not a
  style preference — do not re-litigate without new trajectory evidence.
- Historical evidence:
  `docs/comparison/symbol-id-selector-affordance-round-2026-10-07.md`.
