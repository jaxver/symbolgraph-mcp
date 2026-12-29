---
id: ADR-0012
---
# ADR 0012: Module-scoped wrapper context and budgeted excerpts

Status: implemented; agent-quality and token-spend gains not evaluated

## Context

The user authorized three ordered fixes after read-only investigation: actual module-scoped wrapper questions, response sizing, then unrelated broad-search results. Previously, scoped definition evidence returned before graph planning. A question naming a module, a class-qualified method and its bare sibling therefore did not retrieve the requested wrappers. The prior rejected candidate tested different, explicitly qualified wording.

After correcting selection, the existing byte-budget fallback emptied small wrapper excerpts while retaining a large implementation excerpt. Evidence identities alone did not provide the requested delegation code.

## Decision

For supported module-scoped wrapper questions, separate module scope from explicit callable targets. Resolve the class-qualified method and sibling within that class; validate exact qualified identities through persisted relationship resolution. Do not choose an arbitrary scoped method or infer identity uniqueness from a ranked search head. Missing and ambiguous identities remain explicit, with no bare-name relationship fallback.

Gather existing direct and bounded depth-two caller relationships for the targets. Restrict module-level wrapper evidence to top-level symbols in the implementation source module, preserving inherited resolution, confidence and relative provenance. Unrelated scoped definitions do not occupy the requested evidence slots. The six-tool interface and CLI/MCP shared core remain unchanged.

Compact module-scoped wrapper requests with byte budgets at or below 12,288 cap excerpts at 512 bytes before final compaction. This is a narrow fixed budget tier, not an adaptive packing optimizer. Higher-budget Compact and Expanded requests retain existing excerpt caps. The safety fallback still applies when metadata or requested evidence cannot fit.

Byte-truncated multiline excerpts end at an available newline; snippet end lines reflect included text. Explicit truncation is preserved, including when a single overlong line cannot be retained in full.

## Evidence

Public persisted-context regressions cover the actual module/class-qualified-plus-bare-sibling wording, two implementations and five wrappers, unrelated local definitions, missing/ambiguous identities, caller limits, and long implementations at 12 KiB. The packing regression checks intact small wrapper excerpts and relationship metadata, with higher-budget Compact and Expanded controls.

Local verification: focused context tests and formatting pass. This synthetic regression evidence does not establish agent MCP-byte or model-token gains.

## Limitations and rejected work

A callable same-name Python decoy can remain syntax-ambiguous; no edge is invented to bypass that limitation. Repository-level unresolved/ambiguous semantic warnings remain visible.

Broad-query search ordering is not fixed by this ADR. Two attempted changes—focused/whole-question overlap promotion and instruction-word cleanup—failed the same public broad-query reproduction and were reverted. Neither is part of the retained implementation. Single-facet inventory and existing context controls still pass.

Model-run statistics are intentionally omitted here. Evaluation acceptance and sealed-agent generalization remain unproven.
