---
id: ADR-0007
---
# ADR 0007: Conditional Roslyn worker seam for C# semantics

Status: accepted; implementations, callers, references, and construction slice implemented

Date: 2026-08-19

## Context

The pinned TokenSave v7.10 source provides the first in-process C# extraction
vertical slice, and the current CLI can return an exact symbol without a .NET
worker. Compiler-resolved overload, interface, implementation, and call-site facts
may still be missing or incorrect; those gaps must be demonstrated on a
human-verified case before adding another runtime. The source pin is TokenSave
`7.10.0` at commit `b4aba43026c17138101d5d34840fc48db6234fb8`.

## Decision

Add a narrow .NET/Roslyn worker only when an inherited extractor result fails a
verified, compiler-resolvable C# acceptance case and the failure cannot be fixed at
the owned Rust seam at lower cost. The first qualifying failure is TokenSave 7.10's
C# base-list heuristic: it classifies a class's first base entry as `extends` even
when compiler resolution proves the target is an interface. Rust and the reused engine remain responsible for
orchestration, storage, ranking, public schemas, lifecycle, deadlines, and MCP/CLI
transport. Roslyn supplies only compiler facts: canonical signatures and overloads,
definitions/references, direct calls, interface implementations, overrides,
dispatch candidates, construction, project dependencies, and test metadata.

The private worker seam will use framed JSON/JSONL, repository-relative paths,
bounded streaming, explicit diagnostics, cancellation, and a hard timeout. It must
not execute target code, restore/build implicitly, access the network, or invent
reflection, dynamic-dispatch, generated-code, or runtime-DI edges. Unsupported or
partial compilation is reported as bounded uncertainty.

## Current slice and pending work

`workers/csharp-semantic` now implements the versioned `csharp-semantic.v1` JSONL
process boundary for three operations: compiler-resolved implementations of a named
interface, callers of a named method, and references/constructions of a named type.
It builds an in-memory bounded `CSharpCompilation` from loose `.cs`
files, uses the active SDK's Roslyn assemblies without package restore, and returns
bounded relative declaration provenance, diagnostics, partial-compilation state,
and truncation. Integration fixtures prove distinct production and fake
implementations, overload ambiguity, caller provenance, constructor parameter usage,
object creation, and partial-compilation reporting. `retrieval-core` invokes this
worker only for C# relationship kinds requiring compiler identity, limits captured worker output,
enforces a parent-side process deadline, revalidates relative paths, and accepts
compiler facts only when protocol version and canonical symbol identity match.

Project/solution loading, compiler-resolved overrides, cooperative
cancellation propagation, release packaging, and the full reference-corpus failure
corpus remain pending. Development and adjacent packaged-worker discovery are
implemented. Exact find, syntax-resolved callers, and direct test-call evidence
continue to use the in-process inherited engine.

## Consequences

The product can gain compiler truth without coupling the public contract to .NET or
executing repository code. The trade-off is an additional process/toolchain to
package and test, justified only by measured semantic misses and compared with the
inherited route.

References: `tokensave-reuse-map.md`,
[`ADR 0002`](0002-derivative-source-reuse-and-update-strategy.md), and the
`Rust retrieval product goal`.

## Amendments

### 2026-07 — `include_dispatch` worker request extension (spec 004, US7)

The semantic worker request gains an optional boolean `include_dispatch` (default `false`; an
absent field is `false`, so existing requests and workers behave as before) and each returned
call may carry `dispatch_via`, the interface or base member whose implementation set the call
reaches. The worker resolves the dispatch members in the same compilation as the call sites, so
asking for dispatch does not add a second compile. Results that depend on it are classified
`possible_dispatch_caller` / `runtime_dispatch_unverified` by the core, never `certain`.

This does not change the decision above: the worker remains a separate, bounded process behind the
core's semantic seam. The extension is gated by the `dispatch_impact` retrieval profile flag, which
is **adopted into the default profile by ADR 0016** (2026-10-16): offline recall on the dispatch
fixture is 1.0 (baseline 0.467) with no forbidden hits, warm `code_impact` is +1.7% on reference-corpus on a paired mean
(95% CI -2.4 to +5.8%; limit 10%; the p95 of 24 calls is too noisy to gate on), and paired agent arms on C# impact questions scored 64/64 facts against 27/64.
`code_impact` therefore returns `schema_version` 2 by default; `--profile` with `baseline.json` or
`no-dispatch.json` restores version 1. A missing or failing worker degrades to the version 2 shape
with `runtime_dispatch_unverified` and no possible-dispatch results. Evidence:
`docs/comparison/004-dispatch-impact.md`.
