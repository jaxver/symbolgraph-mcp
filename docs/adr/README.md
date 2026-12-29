# Architecture decision records

These records explain why the project is shaped the way it is. They were written while the
project lived inside a larger evaluation repository, and they are kept as decision history.

Read them with three caveats:

- **Evidence is not included.** Records cite comparison reports, benchmark ledgers, queues and
  fixtures from that evaluation repository (`docs/comparison/`, `benchmarks/`, `fixtures/`,
  `data/private/`). They are not part of this repository, and numbers drawn from them cannot be
  reproduced from here. The measurements come from a private C# reference corpus, referred to
  here as "the reference corpus".
- **Numbering has gaps.** Records 0003, 0008, 0009 and 0011 concern the evaluation harness and
  stay with it.
- **Early records describe an earlier base.** ADR 0001 and 0002 name TokenSave 7.10.0, and
  ADR 0019 describes 7.16.0. The vendored base is now `tokensave-core` 0.1.9 (ADR 0023); see
  [`../provenance.md`](../provenance.md).

| ADR | Decision |
| --- | --- |
| 0001 | First integration route for TokenSave (subprocess control adapter) |
| 0002 | Vendor TokenSave as a derivative source base, called in process |
| 0004 | Owned six-tool interface and adapter seam |
| 0005 | Immutable index generations and external index state |
| 0006 | Stable public repository, query and symbol identifiers |
| 0007 | Conditional Roslyn worker for C# semantics |
| 0010 | Tool-surface guidance |
| 0012 | Module-scoped wrapper context and budgeted excerpts |
| 0013 | Bounded derived-identifier candidates |
| 0014 | Identity affordances only on exact-selector tools |
| 0015 | Fix vendored defects locally first |
| 0016 | Ranking, embedding and graph-evidence outcomes |
| 0017 | Request-scoped generation memo |
| 0018 | Review fixes to the ranking branch |
| 0019 | Upstream TokenSave batch merge |
| 0020 | Shared part store and pinned generation retention |
| 0021 | Bounded generation retention and staging recovery |
| 0022 | Per-worktree private state and non-blocking stale-index refresh |
| 0023 | Migrate vendored engine to `tokensave-core` 0.1.9 |
| 0024 | Tier 1 MCP adoption ergonomics, Tier 2 `smart_context_v2`, worktree fallback, and stateless MCP `2026-07-28` discovery |
