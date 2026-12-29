# C# semantic worker

This worker is a local-only Roslyn augmentation seam. It reads newline-delimited JSON from stdin and writes exactly one newline-delimited JSON response for each request. It never loads, restores, builds, or executes the target repository's projects or application code. Roslyn assemblies are referenced from the active .NET SDK (`$(MSBuildToolsPath)/Roslyn/bincore`), not restored from NuGet.

## Request

The worker supports three narrow operations: `implementations`, compiler-resolved `callers`, and compiler-resolved type `references`/object `constructs`.

An `implementations` request looks like this:

```json
{"protocol_version":"csharp-semantic.v1","repository_path":"C:/src/repo","operation":"implementations","qualified_interface_name":"Sample.Services.IUpdateOrchestrator","max_files":2000,"max_file_bytes":1048576,"max_total_bytes":33554432,"max_results":100,"max_output_bytes":16777216,"timeout_ms":30000}
```

For `implementations`, required fields are `repository_path`, `operation`, and `qualified_interface_name`. Optional limits are clamped to safe bounds: 1–20,000 files, 1 byte–8 MiB per file, 1 byte–256 MiB total source (at least the per-file limit), 1–10,000 results, 512 bytes–16 MiB output, and 1–120,000 ms. The defaults are 2,000 files, 1 MiB per file, 32 MiB total, 1,000 results, 16 MiB output, and 30 seconds.

A `callers` request uses the same bounded source and timeout limits, with `qualified_target_name` naming the compiler target method:

```json
{"protocol_version":"csharp-semantic.v1","repository_path":"C:/src/repo","operation":"callers","qualified_target_name":"Sample.Services.UpdateOrchestrator.StageAsync","max_files":2000,"max_file_bytes":1048576,"max_total_bytes":33554432,"max_results":100,"max_output_bytes":16777216,"timeout_ms":30000}
```

For `callers`, required fields are `repository_path`, `operation`, and `qualified_target_name`; the same optional limits apply. An unsuffixed target that resolves to more than one overload returns no caller facts, marks the result partial, and emits `WORKER_TARGET_AMBIGUOUS`; canonical signature requests are pending.

A batched `callers` request replaces `qualified_target_name` with `qualified_target_names`, a non-empty list of compiler target names. One worker process compiles the repository once and answers every name. The response envelope has no callers of its own; `targets` holds one complete `callers` response per name, in request order. Each target follows the single-target rules and is bounded by `max_output_bytes` on its own. A missing name reports `WORKER_TARGET_NOT_FOUND` on its own target only.

A `references` request names an exact compiler target type with `qualified_target_name`:

```json
{"protocol_version":"csharp-semantic.v1","repository_path":"C:/src/repo","operation":"references","qualified_target_name":"Sample.ViewModels.TrackBrowserViewModel","max_results":100,"max_output_bytes":16777216,"timeout_ms":30000}
```

The response separates explicit object creation (`reference_kind: "constructs"`) from other compiler-resolved type usage (`reference_kind: "references"`). Each fact carries the enclosing source method/constructor, the target type, declaration and use-site provenance, `compiler_resolved` resolution, and `high` confidence. An exact type name that is missing or ambiguous yields bounded diagnostics rather than a name guess.

The worker discovers loose `.cs` files below the repository, skipping `.git`, `target`, `bin`, `obj`, worktree/cache directories, reparse points, and generated names ending in `.g.cs`, `.designer.cs`, or `.generated.cs`. Files are bounded before they enter the in-memory `CSharpCompilation`. Missing project/assembly references therefore produce explicit Roslyn diagnostics and a partial result; the worker does not guess from names.

## Response

Successful requests use this shape (all paths are repository-relative with `/` separators):

```json
{"protocol_version":"csharp-semantic.v1","ok":true,"operation":"implementations","qualified_interface_name":"Sample.Services.IUpdateOrchestrator","implementations":[{"qualified_name":"Sample.Services.UpdateOrchestrator","relative_path":"src/UpdateOrchestrator.cs","span":{"start_line":12,"start_column":5,"end_line":42,"end_column":6},"abstract":false,"kind":"class","resolution_kind":"compiler_resolved","confidence":"high"}],"diagnostics":[],"partial_compilation":false,"truncated":false,"files_seen":3,"files_compiled":3,"source_bytes":1876}
```

`implementations` contains source-declared classes and structs whose compiler symbol `AllInterfaces` contains the requested interface, including explicit and inherited implementations. `span` is the declaration span and is 1-based. `partial_compilation` is true for compiler errors, omitted/oversized/generated sources, unreadable files, or a timeout. `diagnostics` is bounded to 200 entries and preserves Roslyn IDs/severity/messages plus repository-relative locations where available.

`callers` contains only invocations for which Roslyn returns a concrete `IMethodSymbol`; `CandidateSymbols` and syntax/name guesses are never used. Each fact includes both the caller declaration and the exact invocation provenance:

```json
{"protocol_version":"csharp-semantic.v1","ok":true,"operation":"callers","qualified_target_name":"Sample.Services.UpdateOrchestrator.StageAsync","callers":[{"caller_qualified_name":"Sample.Jobs.UpdateJob.RunAsync","target_qualified_name":"Sample.Services.UpdateOrchestrator.StageAsync","caller_relative_path":"src/Jobs/UpdateJob.cs","caller_span":{"start_line":8,"start_column":5,"end_line":12,"end_column":6},"call_site_relative_path":"src/Jobs/UpdateJob.cs","call_site_span":{"start_line":11,"start_column":15,"end_line":11,"end_column":40},"resolution_kind":"compiler_resolved","confidence":"high"}],"diagnostics":[],"partial_compilation":false,"truncated":false,"files_seen":3,"files_compiled":3,"source_bytes":1876}
```

`references` facts use the same bounded envelope:

```json
{"protocol_version":"csharp-semantic.v1","ok":true,"operation":"references","qualified_target_name":"Sample.ViewModels.TrackBrowserViewModel","references":[{"source_qualified_name":"Sample.Boot.BrowserShellPrewarmer.Prepare","target_qualified_name":"Sample.ViewModels.TrackBrowserViewModel","source_relative_path":"src/Boot/BrowserShellPrewarmer.cs","source_span":{"start_line":8,"start_column":5,"end_line":14,"end_column":6},"reference_relative_path":"src/Boot/BrowserShellPrewarmer.cs","reference_span":{"start_line":11,"start_column":25,"end_line":11,"end_column":52},"reference_kind":"constructs","resolution_kind":"compiler_resolved","confidence":"high"}],"diagnostics":[],"partial_compilation":false,"truncated":false}
```

`max_results` applies to all three operations. When a result set is count-bounded, `truncated` is true and diagnostics include `WORKER_MAX_RESULTS`. Every successful or partial response passes through one final byte gate. When the response exceeds `max_output_bytes`, the worker replaces verbose diagnostics with `WORKER_MAX_OUTPUT_BYTES` and uses a binary search to retain the largest deterministic fact prefix that fits. Source/file limits, unresolved compiler facts, and compiler errors propagate through `truncated`, `partial_compilation`, and bounded diagnostics.

Malformed requests and unavailable repositories return `ok:false` with an `error` object (`code`, `message`) and no absolute paths. A canceled process exits without writing partial protocol bytes; a request timeout returns a structured partial response with `WORKER_TIMEOUT`.

## Build and integration checks

```text
dotnet build workers/csharp-semantic/CSharpSemantic.sln
dotnet run --project workers/csharp-semantic/CSharpSemantic.Worker.IntegrationTests/CSharpSemantic.Worker.IntegrationTests.csproj --no-build
dotnet run --project workers/csharp-semantic/CSharpSemantic.Worker.IntegrationTests/CSharpSemantic.Worker.IntegrationTests.csproj -c Release
```

`cargo test -p retrieval-core` builds the worker (Debug) once per test process, so a stale copy is refreshed, when `SYMBOLGRAPH_CSHARP_WORKER` is unset; without a .NET SDK the semantic tests report the worker unavailable.
