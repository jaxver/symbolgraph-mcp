using System.Collections.Immutable;
using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;

namespace Symbolgraph.CSharpSemantic;

/// <summary>
/// Local-only JSONL adapter for compiler-resolved C# implementation facts.
/// The process reads one request per line and writes one response per line.
/// </summary>
public static class WorkerEngine
{
    private const string ProtocolVersion = "csharp-semantic.v1";
    private const int MaxRequestCharacters = 4 * 1024 * 1024;
    private const int DefaultMaxFiles = 2_000;
    private const int MaximumMaxFiles = 20_000;
    private const int DefaultMaxFileBytes = 1 * 1024 * 1024;
    private const int MaximumMaxFileBytes = 8 * 1024 * 1024;
    private const int DefaultMaxTotalBytes = 32 * 1024 * 1024;
    private const int MaximumMaxTotalBytes = 256 * 1024 * 1024;
    private const int DefaultTimeoutMilliseconds = 30_000;
    private const int MaximumTimeoutMilliseconds = 120_000;
    private const int DefaultMaxResults = 1_000;
    private const int MaximumMaxResults = 10_000;
    private const int DefaultMaxOutputBytes = 16 * 1024 * 1024;
    private const int MaximumMaxOutputBytes = 16 * 1024 * 1024;
    private const int MaximumDiagnostics = 200;

    // Microsoft.NET.Sdk's default implicit usings (the generated GlobalUsings.g.cs).
    private const string SdkImplicitUsings = """
        global using System;
        global using System.Collections.Generic;
        global using System.IO;
        global using System.Linq;
        global using System.Net.Http;
        global using System.Threading;
        global using System.Threading.Tasks;
        """;

    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web)
    {
        PropertyNameCaseInsensitive = true,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        WriteIndented = false
    };

    private static readonly Lazy<ImmutableArray<MetadataReference>> PlatformReferences = new(CreatePlatformReferences);

    /// <summary>Runs the newline-delimited process protocol until EOF or cancellation.</summary>
    public static async Task<int> RunStdioAsync(CancellationToken cancellationToken)
    {
        try
        {
            while (true)
            {
                var line = await Console.In.ReadLineAsync(cancellationToken);
                if (line is null)
                {
                    return 0;
                }

                var response = await HandleLineAsync(line, cancellationToken);
                await Console.Out.WriteLineAsync(JsonSerializer.Serialize(response, JsonOptions));
                await Console.Out.FlushAsync(cancellationToken);
            }
        }
        catch (OperationCanceledException)
        {
            return 0;
        }
        catch (IOException)
        {
            return 0;
        }
    }

    private static async Task<WorkerResponse> HandleLineAsync(string line, CancellationToken cancellationToken)
    {
        if (line.Length > MaxRequestCharacters)
        {
            return WorkerResponse.ProtocolError("request_too_large", $"request exceeds {MaxRequestCharacters} characters");
        }

        WorkerRequest? request;
        try
        {
            request = JsonSerializer.Deserialize<WorkerRequest>(line, JsonOptions);
        }
        catch (JsonException exception)
        {
            return WorkerResponse.ProtocolError("invalid_json", exception.Message);
        }

        if (request is null)
        {
            return WorkerResponse.ProtocolError("empty_request", "request must be a JSON object");
        }

        if (request.ProtocolVersion is not null
            && !string.Equals(request.ProtocolVersion, ProtocolVersion, StringComparison.Ordinal))
        {
            return WorkerResponse.ProtocolError(
                "unsupported_protocol_version",
                $"protocol_version must be {ProtocolVersion}");
        }

        var operation = request.Operation?.Trim().ToLowerInvariant();
        if (operation is not ("implementations" or "callers" or "references"))
        {
            return WorkerResponse.ProtocolError("unsupported_operation", "operation must be implementations, callers, or references");
        }

        if (string.IsNullOrWhiteSpace(request.RepositoryPath))
        {
            return WorkerResponse.ProtocolError("repository_path_required", "repository_path is required");
        }

        if (operation == "implementations" && string.IsNullOrWhiteSpace(request.QualifiedInterfaceName))
        {
            return WorkerResponse.ProtocolError("qualified_interface_name_required", "qualified_interface_name is required");
        }

        if (operation is "callers" or "references" && request.QualifiedTargetNames is null && string.IsNullOrWhiteSpace(request.QualifiedTargetName))
        {
            return WorkerResponse.ProtocolError("qualified_target_name_required", "qualified_target_name is required", operation);
        }

        if (request.QualifiedTargetNames is { } batchNames
            && (operation != "callers" || batchNames.Count == 0 || batchNames.Any(name => string.IsNullOrWhiteSpace(name))))
        {
            return WorkerResponse.ProtocolError(
                "qualified_target_names_invalid",
                "qualified_target_names needs callers and at least one non-empty name",
                operation);
        }

        var timeoutMilliseconds = Clamp(request.TimeoutMilliseconds ?? DefaultTimeoutMilliseconds, 1, MaximumTimeoutMilliseconds);
        var maxOutputBytes = Clamp(request.MaxOutputBytes ?? DefaultMaxOutputBytes, 512, MaximumMaxOutputBytes);
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(timeoutMilliseconds);

        try
        {
            var response = operation switch
            {
                "callers" when request.QualifiedTargetNames is not null => await FindCallersBatchAsync(request, maxOutputBytes, timeout.Token),
                "callers" => await FindCallersAsync(request, timeout.Token),
                "references" => await FindReferencesAsync(request, timeout.Token),
                _ => await FindImplementationsAsync(request, timeout.Token)
            };
            // A batch bounds each target on its own; bounding the envelope would trim the wrong fields.
            return request.QualifiedTargetNames is null ? BoundResponse(response, maxOutputBytes) : response;
        }
        catch (OperationCanceledException) when (timeout.IsCancellationRequested)
        {
            var timeoutDiagnostic = new[]
            {
                WorkerDiagnostic.Worker("WORKER_TIMEOUT", "semantic compilation exceeded the request timeout")
            };
            if (request.QualifiedTargetNames is { } partialNames)
            {
                return WorkerResponse.Batch(partialNames
                    .Select(name => BoundResponse(WorkerResponse.PartialCallers(name, timeoutDiagnostic, truncated: true), maxOutputBytes))
                    .ToArray());
            }

            var response = operation switch
            {
                "callers" => WorkerResponse.PartialCallers(request.QualifiedTargetName!, timeoutDiagnostic, truncated: true),
                "references" => WorkerResponse.PartialReferences(request.QualifiedTargetName!, timeoutDiagnostic, truncated: true),
                _ => WorkerResponse.Partial(request.QualifiedInterfaceName!, timeoutDiagnostic, truncated: true)
            };
            return BoundResponse(response, maxOutputBytes);
        }
        catch (Exception exception) when (exception is ArgumentException or IOException or UnauthorizedAccessException)
        {
            return WorkerResponse.ProtocolError("repository_unavailable", "repository is unavailable", operation);
        }
    }

    private static WorkerResponse BoundResponse(WorkerResponse response, int maxOutputBytes)
    {
        if (FitsOutputBudget(response, maxOutputBytes))
        {
            return response;
        }

        var budgetDiagnostics = new[]
        {
            WorkerDiagnostic.Worker(
                "WORKER_MAX_OUTPUT_BYTES",
                $"semantic response was truncated to fit {maxOutputBytes} bytes")
        };
        var factCount = response.Operation switch
        {
            "callers" => response.Callers.Count,
            "references" => response.References.Count,
            _ => response.Implementations.Count
        };

        WorkerResponse Candidate(int count) => response.Operation switch
        {
            "callers" => response with
            {
                Callers = response.Callers.Take(count).ToArray(),
                Diagnostics = budgetDiagnostics,
                Truncated = true,
                // Rejections only veto syntax edges; dropping them is the conservative trim.
                RejectedCallSites = null
            },
            "references" => response with
            {
                References = response.References.Take(count).ToArray(),
                Diagnostics = budgetDiagnostics,
                Truncated = true
            },
            _ => response with
            {
                Implementations = response.Implementations.Take(count).ToArray(),
                Diagnostics = budgetDiagnostics,
                Truncated = true
            }
        };

        var empty = Candidate(0);
        if (!FitsOutputBudget(empty, maxOutputBytes))
        {
            return WorkerResponse.ProtocolError(
                "response_budget_too_small",
                "max_output_bytes cannot contain required response metadata",
                response.Operation);
        }

        var low = 0;
        var high = factCount;
        while (low < high)
        {
            var midpoint = low + (high - low + 1) / 2;
            if (FitsOutputBudget(Candidate(midpoint), maxOutputBytes))
            {
                low = midpoint;
            }
            else
            {
                high = midpoint - 1;
            }
        }

        return Candidate(low);
    }

    private static bool FitsOutputBudget(WorkerResponse response, int maxOutputBytes) =>
        JsonSerializer.SerializeToUtf8Bytes(response, JsonOptions).Length + 1 <= maxOutputBytes;

    private static async Task<WorkerResponse> FindImplementationsAsync(WorkerRequest request, CancellationToken cancellationToken)
    {
        var compiled = await BuildCompilationAsync(request, cancellationToken);
        var root = compiled.Root;
        var snapshot = compiled.Snapshot;
        var compilation = compiled.Compilation;
        var diagnostics = compiled.Diagnostics;

        var requestedInterface = NormalizeQualifiedName(request.QualifiedInterfaceName!);
        var interfaceSymbols = EnumerateNamedTypes(compilation.Assembly.GlobalNamespace, cancellationToken)
            .Where(symbol => string.Equals(GetQualifiedName(symbol), requestedInterface, StringComparison.Ordinal))
            .ToArray();

        if (interfaceSymbols.Length == 0)
        {
            diagnostics.Add(WorkerDiagnostic.Worker(
                "WORKER_INTERFACE_NOT_FOUND",
                $"interface '{request.QualifiedInterfaceName}' was not found in the bounded source set"));
            return WorkerResponse.From(
                requestedInterface,
                [],
                diagnostics,
                partialCompilation: true,
                truncated: snapshot.Truncated,
                snapshot.FilesSeen,
                snapshot.Files.Count,
                snapshot.TotalBytes);
        }

        if (interfaceSymbols.Length > 1)
        {
            diagnostics.Add(WorkerDiagnostic.Worker(
                "WORKER_INTERFACE_AMBIGUOUS",
                $"interface '{request.QualifiedInterfaceName}' resolves to multiple source declarations"));
            return WorkerResponse.From(
                requestedInterface,
                [],
                diagnostics,
                partialCompilation: true,
                truncated: snapshot.Truncated,
                snapshot.FilesSeen,
                snapshot.Files.Count,
                snapshot.TotalBytes);
        }

        var interfaceSymbol = interfaceSymbols[0];
        if (interfaceSymbol.TypeKind != TypeKind.Interface)
        {
            diagnostics.Add(WorkerDiagnostic.Worker(
                "WORKER_NOT_AN_INTERFACE",
                $"symbol '{request.QualifiedInterfaceName}' is {interfaceSymbol.TypeKind}, not an interface"));
            return WorkerResponse.From(
                requestedInterface,
                [],
                diagnostics,
                partialCompilation: true,
                truncated: snapshot.Truncated,
                snapshot.FilesSeen,
                snapshot.Files.Count,
                snapshot.TotalBytes);
        }

        var implementationCandidates = EnumerateNamedTypes(compilation.Assembly.GlobalNamespace, cancellationToken)
            .Where(symbol => symbol.TypeKind is TypeKind.Class or TypeKind.Struct)
            .Where(symbol => ImplementsInterface(symbol, interfaceSymbol))
            .Select(symbol => ToImplementationFact(symbol, root))
            .Where(fact => fact is not null)
            .Select(fact => fact!)
            .OrderBy(fact => fact.RelativePath, StringComparer.Ordinal)
            .ThenBy(fact => fact.Span.StartLine)
            .ThenBy(fact => fact.QualifiedName, StringComparer.Ordinal)
            .ToArray();
        var maxResults = Clamp(request.MaxResults ?? DefaultMaxResults, 1, MaximumMaxResults);
        var implementations = implementationCandidates.Take(maxResults).ToList();
        var truncatedByResults = implementations.Count < implementationCandidates.Length;
        if (truncatedByResults)
        {
            diagnostics.Add(WorkerDiagnostic.Worker(
                "WORKER_MAX_RESULTS",
                $"implementation results were truncated to {maxResults}"));
        }

        var partialCompilation = snapshot.Truncated
            || diagnostics.Any(diagnostic => diagnostic.Severity == "error");
        return WorkerResponse.From(
            requestedInterface,
            implementations,
            diagnostics,
            partialCompilation,
            snapshot.Truncated || truncatedByResults,
            snapshot.FilesSeen,
            snapshot.Files.Count,
            snapshot.TotalBytes);
    }

    /// <summary>
    /// Members a call can reach the target through: interface members the target implements
    /// (implicitly or explicitly) and the chain of members it overrides.
    /// </summary>
    private static List<IMethodSymbol> MapDispatchMembers(IEnumerable<IMethodSymbol> targets)
    {
        var mapped = new List<IMethodSymbol>();
        foreach (var target in targets)
        {
            mapped.AddRange(target.ExplicitInterfaceImplementations);
            if (target.ContainingType is { } type)
            {
                foreach (var @interface in type.AllInterfaces)
                {
                    foreach (var member in @interface.GetMembers().OfType<IMethodSymbol>())
                    {
                        if (SymbolEqualityComparer.Default.Equals(type.FindImplementationForInterfaceMember(member), target))
                        {
                            mapped.Add(member);
                        }
                    }
                }
            }

            for (var overridden = target.OverriddenMethod; overridden is not null; overridden = overridden.OverriddenMethod)
            {
                mapped.Add(overridden);
            }
        }

        return mapped;
    }

    private static async Task<WorkerResponse> FindCallersBatchAsync(
        WorkerRequest request,
        int maxOutputBytes,
        CancellationToken cancellationToken)
    {
        // One compilation answers every target; each target is bounded exactly as its own request.
        var compiled = await BuildCompilationAsync(request, cancellationToken);
        var targets = new List<WorkerResponse>(request.QualifiedTargetNames!.Count);
        foreach (var name in request.QualifiedTargetNames)
        {
            var single = request with { QualifiedTargetName = name, QualifiedTargetNames = null };
            var response = await FindCallersAsync(single, cancellationToken, compiled);
            targets.Add(BoundResponse(response, maxOutputBytes));
        }

        return WorkerResponse.Batch(targets);
    }

    private static async Task<WorkerResponse> FindCallersAsync(
        WorkerRequest request,
        CancellationToken cancellationToken,
        CompilationSnapshot? prebuilt = null)
    {
        var compiled = prebuilt ?? await BuildCompilationAsync(request, cancellationToken);
        var root = compiled.Root;
        var snapshot = compiled.Snapshot;
        var compilation = compiled.Compilation;
        // A fresh list per target: a diagnostic for one batched name must not reach the others.
        var diagnostics = new List<WorkerDiagnostic>(compiled.Diagnostics);
        var requestedTarget = NormalizeQualifiedName(request.QualifiedTargetName!);
        var targetMethods = EnumerateMethodSymbols(compilation.Assembly.GlobalNamespace, cancellationToken)
            .Where(symbol => string.Equals(GetQualifiedName(symbol), requestedTarget, StringComparison.Ordinal))
            .ToArray();

        if (targetMethods.Length == 0)
        {
            diagnostics.Add(WorkerDiagnostic.Worker(
                "WORKER_TARGET_NOT_FOUND",
                $"target method '{request.QualifiedTargetName}' was not found in the bounded source set"));
            return WorkerResponse.FromCallers(
                requestedTarget,
                [],
                diagnostics,
                partialCompilation: true,
                truncated: snapshot.Truncated,
                snapshot.FilesSeen,
                snapshot.Files.Count,
                snapshot.TotalBytes);
        }

        if (targetMethods.Length > 1)
        {
            diagnostics.Add(WorkerDiagnostic.Worker(
                "WORKER_TARGET_AMBIGUOUS",
                $"target method '{request.QualifiedTargetName}' resolves to multiple overloads; a canonical signature is required"));
            return WorkerResponse.FromCallers(
                requestedTarget,
                [],
                diagnostics,
                partialCompilation: true,
                truncated: snapshot.Truncated,
                snapshot.FilesSeen,
                snapshot.Files.Count,
                snapshot.TotalBytes);
        }

        var maxResults = Clamp(request.MaxResults ?? DefaultMaxResults, 1, MaximumMaxResults);
        var maxOutputBytes = Clamp(request.MaxOutputBytes ?? DefaultMaxOutputBytes, 512, MaximumMaxOutputBytes);
        var maximumCandidateFacts = Math.Min(
            maxResults + 1,
            Math.Max(2, maxOutputBytes / 256 + 1));
        var callerCandidateLimitReached = false;
        var callers = new List<CallerFact>(Math.Min(maximumCandidateFacts, 1_024));
        var dispatchCallers = new List<CallerFact>();
        var mappedMembers = request.IncludeDispatch == true
            ? MapDispatchMembers(targetMethods)
            : [];
        var unresolvedCalls = 0;
        List<CallSiteFact>? rejectedCallSites = request.ReportRejectedCalls == true ? [] : null;
        foreach (var syntaxTree in compilation.SyntaxTrees)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var semanticModel = compilation.GetSemanticModel(syntaxTree);
            var syntaxRoot = await syntaxTree.GetRootAsync(cancellationToken);
            foreach (var invocation in syntaxRoot.DescendantNodes().OfType<InvocationExpressionSyntax>())
            {
                cancellationToken.ThrowIfCancellationRequested();
                var symbolInfo = semanticModel.GetSymbolInfo(invocation, cancellationToken);
                var confidence = "high";
                if (symbolInfo.Symbol is not IMethodSymbol calledMethod)
                {
                    unresolvedCalls++;
                    // Member lookup on the receiver found exactly one method; only an argument
                    // failed to bind (e.g. a source-generated member). Report it, but weaker.
                    if (request.CandidateCalls == true
                        && symbolInfo.CandidateReason == CandidateReason.OverloadResolutionFailure
                        && symbolInfo.CandidateSymbols is [IMethodSymbol candidate])
                    {
                        calledMethod = candidate;
                        confidence = "medium";
                    }
                    else
                    {
                        continue;
                    }
                }

                string? dispatchVia = null;
                if (!targetMethods.Any(target =>
                        SymbolEqualityComparer.Default.Equals(calledMethod, target)
                        || SymbolEqualityComparer.Default.Equals(calledMethod.OriginalDefinition, target.OriginalDefinition)))
                {
                    var mapped = mappedMembers.FirstOrDefault(member =>
                        SymbolEqualityComparer.Default.Equals(calledMethod, member));
                    if (mapped is null)
                    {
                        if (confidence == "high")
                        {
                            RecordRejectedCallSite(rejectedCallSites, root, invocation, calledMethod, targetMethods[0], maxResults);
                        }

                        continue;
                    }

                    dispatchVia = GetQualifiedName(mapped.OriginalDefinition);
                }

                var caller = FindContainingMethod(
                    semanticModel,
                    invocation.SpanStart,
                    cancellationToken,
                    skipFunctionBodies: request.EnclosingMemberCallers == true);
                // A property or event accessor reports the member it belongs to, for both its name and its declaration.
                var callerMember = caller?.AssociatedSymbol ?? caller;
                var callerDeclaration = callerMember?.DeclaringSyntaxReferences.FirstOrDefault()?.GetSyntax(cancellationToken);
                if (caller is null || callerDeclaration is null)
                {
                    unresolvedCalls++;
                    continue;
                }

                var callSiteLineSpan = invocation.GetLocation().GetLineSpan();
                var callerLineSpan = callerDeclaration.GetLocation().GetLineSpan();
                var callSitePath = ToRelativePath(root, callSiteLineSpan.Path);
                var callerPath = ToRelativePath(root, callerLineSpan.Path);
                if (callSitePath is null || callerPath is null)
                {
                    unresolvedCalls++;
                    continue;
                }

                var fact = new CallerFact(
                    GetCallerQualifiedName(caller),
                    requestedTarget,
                    callerPath,
                    SourceSpan.From(callerLineSpan),
                    callSitePath,
                    SourceSpan.From(callSiteLineSpan),
                    "compiler_resolved",
                    confidence,
                    dispatchVia);
                if (dispatchVia is not null)
                {
                    dispatchCallers.Add(fact);
                }
                else if (callers.Count + dispatchCallers.Count < maximumCandidateFacts)
                {
                    callers.Add(fact);
                }
                else
                {
                    callerCandidateLimitReached = true;
                }
            }
        }

        if (unresolvedCalls > 0)
        {
            diagnostics.Add(WorkerDiagnostic.Worker(
                "WORKER_CALL_TARGET_UNRESOLVED",
                $"{unresolvedCalls} invocation(s) had no compiler-resolved caller or target"));
        }

        callers = callers
            .OrderBy(caller => caller.CallSiteRelativePath, StringComparer.Ordinal)
            .ThenBy(caller => caller.CallSiteSpan.StartLine)
            .ThenBy(caller => caller.CallSiteSpan.StartColumn)
            .ThenBy(caller => caller.CallerQualifiedName, StringComparer.Ordinal)
            .ToList();
        if (dispatchCallers.Count > 0)
        {
            // Direct callers come first so the result limit fills with them before dispatch
            // callers, and a caller that also calls the target directly is not repeated.
            var directDeclarations = callers.Select(caller => (caller.CallerQualifiedName, caller.CallerRelativePath, caller.CallerSpan.StartLine)).ToHashSet();
            callers.AddRange(dispatchCallers
                .Where(caller => !directDeclarations.Contains((caller.CallerQualifiedName, caller.CallerRelativePath, caller.CallerSpan.StartLine)))
                .OrderBy(caller => caller.CallSiteRelativePath, StringComparer.Ordinal)
                .ThenBy(caller => caller.CallSiteSpan.StartLine)
                .ThenBy(caller => caller.CallSiteSpan.StartColumn)
                .ThenBy(caller => caller.CallerQualifiedName, StringComparer.Ordinal));
            if (callers.Count > maximumCandidateFacts)
            {
                callers.RemoveRange(maximumCandidateFacts, callers.Count - maximumCandidateFacts);
                callerCandidateLimitReached = true;
            }
        }
        var truncatedByResults = callerCandidateLimitReached || callers.Count > maxResults;
        if (truncatedByResults)
        {
            diagnostics.Add(WorkerDiagnostic.Worker(
                "WORKER_MAX_RESULTS",
                $"caller results were truncated to {maxResults}"));
        }

        var partialCompilation = snapshot.Truncated
            || unresolvedCalls > 0
            || diagnostics.Any(diagnostic => diagnostic.Severity == "error");
        var selectedCallers = callers.Take(maxResults).ToList();
        return WorkerResponse.FromCallers(
            requestedTarget,
            selectedCallers,
            diagnostics,
            partialCompilation,
            snapshot.Truncated || truncatedByResults,
            snapshot.FilesSeen,
            snapshot.Files.Count,
            snapshot.TotalBytes) with { RejectedCallSites = rejectedCallSites };
    }

    /// <summary>
    /// Records a call whose member name matches the target but which the compiler bound to a
    /// different method, so a name-matched syntax edge at that site can be dropped.
    /// </summary>
    private static void RecordRejectedCallSite(
        List<CallSiteFact>? sites,
        string root,
        InvocationExpressionSyntax invocation,
        IMethodSymbol calledMethod,
        IMethodSymbol target,
        int maxResults)
    {
        if (sites is null
            || sites.Count >= maxResults
            || !string.Equals(calledMethod.Name, target.Name, StringComparison.Ordinal)
            // A reduced extension call is the target called with receiver syntax.
            || SymbolEqualityComparer.Default.Equals(calledMethod.ReducedFrom?.OriginalDefinition, target.OriginalDefinition))
        {
            return;
        }

        // The invoked name's line, which is where a syntax extractor records the call.
        SyntaxNode name = invocation.Expression switch
        {
            MemberAccessExpressionSyntax memberAccess => memberAccess.Name,
            MemberBindingExpressionSyntax memberBinding => memberBinding.Name,
            _ => invocation.Expression
        };
        var lineSpan = name.GetLocation().GetLineSpan();
        var path = ToRelativePath(root, lineSpan.Path);
        if (path is not null)
        {
            sites.Add(new CallSiteFact(path, SourceSpan.From(lineSpan)));
        }
    }

    private static async Task<WorkerResponse> FindReferencesAsync(WorkerRequest request, CancellationToken cancellationToken)
    {
        var compiled = await BuildCompilationAsync(request, cancellationToken);
        var root = compiled.Root;
        var snapshot = compiled.Snapshot;
        var compilation = compiled.Compilation;
        var diagnostics = compiled.Diagnostics;
        var requestedTarget = NormalizeQualifiedName(request.QualifiedTargetName!);
        var targetTypes = EnumerateNamedTypes(compilation.Assembly.GlobalNamespace, cancellationToken)
            .Where(symbol => string.Equals(GetQualifiedName(symbol), requestedTarget, StringComparison.Ordinal))
            .ToArray();

        if (targetTypes.Length == 0)
        {
            diagnostics.Add(WorkerDiagnostic.Worker(
                "WORKER_TARGET_NOT_FOUND",
                $"target type '{request.QualifiedTargetName}' was not found in the bounded source set"));
            return WorkerResponse.FromReferences(
                requestedTarget,
                [],
                diagnostics,
                partialCompilation: true,
                truncated: snapshot.Truncated,
                snapshot.FilesSeen,
                snapshot.Files.Count,
                snapshot.TotalBytes);
        }

        if (targetTypes.Length > 1)
        {
            diagnostics.Add(WorkerDiagnostic.Worker(
                "WORKER_TARGET_AMBIGUOUS",
                $"target type '{request.QualifiedTargetName}' resolves to multiple symbols"));
            return WorkerResponse.FromReferences(
                requestedTarget,
                [],
                diagnostics,
                partialCompilation: true,
                truncated: snapshot.Truncated,
                snapshot.FilesSeen,
                snapshot.Files.Count,
                snapshot.TotalBytes);
        }

        var targetType = targetTypes[0];
        var maxResults = Clamp(request.MaxResults ?? DefaultMaxResults, 1, MaximumMaxResults);
        var maxOutputBytes = Clamp(request.MaxOutputBytes ?? DefaultMaxOutputBytes, 512, MaximumMaxOutputBytes);
        var maximumCandidateFacts = Math.Min(
            maxResults + 1,
            Math.Max(2, maxOutputBytes / 256 + 1));
        var candidateLimitReached = false;
        var references = new List<ReferenceFact>(Math.Min(maximumCandidateFacts, 1_024));
        var seen = new HashSet<string>(StringComparer.Ordinal);

        void AddReference(
            SemanticModel semanticModel,
            SyntaxNode syntax,
            string referenceKind)
        {
            var source = FindSourceMethod(semanticModel, syntax, cancellationToken);
            // A property or event accessor is named and located as the member it belongs to, as callers are.
            var sourceMember = source?.AssociatedSymbol ?? source;
            var sourceDeclaration = sourceMember?.DeclaringSyntaxReferences.FirstOrDefault()?.GetSyntax(cancellationToken);
            if (source is null || sourceDeclaration is null)
            {
                return;
            }

            var referenceLineSpan = syntax.GetLocation().GetLineSpan();
            var sourceLineSpan = sourceDeclaration.GetLocation().GetLineSpan();
            var referencePath = ToRelativePath(root, referenceLineSpan.Path);
            var sourcePath = ToRelativePath(root, sourceLineSpan.Path);
            if (referencePath is null || sourcePath is null)
            {
                return;
            }

            var key = $"{referenceKind}\n{referencePath}\n{syntax.SpanStart}\n{GetCallerQualifiedName(source)}";
            if (!seen.Add(key))
            {
                return;
            }

            var fact = new ReferenceFact(
                GetCallerQualifiedName(source),
                requestedTarget,
                sourcePath,
                SourceSpan.From(sourceLineSpan),
                referencePath,
                SourceSpan.From(referenceLineSpan),
                referenceKind,
                "compiler_resolved",
                "high");
            if (references.Count < maximumCandidateFacts)
            {
                references.Add(fact);
                return;
            }

            candidateLimitReached = true;
            var worstIndex = 0;
            for (var index = 1; index < references.Count; index++)
            {
                if (CompareReferencePriority(references[index], references[worstIndex]) > 0)
                {
                    worstIndex = index;
                }
            }
            if (CompareReferencePriority(fact, references[worstIndex]) < 0)
            {
                references[worstIndex] = fact;
            }
        }

        foreach (var syntaxTree in compilation.SyntaxTrees)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var semanticModel = compilation.GetSemanticModel(syntaxTree);
            var syntaxRoot = await syntaxTree.GetRootAsync(cancellationToken);

            foreach (var creation in syntaxRoot.DescendantNodes().OfType<ObjectCreationExpressionSyntax>())
            {
                cancellationToken.ThrowIfCancellationRequested();
                var constructor = semanticModel.GetSymbolInfo(creation, cancellationToken).Symbol as IMethodSymbol;
                var constructedType = constructor?.ContainingType
                    ?? semanticModel.GetTypeInfo(creation, cancellationToken).Type as INamedTypeSymbol;
                if (constructedType is not null
                    && (SymbolEqualityComparer.Default.Equals(constructedType, targetType)
                        || SymbolEqualityComparer.Default.Equals(constructedType.OriginalDefinition, targetType.OriginalDefinition)))
                {
                    AddReference(semanticModel, creation, "constructs");
                }
            }

            foreach (var typeSyntax in syntaxRoot.DescendantNodes().OfType<TypeSyntax>())
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (typeSyntax.Ancestors().OfType<ObjectCreationExpressionSyntax>()
                    .Any(creation => creation.Type.Span.Contains(typeSyntax.Span)))
                {
                    continue;
                }

                var referencedType = semanticModel.GetTypeInfo(typeSyntax, cancellationToken).Type as INamedTypeSymbol;
                if (referencedType is not null
                    && (SymbolEqualityComparer.Default.Equals(referencedType, targetType)
                        || SymbolEqualityComparer.Default.Equals(referencedType.OriginalDefinition, targetType.OriginalDefinition)))
                {
                    AddReference(semanticModel, typeSyntax, "references");
                }
            }

            foreach (var name in syntaxRoot.DescendantNodes().OfType<SimpleNameSyntax>())
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (name.Ancestors().OfType<ObjectCreationExpressionSyntax>()
                    .Any(creation => creation.Type.Span.Contains(name.Span)))
                {
                    continue;
                }

                var symbol = semanticModel.GetSymbolInfo(name, cancellationToken).Symbol;
                var referencedType = symbol switch
                {
                    INamedTypeSymbol namedType => namedType,
                    IAliasSymbol alias => alias.Target as INamedTypeSymbol,
                    _ => null
                } ?? semanticModel.GetTypeInfo(name, cancellationToken).Type as INamedTypeSymbol;
                if (referencedType is not null
                    && (SymbolEqualityComparer.Default.Equals(referencedType, targetType)
                        || SymbolEqualityComparer.Default.Equals(referencedType.OriginalDefinition, targetType.OriginalDefinition)))
                {
                    AddReference(semanticModel, name, "references");
                }
            }
        }

        references.Sort(CompareReferencePriority);
        var truncatedByResults = candidateLimitReached || references.Count > maxResults;
        if (truncatedByResults)
        {
            diagnostics.Add(WorkerDiagnostic.Worker(
                "WORKER_MAX_RESULTS",
                $"reference results were truncated to {maxResults}"));
        }

        var partialCompilation = snapshot.Truncated
            || diagnostics.Any(diagnostic => diagnostic.Severity == "error");
        return WorkerResponse.FromReferences(
            requestedTarget,
            references.Take(maxResults).ToArray(),
            diagnostics,
            partialCompilation,
            snapshot.Truncated || truncatedByResults,
            snapshot.FilesSeen,
            snapshot.Files.Count,
            snapshot.TotalBytes);
    }

    private static int CompareReferencePriority(ReferenceFact left, ReferenceFact right)
    {
        var comparison = (left.ReferenceKind == "constructs" ? 0 : 1)
            .CompareTo(right.ReferenceKind == "constructs" ? 0 : 1);
        if (comparison != 0) return comparison;
        comparison = (IsTestPath(left.ReferenceRelativePath) ? 1 : 0)
            .CompareTo(IsTestPath(right.ReferenceRelativePath) ? 1 : 0);
        if (comparison != 0) return comparison;
        comparison = StringComparer.Ordinal.Compare(left.ReferenceRelativePath, right.ReferenceRelativePath);
        if (comparison != 0) return comparison;
        comparison = left.ReferenceSpan.StartLine.CompareTo(right.ReferenceSpan.StartLine);
        if (comparison != 0) return comparison;
        comparison = left.ReferenceSpan.StartColumn.CompareTo(right.ReferenceSpan.StartColumn);
        if (comparison != 0) return comparison;
        comparison = StringComparer.Ordinal.Compare(left.ReferenceKind, right.ReferenceKind);
        return comparison != 0
            ? comparison
            : StringComparer.Ordinal.Compare(left.SourceQualifiedName, right.SourceQualifiedName);
    }

    private static bool IsTestPath(string path) =>
        path.StartsWith("Tests/", StringComparison.OrdinalIgnoreCase)
        || path.Contains("/Tests/", StringComparison.OrdinalIgnoreCase)
        || path.Contains(".Tests/", StringComparison.OrdinalIgnoreCase)
        || path.StartsWith("tests/", StringComparison.OrdinalIgnoreCase)
        || path.Contains("/tests/", StringComparison.OrdinalIgnoreCase);

    private static async Task<CompilationSnapshot> BuildCompilationAsync(
        WorkerRequest request,
        CancellationToken cancellationToken)
    {
        var root = Path.GetFullPath(request.RepositoryPath!);
        if (!Directory.Exists(root))
        {
            throw new DirectoryNotFoundException("repository_path does not exist");
        }

        var maxFiles = Clamp(request.MaxFiles ?? DefaultMaxFiles, 1, MaximumMaxFiles);
        var maxFileBytes = Clamp(request.MaxFileBytes ?? DefaultMaxFileBytes, 1, MaximumMaxFileBytes);
        var maxTotalBytes = Clamp(request.MaxTotalBytes ?? DefaultMaxTotalBytes, maxFileBytes, MaximumMaxTotalBytes);
        var snapshot = await RepositorySnapshot.LoadAsync(root, maxFiles, maxFileBytes, maxTotalBytes, cancellationToken);

        var trees = ImmutableArray.CreateBuilder<SyntaxTree>(snapshot.Files.Count);
        var parseOptions = new CSharpParseOptions(
            languageVersion: LanguageVersion.Latest,
            documentationMode: DocumentationMode.Parse,
            kind: SourceCodeKind.Regular);
        foreach (var sourceFile in snapshot.Files)
        {
            cancellationToken.ThrowIfCancellationRequested();
            trees.Add(CSharpSyntaxTree.ParseText(
                sourceFile.Content,
                parseOptions,
                path: sourceFile.FullPath,
                encoding: Encoding.UTF8));
        }

        // A project with <ImplicitUsings> compiles every file with the SDK's generated global
        // usings; without them, files that rely on those usings bind framework types as errors.
        if (request.ImplicitUsings == true && RepositorySnapshot.EnablesImplicitUsings(root, cancellationToken))
        {
            trees.Add(CSharpSyntaxTree.ParseText(SdkImplicitUsings, parseOptions, encoding: Encoding.UTF8));
        }

        var compilation = CSharpCompilation.Create(
            assemblyName: "Symbolgraph.CSharpSemantic",
            syntaxTrees: trees,
            references: PlatformReferences.Value,
            options: new CSharpCompilationOptions(
                OutputKind.DynamicallyLinkedLibrary,
                optimizationLevel: OptimizationLevel.Debug,
                nullableContextOptions: NullableContextOptions.Enable,
                allowUnsafe: true));

        var diagnostics = snapshot.Diagnostics.ToList();
        var roslynDiagnostics = compilation.GetDiagnostics(cancellationToken);
        diagnostics.AddRange(roslynDiagnostics.Select(diagnostic => ToWorkerDiagnostic(diagnostic, root)));
        return new CompilationSnapshot(root, snapshot, compilation, diagnostics);
    }

    private static bool ImplementsInterface(INamedTypeSymbol type, INamedTypeSymbol requestedInterface)
    {
        return type.AllInterfaces.Any(candidate =>
            SymbolEqualityComparer.Default.Equals(candidate, requestedInterface)
            || SymbolEqualityComparer.Default.Equals(candidate.OriginalDefinition, requestedInterface.OriginalDefinition));
    }

    private static ImmutableArray<MetadataReference> CreatePlatformReferences()
    {
        var tpa = AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES") as string;
        if (string.IsNullOrWhiteSpace(tpa))
        {
            return ImmutableArray<MetadataReference>.Empty;
        }

        var builder = ImmutableArray.CreateBuilder<MetadataReference>();
        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var path in tpa.Split(Path.PathSeparator, StringSplitOptions.RemoveEmptyEntries))
        {
            if (seen.Add(path) && File.Exists(path))
            {
                try
                {
                    builder.Add(MetadataReference.CreateFromFile(path));
                }
                catch (Exception exception) when (exception is IOException or ArgumentException)
                {
                    // A platform assembly that cannot be read is reflected in the source diagnostics.
                }
            }
        }

        return builder.ToImmutable();
    }

    private static IEnumerable<INamedTypeSymbol> EnumerateNamedTypes(INamespaceSymbol root, CancellationToken cancellationToken)
    {
        foreach (var namespaceSymbol in root.GetNamespaceMembers().OrderBy(item => item.Name, StringComparer.Ordinal))
        {
            foreach (var type in EnumerateNamespaceTypes(namespaceSymbol, cancellationToken))
            {
                yield return type;
            }
        }
    }

    private static IEnumerable<IMethodSymbol> EnumerateMethodSymbols(
        INamespaceSymbol root,
        CancellationToken cancellationToken)
    {
        foreach (var type in EnumerateNamedTypes(root, cancellationToken))
        {
            cancellationToken.ThrowIfCancellationRequested();
            foreach (var method in type.GetMembers().OfType<IMethodSymbol>().OrderBy(item => item.Name, StringComparer.Ordinal))
            {
                yield return method;
            }
        }
    }

    /// <param name="skipFunctionBodies">
    /// Attribute a call inside a lambda or local function to the enclosing member, as the
    /// syntax index does; otherwise the anonymous function itself (with an empty name) is returned.
    /// </param>
    private static IMethodSymbol? FindContainingMethod(
        SemanticModel semanticModel,
        int position,
        CancellationToken cancellationToken,
        bool skipFunctionBodies = false)
    {
        for (var symbol = semanticModel.GetEnclosingSymbol(position, cancellationToken);
             symbol is not null;
             symbol = symbol.ContainingSymbol)
        {
            if (symbol is IMethodSymbol method
                && !(skipFunctionBodies && method.MethodKind is MethodKind.AnonymousFunction or MethodKind.LocalFunction))
            {
                return method;
            }
        }

        return null;
    }

    private static IMethodSymbol? FindSourceMethod(
        SemanticModel semanticModel,
        SyntaxNode syntax,
        CancellationToken cancellationToken)
    {
        var declaration = syntax.AncestorsAndSelf().OfType<BaseMethodDeclarationSyntax>().FirstOrDefault();
        if (declaration is not null
            && semanticModel.GetDeclaredSymbol(declaration, cancellationToken) is IMethodSymbol method)
        {
            return method;
        }

        var localFunction = syntax.AncestorsAndSelf().OfType<LocalFunctionStatementSyntax>().FirstOrDefault();
        if (localFunction is not null
            && semanticModel.GetDeclaredSymbol(localFunction, cancellationToken) is IMethodSymbol localMethod)
        {
            return localMethod;
        }

        return FindContainingMethod(semanticModel, syntax.SpanStart, cancellationToken);
    }

    private static IEnumerable<INamedTypeSymbol> EnumerateNamespaceTypes(INamespaceSymbol namespaceSymbol, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        foreach (var type in namespaceSymbol.GetTypeMembers().OrderBy(item => item.Name, StringComparer.Ordinal))
        {
            foreach (var nested in EnumerateNestedTypes(type, cancellationToken))
            {
                yield return nested;
            }
        }

        foreach (var childNamespace in namespaceSymbol.GetNamespaceMembers().OrderBy(item => item.Name, StringComparer.Ordinal))
        {
            foreach (var type in EnumerateNamespaceTypes(childNamespace, cancellationToken))
            {
                yield return type;
            }
        }
    }

    private static IEnumerable<INamedTypeSymbol> EnumerateNestedTypes(INamedTypeSymbol type, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        yield return type;
        foreach (var nestedType in type.GetTypeMembers().OrderBy(item => item.Name, StringComparer.Ordinal))
        {
            foreach (var descendant in EnumerateNestedTypes(nestedType, cancellationToken))
            {
                yield return descendant;
            }
        }
    }

    private static ImplementationFact? ToImplementationFact(INamedTypeSymbol symbol, string root)
    {
        var location = symbol.Locations.FirstOrDefault(item => item.IsInSource);
        if (location is null)
        {
            return null;
        }

        var lineSpan = location.GetLineSpan();
        var relativePath = ToRelativePath(root, lineSpan.Path);
        if (relativePath is null)
        {
            return null;
        }

        return new ImplementationFact(
            GetQualifiedName(symbol),
            relativePath,
            SourceSpan.From(lineSpan),
            symbol.IsAbstract,
            symbol.TypeKind.ToString().ToLowerInvariant(),
            "compiler_resolved",
            "high");
    }

    private static WorkerDiagnostic ToWorkerDiagnostic(Diagnostic diagnostic, string root)
    {
        var location = diagnostic.Location;
        string? relativePath = null;
        SourceSpan? span = null;
        if (location is not null && location.IsInSource)
        {
            var lineSpan = location.GetLineSpan();
            relativePath = ToRelativePath(root, lineSpan.Path);
            span = SourceSpan.From(lineSpan);
        }

        return new WorkerDiagnostic(
            diagnostic.Id,
            diagnostic.Severity.ToString().ToLowerInvariant(),
            diagnostic.GetMessage(CultureInfo.InvariantCulture),
            relativePath,
            span);
    }

    private static string GetQualifiedName(INamedTypeSymbol symbol)
    {
        return NormalizeQualifiedName(symbol.ToDisplayString(SymbolDisplayFormat.CSharpErrorMessageFormat));
    }

    private static string GetQualifiedName(IMethodSymbol symbol)
    {
        var containingType = symbol.ContainingType;
        return containingType is null
            ? NormalizeQualifiedName(symbol.Name)
            : $"{GetQualifiedName(containingType)}.{symbol.Name}";
    }

    // A property or event accessor is named for the member it belongs to (Order.Total, not Order.get_Total),
    // so its caller matches the index entry for that member.
    private static string GetCallerQualifiedName(IMethodSymbol accessor)
    {
        var containingType = accessor.ContainingType;
        var name = accessor.AssociatedSymbol?.Name ?? accessor.Name;
        return containingType is null
            ? NormalizeQualifiedName(name)
            : $"{GetQualifiedName(containingType)}.{name}";
    }

    private static string NormalizeQualifiedName(string name)
    {
        var normalized = name.Trim();
        return normalized.StartsWith("global::", StringComparison.Ordinal)
            ? normalized["global::".Length..]
            : normalized;
    }

    private static string? ToRelativePath(string root, string path)
    {
        if (string.IsNullOrWhiteSpace(path))
        {
            return null;
        }

        var fullPath = Path.GetFullPath(path);
        var relative = Path.GetRelativePath(root, fullPath);
        if (relative == "." || relative.StartsWith("..", StringComparison.Ordinal) || Path.IsPathRooted(relative))
        {
            return null;
        }

        return relative.Replace(Path.DirectorySeparatorChar, '/').Replace(Path.AltDirectorySeparatorChar, '/');
    }

    private static int Clamp(int value, int minimum, int maximum) => Math.Min(Math.Max(value, minimum), maximum);

    private sealed record WorkerRequest(
        [property: JsonPropertyName("repository_path")] string? RepositoryPath,
        [property: JsonPropertyName("operation")] string? Operation,
        [property: JsonPropertyName("qualified_interface_name")] string? QualifiedInterfaceName,
        [property: JsonPropertyName("qualified_target_name")] string? QualifiedTargetName,
        [property: JsonPropertyName("max_files")] int? MaxFiles,
        [property: JsonPropertyName("max_file_bytes")] int? MaxFileBytes,
        [property: JsonPropertyName("max_total_bytes")] int? MaxTotalBytes,
        [property: JsonPropertyName("max_results")] int? MaxResults,
        [property: JsonPropertyName("max_output_bytes")] int? MaxOutputBytes,
        [property: JsonPropertyName("timeout_ms")] int? TimeoutMilliseconds,
        [property: JsonPropertyName("protocol_version")] string? ProtocolVersion,
        [property: JsonPropertyName("include_dispatch")] bool? IncludeDispatch = null,
        [property: JsonPropertyName("implicit_usings")] bool? ImplicitUsings = null,
        [property: JsonPropertyName("report_rejected_calls")] bool? ReportRejectedCalls = null,
        [property: JsonPropertyName("candidate_calls")] bool? CandidateCalls = null,
        [property: JsonPropertyName("enclosing_member_callers")] bool? EnclosingMemberCallers = null,
        [property: JsonPropertyName("qualified_target_names")] IReadOnlyList<string>? QualifiedTargetNames = null);

    private sealed record SourceFile(string FullPath, string Content);

    private sealed record CompilationSnapshot(
        string Root,
        RepositorySnapshot Snapshot,
        CSharpCompilation Compilation,
        List<WorkerDiagnostic> Diagnostics);

    private sealed record RepositorySnapshot(
        IReadOnlyList<SourceFile> Files,
        IReadOnlyList<WorkerDiagnostic> Diagnostics,
        int FilesSeen,
        int TotalBytes,
        bool Truncated)
    {
        public static async Task<RepositorySnapshot> LoadAsync(
            string root,
            int maxFiles,
            int maxFileBytes,
            int maxTotalBytes,
            CancellationToken cancellationToken)
        {
            var diagnostics = new List<WorkerDiagnostic>();
            var selected = new SortedSet<string>(StringComparer.OrdinalIgnoreCase);
            var filesSeen = 0;
            var truncated = false;

            foreach (var path in EnumerateCSharpFiles(root, cancellationToken))
            {
                cancellationToken.ThrowIfCancellationRequested();
                filesSeen++;
                if (IsGeneratedFile(path))
                {
                    if (diagnostics.Count < MaximumDiagnostics)
                    {
                        diagnostics.Add(WorkerDiagnostic.Worker(
                            "WORKER_GENERATED_SKIPPED",
                            "generated C# source was excluded from the loose-file compilation",
                            ToRelativePath(root, path)));
                    }

                    truncated = true;
                    continue;
                }

                selected.Add(path);
                if (selected.Count > maxFiles)
                {
                    selected.Remove(selected.Max!);
                    truncated = true;
                }
            }

            var files = new List<SourceFile>(selected.Count);
            var totalBytes = 0;
            foreach (var path in selected)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var relativePath = ToRelativePath(root, path)!;
                var fileInfo = new FileInfo(path);
                if (fileInfo.Length > maxFileBytes)
                {
                    diagnostics.Add(WorkerDiagnostic.Worker(
                        "WORKER_FILE_TOO_LARGE",
                        $"skipped C# file larger than {maxFileBytes} bytes",
                        relativePath));
                    truncated = true;
                    continue;
                }

                if (totalBytes + fileInfo.Length > maxTotalBytes)
                {
                    diagnostics.Add(WorkerDiagnostic.Worker(
                        "WORKER_TOTAL_BYTES_LIMIT",
                        $"skipped file because the {maxTotalBytes}-byte source budget is exhausted",
                        relativePath));
                    truncated = true;
                    continue;
                }

                try
                {
                    var content = await File.ReadAllTextAsync(path, Encoding.UTF8, cancellationToken);
                    var bytes = Encoding.UTF8.GetByteCount(content);
                    if (bytes > maxFileBytes || totalBytes + bytes > maxTotalBytes)
                    {
                        diagnostics.Add(WorkerDiagnostic.Worker(
                            "WORKER_SOURCE_BYTES_LIMIT",
                            "skipped source after decoding because its UTF-8 byte count exceeds the source budget",
                            relativePath));
                        truncated = true;
                        continue;
                    }

                    files.Add(new SourceFile(path, content));
                    totalBytes += bytes;
                }
                catch (Exception exception) when (exception is IOException or UnauthorizedAccessException or DecoderFallbackException)
                {
                    diagnostics.Add(WorkerDiagnostic.Worker(
                        "WORKER_FILE_READ",
                        $"could not read source file: {exception.Message}",
                        relativePath));
                    truncated = true;
                }
            }

            return new RepositorySnapshot(files, diagnostics, filesSeen, totalBytes, truncated);
        }

        // SDK implicit usings are added to the one compilation, so they are only correct when every project gets them.
        // A project's own <ImplicitUsings> setting wins; otherwise the nearest Directory.Build.props above it decides.
        public static bool EnablesImplicitUsings(string root, CancellationToken cancellationToken)
        {
            var files = EnumerateCSharpFiles(root, cancellationToken, IsProjectFile).ToList();
            var propsSettings = files
                .Where(path => !IsCsprojFile(path))
                .Select(path => (Prefix: Path.GetDirectoryName(path) + Path.DirectorySeparatorChar, Setting: ImplicitUsingsSetting(ReadProjectText(path))))
                .Where(props => props.Setting is not null)
                .ToList();
            var projects = files.Where(IsCsprojFile).ToList();
            return projects.Count > 0 && projects.All(path =>
            {
                var text = ReadProjectText(path);
                if (text is null)
                {
                    return false;
                }
                var own = ImplicitUsingsSetting(text);
                if (own is not null)
                {
                    return own.Value;
                }
                var directory = Path.GetDirectoryName(path) + Path.DirectorySeparatorChar;
                var nearest = propsSettings
                    .Where(props => directory.StartsWith(props.Prefix, StringComparison.Ordinal))
                    .OrderByDescending(props => props.Prefix.Length)
                    .FirstOrDefault();
                return nearest.Setting == true;
            });
        }

        private static string? ReadProjectText(string path)
        {
            try
            {
                return File.ReadAllText(path);
            }
            catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
            {
                return null;
            }
        }

        // true or false when the file sets <ImplicitUsings>, null when it does not (or cannot be read).
        private static bool? ImplicitUsingsSetting(string? text) =>
            text is null || !ImplicitUsingsSet.IsMatch(text) ? null : ImplicitUsingsEnabled.IsMatch(text);

        private static bool IsCsprojFile(string path) =>
            string.Equals(Path.GetExtension(path), ".csproj", StringComparison.OrdinalIgnoreCase);

        private static readonly System.Text.RegularExpressions.Regex ImplicitUsingsSet = new(
            @"<ImplicitUsings[\s>]",
            System.Text.RegularExpressions.RegexOptions.IgnoreCase);

        private static readonly System.Text.RegularExpressions.Regex ImplicitUsingsEnabled = new(
            @"<ImplicitUsings>\s*(enable|true)\s*</ImplicitUsings>",
            System.Text.RegularExpressions.RegexOptions.IgnoreCase);

        private static bool IsProjectFile(string path) =>
            string.Equals(Path.GetExtension(path), ".csproj", StringComparison.OrdinalIgnoreCase)
            || string.Equals(Path.GetFileName(path), "Directory.Build.props", StringComparison.OrdinalIgnoreCase);

        private static bool IsCSharpFile(string path) =>
            string.Equals(Path.GetExtension(path), ".cs", StringComparison.OrdinalIgnoreCase);

        private static IEnumerable<string> EnumerateCSharpFiles(
            string root,
            CancellationToken cancellationToken,
            Func<string, bool>? include = null)
        {
            include ??= IsCSharpFile;
            var directories = new Stack<string>();
            directories.Push(root);
            while (directories.Count > 0)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var current = directories.Pop();
                IEnumerable<string> childDirectories;
                try
                {
                    childDirectories = Directory.EnumerateDirectories(current)
                        .Where(path => !ShouldSkipDirectory(root, path) && !IsReparsePoint(path))
                        .OrderByDescending(path => path, StringComparer.OrdinalIgnoreCase)
                        .ToArray();
                }
                catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
                {
                    continue;
                }

                foreach (var directory in childDirectories)
                {
                    directories.Push(directory);
                }

                IEnumerable<string> childFiles;
                try
                {
                    childFiles = Directory.EnumerateFiles(current)
                        .Where(include)
                        .Where(path => !IsReparsePoint(path))
                        .OrderBy(path => path, StringComparer.OrdinalIgnoreCase)
                        .ToArray();
                }
                catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
                {
                    continue;
                }

                foreach (var file in childFiles)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    yield return file;
                }
            }
        }

        private static bool ShouldSkipDirectory(string root, string path)
        {
            var relative = Path.GetRelativePath(root, path);
            return relative.Split([Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar], StringSplitOptions.RemoveEmptyEntries)
                .Any(segment => segment is ".git" or "target" or "bin" or "obj" or ".worktrees" or ".tokensave" or ".retrieval");
        }

        private static bool IsGeneratedFile(string path)
        {
            var name = Path.GetFileName(path);
            return name.EndsWith(".g.cs", StringComparison.OrdinalIgnoreCase)
                || name.EndsWith(".designer.cs", StringComparison.OrdinalIgnoreCase)
                || name.EndsWith(".generated.cs", StringComparison.OrdinalIgnoreCase);
        }

        private static bool IsReparsePoint(string path)
        {
            try
            {
                return File.GetAttributes(path).HasFlag(FileAttributes.ReparsePoint);
            }
            catch (IOException)
            {
                return true;
            }
            catch (UnauthorizedAccessException)
            {
                return true;
            }
        }
    }

    private sealed record WorkerResponse(
        [property: JsonPropertyName("protocol_version")] string ProtocolVersion,
        bool Ok,
        string Operation,
        [property: JsonPropertyName("qualified_interface_name")] string? QualifiedInterfaceName,
        [property: JsonPropertyName("qualified_target_name")] string? QualifiedTargetName,
        IReadOnlyList<ImplementationFact> Implementations,
        IReadOnlyList<CallerFact> Callers,
        IReadOnlyList<ReferenceFact> References,
        IReadOnlyList<WorkerDiagnostic> Diagnostics,
        [property: JsonPropertyName("partial_compilation")] bool PartialCompilation,
        bool Truncated,
        [property: JsonPropertyName("files_seen")] int FilesSeen,
        [property: JsonPropertyName("files_compiled")] int FilesCompiled,
        [property: JsonPropertyName("source_bytes")] int SourceBytes,
        WorkerError? Error,
        [property: JsonPropertyName("rejected_call_sites")] IReadOnlyList<CallSiteFact>? RejectedCallSites = null,
        [property: JsonPropertyName("targets")] IReadOnlyList<WorkerResponse>? Targets = null)
    {
        public static WorkerResponse From(
            string interfaceName,
            IReadOnlyList<ImplementationFact> implementations,
            IReadOnlyList<WorkerDiagnostic> diagnostics,
            bool partialCompilation,
            bool truncated,
            int filesSeen,
            int filesCompiled,
            int sourceBytes) => new(
                WorkerEngine.ProtocolVersion,
                true,
                "implementations",
                interfaceName,
                null,
                implementations,
                [],
                [],
                diagnostics.Take(MaximumDiagnostics).ToArray(),
                partialCompilation,
                truncated,
                filesSeen,
                filesCompiled,
                sourceBytes,
                null);

        public static WorkerResponse Partial(
            string interfaceName,
            IReadOnlyList<WorkerDiagnostic> diagnostics,
            bool truncated) => From(interfaceName, [], diagnostics, partialCompilation: true, truncated, 0, 0, 0);

        public static WorkerResponse FromCallers(
            string targetName,
            IReadOnlyList<CallerFact> callers,
            IReadOnlyList<WorkerDiagnostic> diagnostics,
            bool partialCompilation,
            bool truncated,
            int filesSeen,
            int filesCompiled,
            int sourceBytes) => new(
                WorkerEngine.ProtocolVersion,
                true,
                "callers",
                null,
                targetName,
                [],
                callers,
                [],
                diagnostics.Take(MaximumDiagnostics).ToArray(),
                partialCompilation,
                truncated,
                filesSeen,
                filesCompiled,
                sourceBytes,
                null);

        public static WorkerResponse Batch(IReadOnlyList<WorkerResponse> targets) => new(
            WorkerEngine.ProtocolVersion,
            true,
            "callers",
            null,
            null,
            [],
            [],
            [],
            [],
            false,
            false,
            0,
            0,
            0,
            null,
            null,
            targets);

        public static WorkerResponse PartialCallers(
            string targetName,
            IReadOnlyList<WorkerDiagnostic> diagnostics,
            bool truncated) => FromCallers(targetName, [], diagnostics, partialCompilation: true, truncated, 0, 0, 0);

        public static WorkerResponse FromReferences(
            string targetName,
            IReadOnlyList<ReferenceFact> references,
            IReadOnlyList<WorkerDiagnostic> diagnostics,
            bool partialCompilation,
            bool truncated,
            int filesSeen,
            int filesCompiled,
            int sourceBytes) => new(
                WorkerEngine.ProtocolVersion,
                true,
                "references",
                null,
                targetName,
                [],
                [],
                references,
                diagnostics.Take(MaximumDiagnostics).ToArray(),
                partialCompilation,
                truncated,
                filesSeen,
                filesCompiled,
                sourceBytes,
                null);

        public static WorkerResponse PartialReferences(
            string targetName,
            IReadOnlyList<WorkerDiagnostic> diagnostics,
            bool truncated) => FromReferences(targetName, [], diagnostics, partialCompilation: true, truncated, 0, 0, 0);

        public static WorkerResponse ProtocolError(string code, string message, string? operation = null) => new(
            WorkerEngine.ProtocolVersion,
            false,
            operation ?? "unknown",
            null,
            null,
            [],
            [],
            [],
            [],
            false,
            false,
            0,
            0,
            0,
            new WorkerError(code, message));
    }

    private sealed record CallerFact(
        [property: JsonPropertyName("caller_qualified_name")] string CallerQualifiedName,
        [property: JsonPropertyName("target_qualified_name")] string TargetQualifiedName,
        [property: JsonPropertyName("caller_relative_path")] string CallerRelativePath,
        [property: JsonPropertyName("caller_span")] SourceSpan CallerSpan,
        [property: JsonPropertyName("call_site_relative_path")] string CallSiteRelativePath,
        [property: JsonPropertyName("call_site_span")] SourceSpan CallSiteSpan,
        [property: JsonPropertyName("resolution_kind")] string ResolutionKind,
        string Confidence,
        [property: JsonPropertyName("dispatch_via")] string? DispatchVia = null);

    private sealed record CallSiteFact(
        [property: JsonPropertyName("relative_path")] string RelativePath,
        SourceSpan Span);

    private sealed record ReferenceFact(
        [property: JsonPropertyName("source_qualified_name")] string SourceQualifiedName,
        [property: JsonPropertyName("target_qualified_name")] string TargetQualifiedName,
        [property: JsonPropertyName("source_relative_path")] string SourceRelativePath,
        [property: JsonPropertyName("source_span")] SourceSpan SourceSpan,
        [property: JsonPropertyName("reference_relative_path")] string ReferenceRelativePath,
        [property: JsonPropertyName("reference_span")] SourceSpan ReferenceSpan,
        [property: JsonPropertyName("reference_kind")] string ReferenceKind,
        [property: JsonPropertyName("resolution_kind")] string ResolutionKind,
        string Confidence);

    private sealed record ImplementationFact(
        [property: JsonPropertyName("qualified_name")] string QualifiedName,
        [property: JsonPropertyName("relative_path")] string RelativePath,
        SourceSpan Span,
        [property: JsonPropertyName("abstract")] bool IsAbstract,
        string Kind,
        [property: JsonPropertyName("resolution_kind")] string ResolutionKind,
        string Confidence);

    private sealed record WorkerDiagnostic(
        string Id,
        string Severity,
        string Message,
        [property: JsonPropertyName("relative_path")] string? RelativePath,
        SourceSpan? Span)
    {
        public static WorkerDiagnostic Worker(string id, string message, string? relativePath = null) =>
            new(id, "warning", message, relativePath, null);
    }

    private sealed record WorkerError(string Code, string Message);

    private sealed record SourceSpan(
        [property: JsonPropertyName("start_line")] int StartLine,
        [property: JsonPropertyName("start_column")] int StartColumn,
        [property: JsonPropertyName("end_line")] int EndLine,
        [property: JsonPropertyName("end_column")] int EndColumn)
    {
        public static SourceSpan From(FileLinePositionSpan span) => new(
            span.StartLinePosition.Line + 1,
            span.StartLinePosition.Character + 1,
            span.EndLinePosition.Line + 1,
            span.EndLinePosition.Character + 1);
    }
}
