using System.Diagnostics;
using System.Text;
using System.Text.Json;

namespace Symbolgraph.CSharpSemantic.IntegrationTests;

internal static class Program
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    public static async Task<int> Main()
    {
        var failures = new List<string>();
        await RunAsync("compiler resolves production and fake implementations", TestImplementationsAsync, failures);
        await RunAsync("implementation response bytes are bounded", TestImplementationByteBudgetAsync, failures);
        await RunAsync("partial compilation is explicit", TestPartialCompilationAsync, failures);
        await RunAsync("compiler resolves callers through a factory local", TestCallersAsync, failures);
        await RunAsync("compiler resolves constructions and type references", TestReferencesAsync, failures);
        await RunAsync("caller results are bounded and explain truncation", TestCallerTruncationAsync, failures);
        await RunAsync("caller response bytes are bounded", TestCallerByteBudgetAsync, failures);
        await RunAsync("partial caller responses are byte bounded", TestMissingCallerByteBudgetAsync, failures);
        await RunAsync("large caller sets are bounded without quadratic trimming", TestLargeCallerBudgetAsync, failures);
        await RunAsync("unsuffixed overload targets are rejected as ambiguous", TestCallerOverloadAmbiguityAsync, failures);
        await RunAsync("dispatch callers resolve through implemented interface members", TestDispatchInterfaceCallersAsync, failures);
        await RunAsync("dispatch callers resolve through explicit implementations", TestDispatchExplicitImplementationCallersAsync, failures);
        await RunAsync("dispatch callers resolve through overridden base members", TestDispatchOverrideCallersAsync, failures);
        await RunAsync("dispatch excludes same-name overloads and unrelated members", TestDispatchExcludesUnrelatedMembersAsync, failures);
        await RunAsync("dispatch excludes other generic instantiations", TestDispatchExcludesOtherGenericInstantiationAsync, failures);
        await RunAsync("direct callers are not repeated as dispatch callers", TestDispatchDoesNotRepeatDirectCallersAsync, failures);
        await RunAsync("same-name overloads keep their own dispatch callers", TestDispatchOverloadsAreNotCollapsedAsync, failures);
        await RunAsync("dispatch callers follow direct callers under the limit", TestDispatchCallersFollowDirectCallersAsync, failures);
        await RunAsync("interface targets keep direct callers only", TestDispatchLeavesInterfaceTargetsDirectAsync, failures);
        await RunAsync("callers without include_dispatch are byte-identical", TestCallersWithoutDispatchIsUnchangedAsync, failures);
        await RunAsync("batched callers answer each name alone", TestBatchedCallersAnswerEachTargetAloneAsync, failures);
        await RunAsync("batched callers bound each target separately", TestBatchedCallersBoundEachTargetSeparatelyAsync, failures);
        await RunAsync("SDK implicit usings bind calls in files without using directives", TestImplicitUsingsBindCallersAsync, failures);
        await RunAsync("implicit usings do not leak into projects that disable them", TestImplicitUsingsStayOutOfDisabledProjectsAsync, failures);
        await RunAsync("implicit usings reach projects that inherit them from Directory.Build.props", TestImplicitUsingsInheritFromBuildPropsAsync, failures);
        await RunAsync("an explicit ImplicitUsings setting overrides the inherited one", TestImplicitUsingsExplicitSettingOverridesBuildPropsAsync, failures);
        await RunAsync("accessor callers are named after their property", TestAccessorCallersNameTheirMemberAsync, failures);
        await RunAsync("accessor references are named after their property", TestAccessorReferencesNameTheirMemberAsync, failures);
        await RunAsync("same-name calls bound to another method are reported as rejected", TestRejectedCallSitesAsync, failures);
        await RunAsync("a single overload candidate binds as a medium-confidence caller", TestCandidateCallsAsync, failures);
        await RunAsync("calls inside lambdas and local functions name the enclosing member", TestEnclosingMemberCallersAsync, failures);

        if (failures.Count == 0)
        {
            Console.WriteLine("All C# semantic worker integration tests passed.");
            return 0;
        }

        foreach (var failure in failures)
        {
            Console.Error.WriteLine(failure);
        }

        return 1;
    }

    private static async Task RunAsync(
        string name,
        Func<Task> test,
        ICollection<string> failures)
    {
        try
        {
            await test();
            Console.WriteLine($"PASS {name}");
        }
        catch (Exception exception)
        {
            failures.Add($"FAIL {name}: {exception.Message}");
        }
    }

    private static async Task TestImplementationsAsync()
    {
        using var repository = new TemporaryRepository();
        repository.Write("Contracts/IThing.cs", """
            namespace Sample.Contracts;

            public interface IThing
            {
                void Run();
            }
            """);
        repository.Write("Production/ProductionThing.cs", """
            using Sample.Contracts;

            namespace Sample.Production;

            public sealed class ProductionThing : IThing
            {
                public void Run() { }
            }
            """);
        repository.Write("Tests/FakeThing.cs", """
            using Sample.Contracts;

            namespace Sample.Tests;

            public sealed class FakeThing : IThing
            {
                public void Run() { }
            }
            """);

        var response = await RunWorkerAsync(new
        {
            protocol_version = "csharp-semantic.v1",
            repository_path = repository.Path,
            operation = "implementations",
            qualified_interface_name = "Sample.Contracts.IThing"
        });

        Assert(response.GetProperty("protocol_version").GetString() == "csharp-semantic.v1", "response should identify the JSONL protocol version");
        Assert(response.GetProperty("ok").GetBoolean(), "worker should accept a valid request");
        Assert(!response.GetProperty("partial_compilation").GetBoolean(), "complete fixture should compile");
        var implementations = response.GetProperty("implementations").EnumerateArray().ToArray();
        Assert(implementations.Length == 2, $"expected 2 implementations, got {implementations.Length}");

        var names = implementations
            .Select(item => item.GetProperty("qualified_name").GetString())
            .Where(name => name is not null)
            .ToHashSet(StringComparer.Ordinal);
        Assert(names.SetEquals(["Sample.Production.ProductionThing", "Sample.Tests.FakeThing"]), "implementation names should be compiler-qualified");

        foreach (var implementation in implementations)
        {
            var relativePath = implementation.GetProperty("relative_path").GetString();
            Assert(relativePath is not null && !Path.IsPathRooted(relativePath), "paths must be repository-relative");
            Assert(relativePath!.Contains('/', StringComparison.Ordinal), "paths should use slash separators");
            var span = implementation.GetProperty("span");
            Assert(span.GetProperty("start_line").GetInt32() > 0, "spans must be 1-based");
            Assert(span.GetProperty("end_line").GetInt32() >= span.GetProperty("start_line").GetInt32(), "spans should be ordered");
        }
    }

    private static async Task TestPartialCompilationAsync()
    {
        using var repository = new TemporaryRepository();
        repository.Write("Contracts/IThing.cs", """
            namespace Sample;

            public interface IThing
            {
                void Run();
            }
            """);
        repository.Write("Broken/ProductionThing.cs", """
            namespace Sample;

            public sealed class ProductionThing : IThing, IMissingDependency
            {
                public void Run() { }
            }
            """);

        var response = await RunWorkerAsync(new
        {
            protocol_version = "csharp-semantic.v1",
            repository_path = repository.Path,
            operation = "implementations",
            qualified_interface_name = "Sample.IThing"
        });

        Assert(response.GetProperty("protocol_version").GetString() == "csharp-semantic.v1", "response should identify the JSONL protocol version");
        Assert(response.GetProperty("ok").GetBoolean(), "partial source should produce a structured result");
        Assert(response.GetProperty("partial_compilation").GetBoolean(), "missing reference should mark partial compilation");
        Assert(response.GetProperty("diagnostics").GetArrayLength() > 0, "partial compilation should include diagnostics");
        var implementations = response.GetProperty("implementations").EnumerateArray().ToArray();
        Assert(implementations.Any(item => item.GetProperty("qualified_name").GetString() == "Sample.ProductionThing"), "resolvable implementation should remain visible");
    }

    private static async Task TestImplementationByteBudgetAsync()
    {
        using var repository = new TemporaryRepository();
        repository.Write("Contracts/IThing.cs", """
            namespace Sample.Contracts;
            public interface IThing { }
            """);
        var longImplementationName = "Implementation" + new string('X', 900);
        repository.Write("Production/LongImplementation.cs", $$"""
            using Sample.Contracts;
            namespace Sample.Production;
            public sealed class {{longImplementationName}} : IThing { }
            """);

        var response = await RunWorkerAsync(new
        {
            protocol_version = "csharp-semantic.v1",
            repository_path = repository.Path,
            operation = "implementations",
            qualified_interface_name = "Sample.Contracts.IThing",
            max_results = 10,
            max_output_bytes = 1024
        });

        Assert(response.GetProperty("ok").GetBoolean(), "a byte-bounded implementation request should remain structured");
        Assert(response.GetProperty("implementations").GetArrayLength() == 0, "an implementation fact that cannot fit must be omitted");
        Assert(response.GetProperty("truncated").GetBoolean(), "byte-bounded implementation results should report truncation");
        Assert(response.GetProperty("diagnostics").EnumerateArray().Any(item => item.GetProperty("id").GetString() == "WORKER_MAX_OUTPUT_BYTES"), "byte truncation should include a diagnostic");
        Assert(Encoding.UTF8.GetByteCount(response.GetRawText()) <= 1024, "serialized implementation response must fit max_output_bytes");
    }

    private static async Task TestCallersAsync()
    {
        using var repository = new TemporaryRepository();
        repository.Write("Services/UpdateOrchestrator.cs", """
            using System.Threading.Tasks;

            namespace Sample.Services;

            public sealed class UpdateOrchestrator
            {
                public Task StageAsync() => Task.CompletedTask;
            }
            """);
        repository.Write("Jobs/UpdateJob.cs", """
            using System.Threading.Tasks;
            using Sample.Services;

            namespace Sample.Jobs;

            public sealed class UpdateJob
            {
                public async Task RunAsync()
                {
                    var orchestrator = CreateOrchestrator();
                    await orchestrator.StageAsync();
                }

                private static UpdateOrchestrator CreateOrchestrator() => new();
            }
            """);

        var response = await RunWorkerAsync(new
        {
            protocol_version = "csharp-semantic.v1",
            repository_path = repository.Path,
            operation = "callers",
            qualified_target_name = "Sample.Services.UpdateOrchestrator.StageAsync",
            max_results = 10
        });

        Assert(response.GetProperty("protocol_version").GetString() == "csharp-semantic.v1", "response should identify the JSONL protocol version");
        Assert(response.GetProperty("ok").GetBoolean(), "worker should accept a valid callers request");
        Assert(!response.GetProperty("partial_compilation").GetBoolean(), "complete caller fixture should compile");
        Assert(!response.GetProperty("truncated").GetBoolean(), "caller result should not be truncated");

        var callers = response.GetProperty("callers").EnumerateArray().ToArray();
        Assert(callers.Length == 1, $"expected 1 caller, got {callers.Length}");
        var caller = callers[0];
        Assert(caller.GetProperty("caller_qualified_name").GetString() == "Sample.Jobs.UpdateJob.RunAsync", "caller should be compiler-qualified");
        Assert(caller.GetProperty("target_qualified_name").GetString() == "Sample.Services.UpdateOrchestrator.StageAsync", "target should be compiler-qualified");
        Assert(caller.GetProperty("caller_relative_path").GetString() == "Jobs/UpdateJob.cs", "caller path should be repository-relative");
        Assert(caller.GetProperty("call_site_relative_path").GetString() == "Jobs/UpdateJob.cs", "call-site path should be repository-relative");
        var callerSpan = caller.GetProperty("caller_span");
        Assert(callerSpan.GetProperty("start_line").GetInt32() == 8, "caller declaration should start on the method line");
        Assert(callerSpan.GetProperty("start_column").GetInt32() == 5, $"caller declaration should start at public (actual {callerSpan.GetProperty("start_column").GetInt32()})");
        Assert(callerSpan.GetProperty("end_line").GetInt32() == 12, $"caller declaration should end at the method body (actual {callerSpan.GetProperty("end_line").GetInt32()})");
        Assert(callerSpan.GetProperty("end_column").GetInt32() == 6, $"caller declaration span should include the closing brace (actual {callerSpan.GetProperty("end_column").GetInt32()})");
        var callSiteSpan = caller.GetProperty("call_site_span");
        Assert(callSiteSpan.GetProperty("start_line").GetInt32() == 11, "call-site span should start on the invocation line");
        Assert(callSiteSpan.GetProperty("start_column").GetInt32() == 15, "call-site span should start at orchestrator");
        Assert(callSiteSpan.GetProperty("end_line").GetInt32() == 11, "call-site span should end on the invocation line");
        Assert(callSiteSpan.GetProperty("end_column").GetInt32() == 40, "call-site span should include the invocation parentheses");
        Assert(caller.GetProperty("resolution_kind").GetString() == "compiler_resolved", "caller resolution should be compiler-resolved");
        Assert(caller.GetProperty("confidence").GetString() == "high", "compiler caller confidence should be high");
    }

    private static async Task TestCallerTruncationAsync()
    {
        using var repository = new TemporaryRepository();
        repository.Write("Services/UpdateOrchestrator.cs", """
            using System.Threading.Tasks;

            namespace Sample.Services;

            public sealed class UpdateOrchestrator
            {
                public Task StageAsync() => Task.CompletedTask;
            }
            """);
        repository.Write("Jobs/FirstJob.cs", """
            using System.Threading.Tasks;
            using Sample.Services;

            namespace Sample.Jobs;

            public sealed class FirstJob
            {
                public async Task RunAsync() => await new UpdateOrchestrator().StageAsync();
            }
            """);
        repository.Write("Jobs/SecondJob.cs", """
            using System.Threading.Tasks;
            using Sample.Services;

            namespace Sample.Jobs;

            public sealed class SecondJob
            {
                public async Task RunAsync() => await new UpdateOrchestrator().StageAsync();
            }
            """);

        var response = await RunWorkerAsync(new
        {
            protocol_version = "csharp-semantic.v1",
            repository_path = repository.Path,
            operation = "callers",
            qualified_target_name = "Sample.Services.UpdateOrchestrator.StageAsync",
            max_results = 1
        });

        Assert(response.GetProperty("ok").GetBoolean(), "worker should accept a bounded callers request");
        Assert(response.GetProperty("callers").GetArrayLength() == 1, "max_results should cap caller results");
        Assert(response.GetProperty("truncated").GetBoolean(), "bounded caller results should report truncation");
        Assert(response.GetProperty("diagnostics").EnumerateArray().Any(item => item.GetProperty("id").GetString() == "WORKER_MAX_RESULTS"), "truncation should include a diagnostic");
    }

    private static async Task TestReferencesAsync()
    {
        using var repository = new TemporaryRepository();
        repository.Write("ViewModels/TrackBrowserViewModel.cs", """
            namespace Sample.ViewModels;

            public sealed class TrackBrowserViewModel { }
            """);
        repository.Write("Views/TrackBrowser.cs", """
            using Sample.ViewModels;

            namespace Sample.Views;

            public sealed class TrackBrowser
            {
                public TrackBrowser(TrackBrowserViewModel viewModel) { }
            }
            """);
        repository.Write("Views/BrowserShellPrewarmer.cs", """
            using Sample.ViewModels;

            namespace Sample.Views;

            public sealed class BrowserShellPrewarmer
            {
                public TrackBrowser Prepare()
                {
                    var viewModel = new TrackBrowserViewModel();
                    return new TrackBrowser(viewModel);
                }
            }
            """);
        repository.Write("Tests/TrackBrowserReferenceTests.cs", """
            using Sample.ViewModels;

            namespace Sample.Tests;

            public sealed class TrackBrowserReferenceTests
            {
                public void Creates() { _ = new TrackBrowserViewModel(); }
            }
            """);

        var response = await RunWorkerAsync(new
        {
            protocol_version = "csharp-semantic.v1",
            repository_path = repository.Path,
            operation = "references",
            qualified_target_name = "Sample.ViewModels.TrackBrowserViewModel",
            max_results = 10
        });

        Assert(response.GetProperty("ok").GetBoolean(), "worker should accept a valid references request");
        Assert(!response.GetProperty("partial_compilation").GetBoolean(), "complete reference fixture should compile");
        var references = response.GetProperty("references").EnumerateArray().ToArray();
        Assert(references.Any(item =>
            item.GetProperty("reference_kind").GetString() == "constructs"
            && item.GetProperty("source_qualified_name").GetString() == "Sample.Views.BrowserShellPrewarmer.Prepare"
            && item.GetProperty("reference_relative_path").GetString() == "Views/BrowserShellPrewarmer.cs"),
            "object creation should produce a compiler-resolved construction fact");
        Assert(references.Any(item =>
            item.GetProperty("reference_kind").GetString() == "references"
            && item.GetProperty("source_qualified_name").GetString() == "Sample.Views.TrackBrowser..ctor"
            && item.GetProperty("reference_relative_path").GetString() == "Views/TrackBrowser.cs"),
            $"constructor parameter type should produce a compiler-resolved reference fact: {JsonSerializer.Serialize(references, JsonOptions)}");
        Assert(references.All(item =>
            item.GetProperty("target_qualified_name").GetString() == "Sample.ViewModels.TrackBrowserViewModel"
            && item.GetProperty("resolution_kind").GetString() == "compiler_resolved"
            && item.GetProperty("confidence").GetString() == "high"),
            "every reference must preserve compiler identity and confidence");

        var rankedResponse = await RunWorkerAsync(new
        {
            protocol_version = "csharp-semantic.v1",
            repository_path = repository.Path,
            operation = "references",
            qualified_target_name = "Sample.ViewModels.TrackBrowserViewModel",
            max_results = 1
        });
        var ranked = rankedResponse.GetProperty("references").EnumerateArray().ToArray();
        Assert(ranked.Length == 1
            && ranked[0].GetProperty("reference_kind").GetString() == "constructs"
            && ranked[0].GetProperty("source_qualified_name").GetString() == "Sample.Views.BrowserShellPrewarmer.Prepare",
            $"reference ranking must prefer production construction over test-only references: {JsonSerializer.Serialize(ranked, JsonOptions)}");
    }

    private static async Task TestCallerOverloadAmbiguityAsync()
    {
        using var repository = new TemporaryRepository();
        repository.Write("Services/OverloadedService.cs", """
            namespace Sample.Services;

            public sealed class OverloadedService
            {
                public void Run(int value) { }
                public void Run(string value) { }
            }
            """);
        repository.Write("Jobs/OverloadJob.cs", """
            using Sample.Services;

            namespace Sample.Jobs;

            public sealed class OverloadJob
            {
                public void Execute() => new OverloadedService().Run(42);
            }
            """);

        var response = await RunWorkerAsync(new
        {
            protocol_version = "csharp-semantic.v1",
            repository_path = repository.Path,
            operation = "callers",
            qualified_target_name = "Sample.Services.OverloadedService.Run",
            max_results = 10
        });

        Assert(response.GetProperty("ok").GetBoolean(), "ambiguous targets should return a structured result");
        Assert(response.GetProperty("partial_compilation").GetBoolean(), "ambiguous overload identity should mark the result partial");
        Assert(response.GetProperty("callers").GetArrayLength() == 0, "an unsuffixed overload query must not merge callers");
        Assert(response.GetProperty("diagnostics").EnumerateArray().Any(item => item.GetProperty("id").GetString() == "WORKER_TARGET_AMBIGUOUS"), "overload ambiguity should include a diagnostic");
    }

    private static async Task TestCallerByteBudgetAsync()
    {
        using var repository = new TemporaryRepository();
        repository.Write("Services/Target.cs", """
            namespace Sample.Services;
            public sealed class Target { public void Execute() { } }
            """);
        var longCallerName = "Caller" + new string('X', 900);
        repository.Write("Jobs/LongCaller.cs", $$"""
            using Sample.Services;
            namespace Sample.Jobs;
            public sealed class {{longCallerName}}
            {
                public void Run() => new Target().Execute();
            }
            """);

        var response = await RunWorkerAsync(new
        {
            protocol_version = "csharp-semantic.v1",
            repository_path = repository.Path,
            operation = "callers",
            qualified_target_name = "Sample.Services.Target.Execute",
            max_results = 10,
            max_output_bytes = 1024
        });

        Assert(response.GetProperty("ok").GetBoolean(), "a byte-bounded caller request should remain structured");
        Assert(response.GetProperty("callers").GetArrayLength() == 0, "a fact that cannot fit must be omitted");
        Assert(response.GetProperty("truncated").GetBoolean(), "byte-bounded caller results should report truncation");
        Assert(response.GetProperty("diagnostics").EnumerateArray().Any(item => item.GetProperty("id").GetString() == "WORKER_MAX_OUTPUT_BYTES"), "byte truncation should include a diagnostic");
        Assert(Encoding.UTF8.GetByteCount(response.GetRawText()) <= 1024, "serialized response must fit max_output_bytes");
    }

    private static async Task TestMissingCallerByteBudgetAsync()
    {
        using var repository = new TemporaryRepository();
        var brokenMembers = string.Join(
            Environment.NewLine,
            Enumerable.Range(0, 40).Select(index =>
                $"public MissingDependency{index}{new string('X', 80)} Field{index} {{ get; }}"));
        repository.Write("Broken.cs", $$"""
            namespace Sample;
            public sealed class Broken
            {
            {{brokenMembers}}
            }
            """);

        var response = await RunWorkerAsync(new
        {
            protocol_version = "csharp-semantic.v1",
            repository_path = repository.Path,
            operation = "callers",
            qualified_target_name = "Sample.Missing.Execute",
            max_results = 10,
            max_output_bytes = 1024
        });

        Assert(response.GetProperty("ok").GetBoolean(), "a missing target should remain a structured partial result");
        Assert(response.GetProperty("partial_compilation").GetBoolean(), "a missing target should be partial");
        Assert(response.GetProperty("truncated").GetBoolean(), "oversized partial diagnostics should report truncation");
        Assert(response.GetProperty("diagnostics").EnumerateArray().Any(item => item.GetProperty("id").GetString() == "WORKER_MAX_OUTPUT_BYTES"), "partial response byte truncation should include a diagnostic");
        Assert(Encoding.UTF8.GetByteCount(response.GetRawText()) <= 1024, "serialized partial response must fit max_output_bytes");
    }

    private static async Task TestLargeCallerBudgetAsync()
    {
        using var repository = new TemporaryRepository();
        var source = new StringBuilder("namespace Sample; public sealed class Target { public void Execute() { } }");
        for (var index = 0; index < 256; index++)
        {
            source.Append($" public sealed class Caller{index}{new string('X', 80)} {{ public void Run() => new Target().Execute(); }}");
        }
        repository.Write("ManyCallers.cs", source.ToString());

        var stopwatch = Stopwatch.StartNew();
        var response = await RunWorkerAsync(new
        {
            protocol_version = "csharp-semantic.v1",
            repository_path = repository.Path,
            operation = "callers",
            qualified_target_name = "Sample.Target.Execute",
            max_results = 1000,
            max_output_bytes = 4096,
            timeout_ms = 30000
        });
        stopwatch.Stop();

        var returned = response.GetProperty("callers").GetArrayLength();
        Assert(response.GetProperty("ok").GetBoolean(), "large bounded caller sets should remain structured");
        Assert(returned > 0 && returned < 256, $"expected a nonempty bounded prefix, got {returned}");
        Assert(response.GetProperty("truncated").GetBoolean(), "large caller sets should report byte truncation");
        Assert(response.GetProperty("diagnostics").EnumerateArray().Any(item => item.GetProperty("id").GetString() == "WORKER_MAX_OUTPUT_BYTES"), "large caller truncation should include a diagnostic");
        Assert(Encoding.UTF8.GetByteCount(response.GetRawText()) <= 4096, "large caller response must fit max_output_bytes");
        Assert(stopwatch.Elapsed < TimeSpan.FromSeconds(30), $"bounded caller response exceeded the worker deadline ({stopwatch.Elapsed})");
    }

    // Captured from the worker before include_dispatch existed (T060 pre-implementation run).
    private static async Task TestAccessorReferencesNameTheirMemberAsync()
    {
        using var repository = new TemporaryRepository();
        repository.Write("App/Order.cs", """
            namespace Sample;

            public sealed class Target
            {
            }

            public sealed class Order
            {
                public Target Total
                {
                    get => new Target();
                }
            }
            """);

        var response = await RunWorkerAsync(new
        {
            protocol_version = "csharp-semantic.v1",
            repository_path = repository.Path,
            operation = "references",
            qualified_target_name = "Sample.Target",
            max_results = 50
        });
        var references = response.GetProperty("references").EnumerateArray()
            .Where(item => item.GetProperty("source_qualified_name").GetString() == "Sample.Order.Total")
            .ToArray();
        Assert(references.Length == 1, $"a reference inside a getter should be named after its property (found {references.Length} under Sample.Order.Total)");
        var startLine = references[0].GetProperty("source_span").GetProperty("start_line").GetInt32();
        Assert(startLine == 9, $"a getter reference should span its property declaration, which starts on line 9 (actual {startLine})");
    }

    private static async Task TestBatchedCallersAnswerEachTargetAloneAsync()
    {
        using var repository = new TemporaryRepository();
        repository.Write(
            "Batch.cs",
            "namespace Sample; public sealed class Target { public void Execute() { } } public sealed class First { public void Run() => new Target().Execute(); } public sealed class Second { public void Run() => new Target().Execute(); }");

        var response = await RunWorkerAsync(new
        {
            protocol_version = "csharp-semantic.v1",
            repository_path = repository.Path,
            operation = "callers",
            qualified_target_names = new[] { "Sample.Missing.Name", "Sample.Target.Execute" },
            max_results = 50,
            max_output_bytes = 4096,
            timeout_ms = 30000
        });

        var targets = response.GetProperty("targets").EnumerateArray().ToArray();
        Assert(response.GetProperty("ok").GetBoolean(), "a batch answers structurally");
        Assert(response.GetProperty("callers").GetArrayLength() == 0, "a batch envelope carries no callers of its own");
        Assert(targets.Length == 2, $"a batch answers every requested name, got {targets.Length}");
        Assert(targets[0].GetProperty("qualified_target_name").GetString() == "Sample.Missing.Name", "targets keep request order");
        Assert(targets[0].GetProperty("callers").GetArrayLength() == 0, "a missing name has no callers");
        Assert(targets[0].GetProperty("diagnostics").EnumerateArray().Any(item => item.GetProperty("id").GetString() == "WORKER_TARGET_NOT_FOUND"), "a missing name is reported on its own target");
        Assert(targets[1].GetProperty("callers").GetArrayLength() == 2, "a later target keeps its own callers");
        Assert(!targets[1].GetProperty("diagnostics").EnumerateArray().Any(item => item.GetProperty("id").GetString() == "WORKER_TARGET_NOT_FOUND"), "a missing name's diagnostic must not reach the next target");
    }

    private static async Task TestBatchedCallersBoundEachTargetSeparatelyAsync()
    {
        using var repository = new TemporaryRepository();
        var source = new StringBuilder("namespace Sample; public sealed class Target { public void Execute() { } } public sealed class Small { public void Run() { } }");
        for (var index = 0; index < 256; index++)
        {
            source.Append($" public sealed class Caller{index}{new string('X', 80)} {{ public void Run() => new Target().Execute(); }}");
        }

        source.Append(" public sealed class Lone { public void Go() => new Small().Run(); }");
        repository.Write("Batch.cs", source.ToString());

        var response = await RunWorkerAsync(new
        {
            protocol_version = "csharp-semantic.v1",
            repository_path = repository.Path,
            operation = "callers",
            qualified_target_names = new[] { "Sample.Target.Execute", "Sample.Small.Run" },
            max_results = 1000,
            max_output_bytes = 4096,
            timeout_ms = 30000
        });

        var targets = response.GetProperty("targets").EnumerateArray().ToArray();
        Assert(targets.Length == 2, $"a batch answers every requested name, got {targets.Length}");
        Assert(targets[0].GetProperty("truncated").GetBoolean(), "the large target is bounded by max_output_bytes");
        Assert(Encoding.UTF8.GetByteCount(targets[0].GetRawText()) <= 4096, "each target fits max_output_bytes on its own");
        Assert(targets[1].GetProperty("callers").GetArrayLength() == 1 && !targets[1].GetProperty("truncated").GetBoolean(), "a large sibling must not spend the small target's budget");
    }

    private const string NoDispatchGolden = """{"protocol_version":"csharp-semantic.v1","ok":true,"operation":"callers","qualified_target_name":"Sample.Report.Build","implementations":[],"callers":[{"caller_qualified_name":"Sample.DirectUser.Run","target_qualified_name":"Sample.Report.Build","caller_relative_path":"Sample/DirectUser.cs","caller_span":{"start_line":5,"start_column":5,"end_line":5,"end_column":49},"call_site_relative_path":"Sample/DirectUser.cs","call_site_span":{"start_line":5,"start_column":28,"end_line":5,"end_column":48},"resolution_kind":"compiler_resolved","confidence":"high"}],"references":[],"diagnostics":[],"partial_compilation":false,"truncated":false,"files_seen":3,"files_compiled":3,"source_bytes":450}""";

    private static async Task TestDispatchInterfaceCallersAsync()
    {
        var response = await RunDispatchCallersAsync("Sample.Report.Build");
        Assert(response.GetProperty("ok").GetBoolean(), "worker should accept a dispatch callers request");

        var controller = FindCaller(response, "Sample.Controller.Execute");
        Assert(controller.GetProperty("dispatch_via").GetString() == "Sample.IReport.Build", "dispatch should name the implemented interface member");
        Assert(controller.GetProperty("target_qualified_name").GetString() == "Sample.Report.Build", "dispatch caller should keep the requested target");
        Assert(controller.GetProperty("call_site_relative_path").GetString() == "Controller.cs", "dispatch call site should be repository-relative");
        Assert(!FindCaller(response, "Sample.DirectUser.Run").TryGetProperty("dispatch_via", out _), "direct caller should not carry dispatch_via");
    }

    private static async Task TestDispatchExplicitImplementationCallersAsync()
    {
        var response = await RunDispatchCallersAsync("Sample.ExplicitReport.Sample.IReport.Build");
        Assert(response.GetProperty("ok").GetBoolean(), "worker should accept an explicit implementation target");

        Assert(FindCaller(response, "Sample.Controller.Execute").GetProperty("dispatch_via").GetString() == "Sample.IReport.Build", "explicit implementation should map to the interface member");
        Assert(!CallerNames(response).Contains("Sample.DirectUser.Run"), "a caller of another implementation must not be attributed to the explicit implementation");
    }

    private static async Task TestDispatchOverrideCallersAsync()
    {
        var response = await RunDispatchCallersAsync("Sample.Circle.Describe");
        Assert(FindCaller(response, "Sample.ShapeReporter.Report").GetProperty("dispatch_via").GetString() == "Sample.Shape.Describe", "override dispatch should name the overridden base member");
        Assert(!FindCaller(response, "Sample.DirectShapeUser.Direct").TryGetProperty("dispatch_via", out _), "a direct concrete call should stay direct");

        var abstractResponse = await RunDispatchCallersAsync("Sample.FirstStep.Run");
        Assert(FindCaller(abstractResponse, "Sample.StepRunner.Go").GetProperty("dispatch_via").GetString() == "Sample.Step.Run", "abstract override dispatch should name the abstract base member");
    }

    private static async Task TestDispatchExcludesUnrelatedMembersAsync()
    {
        var printers = await RunDispatchCallersAsync("Sample.IntPrinter.Print");
        Assert(CallerNames(printers).SequenceEqual(new[] { "Sample.PrintCaller.RunInts" }), $"only the int overload's interface caller should match (actual {string.Join(", ", CallerNames(printers))})");

        var strings = await RunDispatchCallersAsync("Sample.StringPrinter.Print");
        Assert(CallerNames(strings).SequenceEqual(new[] { "Sample.PrintCaller.RunStrings" }), $"only the string overload's interface caller should match (actual {string.Join(", ", CallerNames(strings))})");

        var report = await RunDispatchCallersAsync("Sample.Report.Build");
        Assert(CallerNames(report).SequenceEqual(new[] { "Sample.DirectUser.Run", "Sample.Mixed.Both", "Sample.Controller.Execute" }), $"same-named members must not be attributed to Report.Build (actual {string.Join(", ", CallerNames(report))})");
    }

    private static async Task TestDispatchExcludesOtherGenericInstantiationAsync()
    {
        var response = await RunDispatchCallersAsync("Sample.Handler.Handle");
        Assert(CallerNames(response).SequenceEqual(new[] { "Sample.Dispatcher.Dispatch" }), $"only the IHandler<Request> caller should match (actual {string.Join(", ", CallerNames(response))})");

        Assert(FindCaller(response, "Sample.Dispatcher.Dispatch").GetProperty("dispatch_via").GetString() == "Sample.IHandler<T>.Handle", "a constructed generic member should report its open definition");
    }

    private static async Task TestDispatchDoesNotRepeatDirectCallersAsync()
    {
        var response = await RunDispatchCallersAsync("Sample.Report.Build");
        var mixed = response.GetProperty("callers").EnumerateArray()
            .Where(caller => caller.GetProperty("caller_qualified_name").GetString() == "Sample.Mixed.Both")
            .ToArray();
        Assert(mixed.Length == 1, $"a caller that is also direct must appear once (actual {mixed.Length})");
        Assert(!mixed[0].TryGetProperty("dispatch_via", out _), "the single entry must be the direct caller");
    }

    private static async Task TestDispatchOverloadsAreNotCollapsedAsync()
    {
        using var repository = new TemporaryRepository();
        repository.Write("App/Svc.cs", """
            namespace Sample;

            public interface IReport
            {
                void Build(int value);
            }

            public sealed class Report : IReport
            {
                public void Build(int value) { }
            }

            public sealed class Svc
            {
                private readonly Report direct = new();
                private readonly IReport report = new Report();

                public void Run(string text) => direct.Build(text.Length);
                public void Run(int value) => report.Build(value);
            }
            """);
        var response = await RunWorkerAsync(new
        {
            protocol_version = "csharp-semantic.v1",
            repository_path = repository.Path,
            operation = "callers",
            qualified_target_name = "Sample.Report.Build",
            include_dispatch = true,
            max_results = 50
        });
        var runs = response.GetProperty("callers").EnumerateArray()
            .Where(caller => caller.GetProperty("caller_qualified_name").GetString() == "Sample.Svc.Run")
            .ToArray();
        Assert(runs.Length == 2, $"both Run overloads must be reported (actual {runs.Length})");
        Assert(runs.Count(caller => caller.TryGetProperty("dispatch_via", out _)) == 1, "only the interface-call overload is a dispatch caller");
        Assert(runs.Select(caller => caller.GetProperty("caller_span").GetProperty("start_line").GetInt32()).Distinct().Count() == 2, "each overload keeps its own declaration span");
    }

    private static async Task TestDispatchCallersFollowDirectCallersAsync()
    {
        var limited = await RunDispatchCallersAsync("Sample.Report.Build", maxResults: 2);
        Assert(CallerNames(limited).SequenceEqual(new[] { "Sample.DirectUser.Run", "Sample.Mixed.Both" }), $"direct callers should fill the limit first (actual {string.Join(", ", CallerNames(limited))})");
        Assert(limited.GetProperty("truncated").GetBoolean(), "dispatch callers beyond the limit should be reported as truncated");

        var complete = await RunDispatchCallersAsync("Sample.Report.Build", maxResults: 3);
        Assert(CallerNames(complete).SequenceEqual(new[] { "Sample.DirectUser.Run", "Sample.Mixed.Both", "Sample.Controller.Execute" }), $"dispatch callers should follow direct callers (actual {string.Join(", ", CallerNames(complete))})");
        Assert(!complete.GetProperty("truncated").GetBoolean(), "a complete dispatch result should not be truncated");
    }

    private static async Task TestDispatchLeavesInterfaceTargetsDirectAsync()
    {
        var response = await RunDispatchCallersAsync("Sample.IReport.Build");
        Assert(!FindCaller(response, "Sample.Controller.Execute").TryGetProperty("dispatch_via", out _), "a direct call to the interface member should stay direct");
        Assert(!CallerNames(response).Contains("Sample.DirectUser.Run"), "a caller of a concrete implementation is not a caller of the interface member");
    }

    private static async Task TestCallersWithoutDispatchIsUnchangedAsync()
    {
        using var repository = new TemporaryRepository();
        repository.Write("Sample/Report.cs", """
            namespace Sample;

            public interface IReport
            {
                string Build();
            }

            public sealed class Report : IReport
            {
                public string Build() => "report";
            }
            """);
        repository.Write("Sample/Controller.cs", """
            namespace Sample;

            public sealed class Controller
            {
                private readonly IReport _report;

                public Controller(IReport report) => _report = report;

                public string Execute() => _report.Build();
            }
            """);
        repository.Write("Sample/DirectUser.cs", """
            namespace Sample;

            public sealed class DirectUser
            {
                public string Run() => new Report().Build();
            }
            """);

        var omitted = await RunWorkerAsync(new
        {
            protocol_version = "csharp-semantic.v1",
            repository_path = repository.Path,
            operation = "callers",
            qualified_target_name = "Sample.Report.Build",
            max_results = 50
        });
        var explicitlyOff = await RunWorkerAsync(new
        {
            protocol_version = "csharp-semantic.v1",
            repository_path = repository.Path,
            operation = "callers",
            qualified_target_name = "Sample.Report.Build",
            include_dispatch = false,
            max_results = 50
        });

        var raw = omitted.GetRawText();
        Assert(raw == NoDispatchGolden, $"callers without include_dispatch must stay byte-identical to the pre-dispatch worker output (actual: {raw})");
        Assert(explicitlyOff.GetRawText() == raw, "include_dispatch=false must produce the same bytes as omitting the flag");
    }

    private static void WriteImplicitUsingsRepository(TemporaryRepository repository)
    {
        repository.Write("App/App.csproj", """
            <Project Sdk="Microsoft.NET.Sdk">
              <PropertyGroup>
                <TargetFramework>net10.0</TargetFramework>
                <ImplicitUsings>enable</ImplicitUsings>
              </PropertyGroup>
            </Project>
            """);
        repository.Write("App/Store.cs", """
            using System.Threading;
            using System.Threading.Tasks;

            namespace Sample;

            public interface IStore
            {
                Task SaveAsync(string value, CancellationToken cancellationToken);
                Task<string> ReadAsync(CancellationToken cancellationToken);
            }

            public sealed class Store : IStore
            {
                public Task SaveAsync(string value, CancellationToken cancellationToken) => Task.CompletedTask;
                public Task<string> ReadAsync(CancellationToken cancellationToken) => Task.FromResult("value");
            }
            """);
        repository.Write("App/Coordinator.cs", """
            namespace Sample;

            public sealed class Coordinator(IStore store)
            {
                public Task RunAsync(CancellationToken cancellationToken) => store.SaveAsync("value", cancellationToken);
            }
            """);
        repository.Write("App/Stager.cs", """
            namespace Sample;

            public sealed class Stager
            {
                public async Task<int> CopyAsync(Stream input, CancellationToken cancellationToken)
                {
                    var buffer = new byte[16];
                    return await input.ReadAsync(buffer.AsMemory(0, buffer.Length), cancellationToken);
                }
            }
            """);
    }

    private static async Task TestImplicitUsingsBindCallersAsync()
    {
        using var repository = new TemporaryRepository();
        WriteImplicitUsingsRepository(repository);

        object Request(bool implicitUsings) => new
        {
            protocol_version = "csharp-semantic.v1",
            repository_path = repository.Path,
            operation = "callers",
            qualified_target_name = "Sample.Store.SaveAsync",
            include_dispatch = true,
            implicit_usings = implicitUsings,
            max_results = 50
        };

        var without = await RunWorkerAsync(Request(false));
        Assert(!CallerNames(without).Contains("Sample.Coordinator.RunAsync"), "without implicit usings CancellationToken is unbound, so the call cannot resolve");
        Assert(without.GetProperty("partial_compilation").GetBoolean(), "the unbound call should be reported as partial compilation");

        var with = await RunWorkerAsync(Request(true));
        Assert(FindCaller(with, "Sample.Coordinator.RunAsync").GetProperty("dispatch_via").GetString() == "Sample.IStore.SaveAsync", "implicit usings should let the interface call bind and map to the target");
        Assert(!with.GetProperty("partial_compilation").GetBoolean(), $"the implicit-usings compilation should be complete: {with.GetRawText()}");
    }

    private static async Task TestImplicitUsingsStayOutOfDisabledProjectsAsync()
    {
        using var repository = new TemporaryRepository();
        WriteImplicitUsingsRepository(repository);
        repository.Write("Legacy/Legacy.csproj", """
            <Project Sdk="Microsoft.NET.Sdk">
              <PropertyGroup>
                <TargetFramework>net10.0</TargetFramework>
              </PropertyGroup>
            </Project>
            """);
        repository.Write("Legacy/LegacyCaller.cs", """
            namespace Sample;

            public sealed class LegacyCaller
            {
                public Task RunAsync(Store store, CancellationToken cancellationToken) => store.SaveAsync("value", cancellationToken);
            }
            """);

        var response = await RunWorkerAsync(new
        {
            protocol_version = "csharp-semantic.v1",
            repository_path = repository.Path,
            operation = "callers",
            qualified_target_name = "Sample.Store.SaveAsync",
            include_dispatch = true,
            implicit_usings = true,
            max_results = 50
        });
        Assert(!CallerNames(response).Contains("Sample.LegacyCaller.RunAsync"), "a project without ImplicitUsings must not bind its calls through another project's implicit usings");
        Assert(response.GetProperty("partial_compilation").GetBoolean(), "the unbound Legacy call should be reported as partial compilation");
    }

    private static async Task TestImplicitUsingsInheritFromBuildPropsAsync()
    {
        using var repository = new TemporaryRepository();
        WriteImplicitUsingsRepository(repository);
        repository.Write("App/App.csproj", """
            <Project Sdk="Microsoft.NET.Sdk">
              <PropertyGroup>
                <TargetFramework>net10.0</TargetFramework>
              </PropertyGroup>
            </Project>
            """);
        repository.Write("Directory.Build.props", """
            <Project>
              <PropertyGroup>
                <ImplicitUsings>enable</ImplicitUsings>
              </PropertyGroup>
            </Project>
            """);

        var response = await RunWorkerAsync(new
        {
            protocol_version = "csharp-semantic.v1",
            repository_path = repository.Path,
            operation = "callers",
            qualified_target_name = "Sample.Store.SaveAsync",
            include_dispatch = true,
            implicit_usings = true,
            max_results = 50
        });
        Assert(FindCaller(response, "Sample.Coordinator.RunAsync").GetProperty("dispatch_via").GetString() == "Sample.IStore.SaveAsync", "a project that inherits ImplicitUsings from Directory.Build.props should bind through the SDK usings");
        Assert(!response.GetProperty("partial_compilation").GetBoolean(), $"the inherited implicit-usings compilation should be complete: {response.GetRawText()}");
    }

    private static async Task TestImplicitUsingsExplicitSettingOverridesBuildPropsAsync()
    {
        using var repository = new TemporaryRepository();
        WriteImplicitUsingsRepository(repository);
        repository.Write("Directory.Build.props", """
            <Project>
              <PropertyGroup>
                <ImplicitUsings>enable</ImplicitUsings>
              </PropertyGroup>
            </Project>
            """);
        repository.Write("Legacy/Legacy.csproj", """
            <Project Sdk="Microsoft.NET.Sdk">
              <PropertyGroup>
                <TargetFramework>net10.0</TargetFramework>
                <ImplicitUsings>disable</ImplicitUsings>
              </PropertyGroup>
            </Project>
            """);
        repository.Write("Legacy/LegacyCaller.cs", """
            namespace Sample;

            public sealed class LegacyCaller
            {
                public Task RunAsync(Store store, CancellationToken cancellationToken) => store.SaveAsync("value", cancellationToken);
            }
            """);

        var response = await RunWorkerAsync(new
        {
            protocol_version = "csharp-semantic.v1",
            repository_path = repository.Path,
            operation = "callers",
            qualified_target_name = "Sample.Store.SaveAsync",
            include_dispatch = true,
            implicit_usings = true,
            max_results = 50
        });
        Assert(!CallerNames(response).Contains("Sample.LegacyCaller.RunAsync"), "an explicit ImplicitUsings disable must override the inherited enable");
    }

    private static async Task TestAccessorCallersNameTheirMemberAsync()
    {
        using var repository = new TemporaryRepository();
        repository.Write("App/Order.cs", """
            namespace Sample;

            public sealed class Calc
            {
                public static int Compute(int value) => value + 1;
            }

            public sealed class Order
            {
                public int Total
                {
                    get => Calc.Compute(1);
                }
            }
            """);

        var response = await RunWorkerAsync(new
        {
            protocol_version = "csharp-semantic.v1",
            repository_path = repository.Path,
            operation = "callers",
            qualified_target_name = "Sample.Calc.Compute",
            max_results = 50
        });
        var caller = FindCaller(response, "Sample.Order.Total");
        var startLine = caller.GetProperty("caller_span").GetProperty("start_line").GetInt32();
        Assert(startLine == 10, $"a getter caller should span its property declaration, which starts on line 10 (actual {startLine})");
    }

    private static async Task TestRejectedCallSitesAsync()
    {
        using var repository = new TemporaryRepository();
        WriteImplicitUsingsRepository(repository);

        object Request(bool report) => new
        {
            protocol_version = "csharp-semantic.v1",
            repository_path = repository.Path,
            operation = "callers",
            qualified_target_name = "Sample.Store.ReadAsync",
            implicit_usings = true,
            report_rejected_calls = report,
            max_results = 50
        };

        var unreported = await RunWorkerAsync(Request(false));
        Assert(!unreported.TryGetProperty("rejected_call_sites", out _), "rejected call sites are omitted unless requested");

        var reported = await RunWorkerAsync(Request(true));
        Assert(CallerNames(reported).Length == 0, "Stream.ReadAsync is not a caller of Store.ReadAsync");
        var sites = reported.GetProperty("rejected_call_sites").EnumerateArray().ToArray();
        Assert(sites.Length == 1, $"exactly the Stream.ReadAsync call should be rejected: {reported.GetRawText()}");
        Assert(sites[0].GetProperty("relative_path").GetString() == "App/Stager.cs", "rejected site path should be repository-relative");
        Assert(sites[0].GetProperty("span").GetProperty("start_line").GetInt32() == 8, "rejected site should carry the call line");
    }

    private static async Task TestCandidateCallsAsync()
    {
        using var repository = new TemporaryRepository();
        WriteImplicitUsingsRepository(repository);
        // ProjectPath stands in for a source-generated property the loose compilation cannot see.
        repository.Write("App/ViewModel.cs", """
            namespace Sample;

            public sealed class ViewModel(IStore store)
            {
                public Task SaveAsync() => store.SaveAsync(ProjectPath, CancellationToken.None);
            }
            """);

        object Request(bool candidates) => new
        {
            protocol_version = "csharp-semantic.v1",
            repository_path = repository.Path,
            operation = "callers",
            qualified_target_name = "Sample.Store.SaveAsync",
            include_dispatch = true,
            implicit_usings = true,
            candidate_calls = candidates,
            max_results = 50
        };

        var strict = await RunWorkerAsync(Request(false));
        Assert(!CallerNames(strict).Contains("Sample.ViewModel.SaveAsync"), "an unbound argument fails overload resolution without candidate calls");

        var lenient = await RunWorkerAsync(Request(true));
        var caller = FindCaller(lenient, "Sample.ViewModel.SaveAsync");
        Assert(caller.GetProperty("confidence").GetString() == "medium", "a candidate-bound call must be weaker than a bound call");
        Assert(caller.GetProperty("dispatch_via").GetString() == "Sample.IStore.SaveAsync", "the candidate still maps through the interface");
        Assert(FindCaller(lenient, "Sample.Coordinator.RunAsync").GetProperty("confidence").GetString() == "high", "bound calls keep high confidence");
        Assert(lenient.GetProperty("partial_compilation").GetBoolean(), "a candidate-bound call keeps the compilation partial");
    }

    private static async Task TestEnclosingMemberCallersAsync()
    {
        using var repository = new TemporaryRepository();
        WriteImplicitUsingsRepository(repository);
        repository.Write("App/Scheduler.cs", """
            namespace Sample;

            public sealed class Scheduler(Store store)
            {
                public Func<Task> Later() => () => store.SaveAsync("lambda", CancellationToken.None);

                public Task Nested()
                {
                    return Local();

                    Task Local() => store.SaveAsync("local", CancellationToken.None);
                }
            }
            """);

        object Request(bool enclosing) => new
        {
            protocol_version = "csharp-semantic.v1",
            repository_path = repository.Path,
            operation = "callers",
            qualified_target_name = "Sample.Store.SaveAsync",
            implicit_usings = true,
            enclosing_member_callers = enclosing,
            max_results = 50
        };

        var unnamed = CallerNames(await RunWorkerAsync(Request(false)));
        Assert(unnamed.Contains("Sample.Scheduler."), $"without the option a lambda caller has an empty name: {string.Join(", ", unnamed)}");

        var named = CallerNames(await RunWorkerAsync(Request(true)));
        Assert(named.Contains("Sample.Scheduler.Later"), $"a lambda call should name its enclosing method: {string.Join(", ", named)}");
        Assert(named.Contains("Sample.Scheduler.Nested"), $"a local-function call should name its enclosing method: {string.Join(", ", named)}");
        Assert(!named.Any(name => name.EndsWith('.')), "no caller may have an empty name");
    }

    private static Task<JsonElement> RunDispatchCallersAsync(string qualifiedTargetName, int maxResults = 50) => RunWorkerAsync(new
    {
        protocol_version = "csharp-semantic.v1",
        repository_path = DispatchFixtureRepository(),
        operation = "callers",
        qualified_target_name = qualifiedTargetName,
        include_dispatch = true,
        max_results = maxResults
    });

    private static string DispatchFixtureRepository()
    {
        for (var directory = new DirectoryInfo(AppContext.BaseDirectory); directory is not null; directory = directory.Parent)
        {
            var candidate = Path.Combine(directory.FullName, "crates", "retrieval-core", "testdata", "csharp-dispatch", "repo");
            if (Directory.Exists(candidate))
            {
                return candidate;
            }
        }

        throw new InvalidOperationException("csharp-dispatch fixture was not found above the test binary");
    }

    private static string[] CallerNames(JsonElement response) =>
        response.GetProperty("callers").EnumerateArray()
            .Select(caller => caller.GetProperty("caller_qualified_name").GetString()!)
            .ToArray();

    private static JsonElement FindCaller(JsonElement response, string callerQualifiedName)
    {
        foreach (var caller in response.GetProperty("callers").EnumerateArray())
        {
            if (caller.GetProperty("caller_qualified_name").GetString() == callerQualifiedName)
            {
                return caller;
            }
        }

        throw new InvalidOperationException($"caller {callerQualifiedName} was not returned");
    }

    private static async Task<JsonElement> RunWorkerAsync(object request)
    {
        var workerAssembly = typeof(Symbolgraph.CSharpSemantic.WorkerEngine).Assembly.Location;
        var startInfo = new ProcessStartInfo("dotnet")
        {
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            CreateNoWindow = true
        };
        startInfo.ArgumentList.Add(workerAssembly);

        using var process = Process.Start(startInfo) ?? throw new InvalidOperationException("could not start worker");
        await process.StandardInput.WriteLineAsync(JsonSerializer.Serialize(request, JsonOptions));
        await process.StandardInput.FlushAsync();
        process.StandardInput.Close();

        var output = await process.StandardOutput.ReadToEndAsync();
        var error = await process.StandardError.ReadToEndAsync();
        await process.WaitForExitAsync();
        Assert(process.ExitCode == 0, $"worker exited with {process.ExitCode}: {error}");

        using var document = JsonDocument.Parse(output);
        return document.RootElement.Clone();
    }

    private static void Assert(bool condition, string message)
    {
        if (!condition)
        {
            throw new InvalidOperationException(message);
        }
    }

    private sealed class TemporaryRepository : IDisposable
    {
        public TemporaryRepository()
        {
            Path = System.IO.Path.Combine(System.IO.Path.GetTempPath(), "symbolgraph-csharp-semantic-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(Path);
        }

        public string Path { get; }

        public void Write(string relativePath, string contents)
        {
            var path = System.IO.Path.Combine(Path, relativePath.Replace('/', System.IO.Path.DirectorySeparatorChar));
            Directory.CreateDirectory(System.IO.Path.GetDirectoryName(path)!);
            File.WriteAllText(path, contents);
        }

        public void Dispose()
        {
            try
            {
                Directory.Delete(Path, recursive: true);
            }
            catch
            {
                // Best-effort cleanup; the test result is already known.
            }
        }
    }
}
