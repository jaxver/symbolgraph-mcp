using System.Threading;

namespace Symbolgraph.CSharpSemantic;

internal static class Program
{
    public static async Task<int> Main()
    {
        using var shutdown = new CancellationTokenSource();
        Console.CancelKeyPress += (_, eventArgs) =>
        {
            eventArgs.Cancel = true;
            shutdown.Cancel();
        };

        return await WorkerEngine.RunStdioAsync(shutdown.Token);
    }
}
