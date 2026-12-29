namespace Sample;

public sealed class Controller
{
    private readonly IReport _report;

    public Controller(IReport report) => _report = report;

    public string Execute() => _report.Build();
}
