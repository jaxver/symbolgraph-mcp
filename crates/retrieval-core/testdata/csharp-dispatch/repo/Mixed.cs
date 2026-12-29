namespace Sample;

public sealed class Mixed
{
    private readonly IReport _report = new Report();

    public string Both() => new Report().Build() + _report.Build();
}
