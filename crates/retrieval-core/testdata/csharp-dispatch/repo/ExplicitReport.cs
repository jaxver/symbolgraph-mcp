namespace Sample;

public sealed class ExplicitReport : IReport
{
    string IReport.Build() => "explicit";
}
