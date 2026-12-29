namespace Sample;

public interface IOtherReport
{
    string Build();
}

public sealed class OtherReport : IOtherReport
{
    public string Build() => "other";
}
