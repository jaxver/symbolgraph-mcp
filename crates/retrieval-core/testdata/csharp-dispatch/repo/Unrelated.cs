namespace Sample;

public sealed class Unrelated
{
    public string Build() => "unrelated";

    public string Probe() => Build();
}
