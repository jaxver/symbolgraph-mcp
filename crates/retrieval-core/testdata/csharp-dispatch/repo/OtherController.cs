namespace Sample;

public sealed class OtherController
{
    private readonly IOtherReport _other;

    public OtherController(IOtherReport other) => _other = other;

    public string Execute() => _other.Build();
}
