namespace Sample;

public interface IIntPrinter
{
    string Print(int value);
}

public interface IStringPrinter
{
    string Print(string value);
}

public sealed class IntPrinter : IIntPrinter
{
    public string Print(int value) => value.ToString();
}

public sealed class StringPrinter : IStringPrinter
{
    public string Print(string value) => value;
}

public sealed class DualPrinter : IIntPrinter
{
    public string Print(int value) => value.ToString();

    public string Print(string value) => value;
}
