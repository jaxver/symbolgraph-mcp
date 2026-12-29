namespace Sample;

public sealed class PrintCaller
{
    public string RunInts(IIntPrinter printer) => printer.Print(1);

    public string RunStrings(IStringPrinter printer) => printer.Print("x");

    public string RunDual(DualPrinter printer) => printer.Print("x");
}
