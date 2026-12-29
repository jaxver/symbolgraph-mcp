namespace Sample;

public class Shape
{
    public virtual string Describe() => "shape";
}

public sealed class Circle : Shape
{
    public override string Describe() => "circle";
}

public abstract class Step
{
    public abstract string Run();
}

public sealed class FirstStep : Step
{
    public override string Run() => "first";
}
