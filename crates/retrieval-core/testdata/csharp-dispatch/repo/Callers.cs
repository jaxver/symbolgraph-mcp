namespace Sample;

public sealed class ShapeReporter
{
    public string Report(Shape shape) => shape.Describe();
}

public sealed class StepRunner
{
    public string Go(Step step) => step.Run();
}

public sealed class DirectShapeUser
{
    public string Direct() => new Circle().Describe();
}
