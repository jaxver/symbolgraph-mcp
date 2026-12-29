namespace Sample;

public sealed class Host
{
    public string Serve(Controller controller) => controller.Execute();
}
