namespace Sample;

public interface IHandler<T>
{
    void Handle(T value);
}

public sealed class Request
{
}

public sealed class Other
{
}

public sealed class Handler : IHandler<Request>
{
    public void Handle(Request value)
    {
    }
}

public sealed class OtherHandler : IHandler<Other>
{
    public void Handle(Other value)
    {
    }
}
