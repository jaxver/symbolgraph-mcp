namespace Sample;

public sealed class Dispatcher
{
    public void Dispatch(IHandler<Request> handler) => handler.Handle(new Request());
}

public sealed class OtherDispatcher
{
    public void Dispatch(IHandler<Other> handler) => handler.Handle(new Other());
}
