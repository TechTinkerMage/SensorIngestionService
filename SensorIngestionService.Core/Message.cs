namespace SensorIngestionService.Core;

public class Message<T>
{
    public T Data { get; }

    public Message(T data)
    {
        Data = data;
    }

    public virtual Task AckAsync()
    {
        return Task.CompletedTask;
    }

    public virtual Task NackAsync(bool requeue)
    {
        return Task.CompletedTask;
    }
}
