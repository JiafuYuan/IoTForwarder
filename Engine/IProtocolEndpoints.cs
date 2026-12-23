namespace IoTForwarder.Engine;

public interface IProtocolSource : IAsyncDisposable
{
    event Func<ForwardMessage, Task>? MessageReceived;
    event Func<string, Task>? SessionClosed;

    Task StartAsync(CancellationToken ct);
    Task StopAsync(CancellationToken ct);
    Task SendReplyAsync(string sessionKey, ReadOnlyMemory<byte> payload, IReadOnlyDictionary<string, string>? metadata, CancellationToken ct);
    Task DisconnectSessionAsync(string sessionKey);
}

public interface IProtocolTarget : IAsyncDisposable
{
    string TargetId { get; }
    string TargetName { get; }
    bool AllowReply { get; }
    int QueueCapacity { get; }

    event Func<string, byte[], IReadOnlyDictionary<string, string>?, Task>? ReplyReceived;

    Task StartAsync(CancellationToken ct);
    Task StopAsync(CancellationToken ct);
    Task SendAsync(ForwardMessage message, CancellationToken ct);
    Task NotifySessionClosedAsync(string sessionKey);
}
