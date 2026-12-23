using IoTForwarder.Config;

namespace IoTForwarder.Engine;

public sealed class ForwardMessage
{
    public string RuleId { get; init; } = string.Empty;
    public string RuleName { get; init; } = string.Empty;
    public string SessionKey { get; init; } = string.Empty;
    public SourceProtocol SourceProtocol { get; init; }
    public string SourceEndPoint { get; init; } = string.Empty;
    public byte[] Payload { get; init; } = Array.Empty<byte>();
    public Dictionary<string, string> Metadata { get; init; } = new(StringComparer.OrdinalIgnoreCase);
    public DateTimeOffset Timestamp { get; init; } = DateTimeOffset.Now;
}
