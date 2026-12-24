using System.Net;
using MQTTnet;
using MQTTnet.Protocol;
using MQTTnet.Server;
using IoTForwarder.Config;
using IoTForwarder.Engine;

namespace IoTForwarder.Protocols.Mqtt;

public sealed class MqttBrokerSource : IProtocolSource
{
    private const string InternalSenderId = "__iotforwarder_broker__";

    private readonly ForwardRuleConfig _rule;
    private readonly SessionTracker _tracker;
    private readonly LogHub _logs;
    private MqttServer? _server;

    public event Func<ForwardMessage, Task>? MessageReceived;
    public event Func<string, Task>? SessionClosed;

    public MqttBrokerSource(ForwardRuleConfig rule, SessionTracker tracker, LogHub logs)
    {
        _rule = rule;
        _tracker = tracker;
        _logs = logs;
    }

    public async Task StartAsync(CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        var src = _rule.Source;
        var ip = IPAddress.Parse(src.ListenIp);

        var options = new MqttServerOptionsBuilder()
            .WithDefaultEndpoint()
            .WithDefaultEndpointBoundIPAddress(ip)
            .WithDefaultEndpointPort(src.Port)
            .Build();

        var server = new MqttFactory().CreateMqttServer(options);

        server.ValidatingConnectionAsync += args =>
        {
            if (!string.IsNullOrEmpty(src.MqttUsername))
            {
                if (!string.Equals(args.UserName, src.MqttUsername, StringComparison.Ordinal)
                    || !string.Equals(args.Password, src.MqttPassword, StringComparison.Ordinal))
                {
                    args.ReasonCode = MqttConnectReasonCode.BadUserNameOrPassword;
                    _logs.Warn($"[{_rule.Name}] MQTT Broker 拒绝未授权连接: ClientId={args.ClientId}, Remote={args.Endpoint}", _rule.Id);
                    return Task.CompletedTask;
                }
            }
            return Task.CompletedTask;
        };

        server.ClientConnectedAsync += args =>
        {
            var sessionKey = string.IsNullOrWhiteSpace(args.ClientId) ? "mqtt-client" : args.ClientId;
            _tracker.Register(_rule.Id, _rule.Name, sessionKey, "MQTT-Broker", args.Endpoint ?? sessionKey, () => DisconnectSessionAsync(sessionKey));
            _logs.Info($"[{_rule.Name}] MQTT 设备已接入 Broker: {sessionKey} ({args.Endpoint})", _rule.Id);
            return Task.CompletedTask;
        };

        server.ClientDisconnectedAsync += async args =>
        {
            var sessionKey = string.IsNullOrWhiteSpace(args.ClientId) ? "mqtt-client" : args.ClientId;
            _tracker.Unregister(_rule.Id, sessionKey);
            _logs.Info($"[{_rule.Name}] MQTT 设备已断开 Broker: {sessionKey}", _rule.Id);
            if (SessionClosed != null)
            {
                try { await SessionClosed.Invoke(sessionKey).ConfigureAwait(false); } catch { }
            }
        };

        var topicFilter = string.IsNullOrWhiteSpace(src.MqttSubTopic) ? "#" : src.MqttSubTopic;
        server.InterceptingPublishAsync += async args =>
        {
            if (string.Equals(args.ClientId, InternalSenderId, StringComparison.Ordinal))
            {
                return;
            }

            var topic = args.ApplicationMessage.Topic ?? string.Empty;
            if (MqttTopicFilterComparer.Compare(topic, topicFilter) != MqttTopicFilterCompareResult.IsMatch)
            {
                return;
            }

            var handler = MessageReceived;
            if (handler == null) return;

            var payload = args.ApplicationMessage.PayloadSegment.ToArray();
            var sessionKey = string.IsNullOrWhiteSpace(args.ClientId) ? "mqtt-client" : args.ClientId;

            var msg = new ForwardMessage
            {
                RuleId = _rule.Id,
                RuleName = _rule.Name,
                SessionKey = sessionKey,
                SourceProtocol = SourceProtocol.MqttBroker,
                SourceEndPoint = $"{sessionKey}@{topic}",
                Payload = payload,
                Metadata = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
                {
                    ["mqtt.topic"] = topic,
                    ["mqtt.clientId"] = sessionKey,
                    ["mqtt.qos"] = ((int)args.ApplicationMessage.QualityOfServiceLevel).ToString()
                }
            };

            await handler.Invoke(msg).ConfigureAwait(false);
        };

        try
        {
            await server.StartAsync().ConfigureAwait(false);
        }
        catch
        {
            server.Dispose();
            throw;
        }
        _server = server;
    }

    public async Task StopAsync(CancellationToken ct)
    {
        var server = Interlocked.Exchange(ref _server, null);
        if (server != null)
        {
            try
            {
                await server.StopAsync().ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                _logs.Warn($"[{_rule.Name}] MQTT Broker 关闭异常: {ex.Message}", _rule.Id);
            }
            finally
            {
                server.Dispose();
            }
        }
    }

    public async Task SendReplyAsync(
        string sessionKey,
        ReadOnlyMemory<byte> payload,
        IReadOnlyDictionary<string, string>? metadata,
        CancellationToken ct)
    {
        var server = _server;
        var pubTopic = _rule.Source.MqttPubTopic;
        if (server == null || string.IsNullOrWhiteSpace(pubTopic) || payload.Length == 0)
        {
            return;
        }

        var topic = pubTopic
            .Replace("{session}", sessionKey, StringComparison.OrdinalIgnoreCase)
            .Replace("{ruleId}", _rule.Id, StringComparison.OrdinalIgnoreCase)
            .Replace("{rule}", _rule.Id, StringComparison.OrdinalIgnoreCase);

        var msg = new MqttApplicationMessageBuilder()
            .WithTopic(topic)
            .WithPayload(payload.ToArray())
            .WithQualityOfServiceLevel(MqttSource.ToQos(_rule.Source.MqttQos))
            .Build();

        await server.InjectApplicationMessage(new InjectedMqttApplicationMessage(msg)
        {
            SenderClientId = InternalSenderId
        }, ct).ConfigureAwait(false);
    }

    public async Task DisconnectSessionAsync(string sessionKey)
    {
        if (_server != null)
        {
            try
            {
                await _server.DisconnectClientAsync(sessionKey, MqttDisconnectReasonCode.AdministrativeAction).ConfigureAwait(false);
            }
            catch
            {
                // Ignore if client already disconnected.
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        await StopAsync(CancellationToken.None).ConfigureAwait(false);
    }
}
