using MQTTnet;
using MQTTnet.Client;
using MQTTnet.Protocol;
using IoTForwarder.Config;
using IoTForwarder.Engine;

namespace IoTForwarder.Protocols.Mqtt;

public sealed class MqttSource : IProtocolSource
{
    private readonly ForwardRuleConfig _rule;
    private readonly SessionTracker _tracker;
    private readonly LogHub _logs;
    private readonly IMqttClient _client;

    private CancellationTokenSource? _cts;
    private Task? _monitorTask;
    private string _sessionKey = string.Empty;

    public event Func<ForwardMessage, Task>? MessageReceived;
    public event Func<string, Task>? SessionClosed;

    public MqttSource(ForwardRuleConfig rule, SessionTracker tracker, LogHub logs)
    {
        _rule = rule;
        _tracker = tracker;
        _logs = logs;
        _client = new MqttFactory().CreateMqttClient();
    }

    public Task StartAsync(CancellationToken ct)
    {
        _cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        _sessionKey = $"mqtt-{_rule.Id}";

        _client.ApplicationMessageReceivedAsync += OnMessageReceivedAsync;
        _client.DisconnectedAsync += OnDisconnectedAsync;
        _monitorTask = MaintainConnectionLoopAsync(_cts.Token);
        return Task.CompletedTask;
    }

    public async Task StopAsync(CancellationToken ct)
    {
        _client.ApplicationMessageReceivedAsync -= OnMessageReceivedAsync;
        _client.DisconnectedAsync -= OnDisconnectedAsync;

        if (_cts != null)
        {
            try { _cts.Cancel(); } catch { }
        }

        if (_monitorTask != null)
        {
            try { await _monitorTask.ConfigureAwait(false); } catch { }
        }
        if (_client.IsConnected)
        {
            try { await _client.DisconnectAsync(cancellationToken: ct).ConfigureAwait(false); } catch { }
        }

        _tracker.Unregister(_rule.Id, _sessionKey);
        if (SessionClosed != null)
        {
            try { await SessionClosed.Invoke(_sessionKey).ConfigureAwait(false); } catch { }
        }

        _cts?.Dispose();
        _cts = null;
        _monitorTask = null;
    }

    public async Task SendReplyAsync(
        string sessionKey,
        ReadOnlyMemory<byte> payload,
        IReadOnlyDictionary<string, string>? metadata,
        CancellationToken ct)
    {
        var pubTopic = _rule.Source.MqttPubTopic;
        if (string.IsNullOrWhiteSpace(pubTopic) || !_client.IsConnected || payload.Length == 0)
        {
            return;
        }

        var msg = new MqttApplicationMessageBuilder()
            .WithTopic(pubTopic
                .Replace("{session}", sessionKey, StringComparison.OrdinalIgnoreCase)
                .Replace("{rule}", _rule.Id, StringComparison.OrdinalIgnoreCase)
                .Replace("{ruleId}", _rule.Id, StringComparison.OrdinalIgnoreCase))
            .WithPayload(payload.ToArray())
            .WithQualityOfServiceLevel(ToQos(_rule.Source.MqttQos))
            .Build();

        await _client.PublishAsync(msg, ct).ConfigureAwait(false);
    }

    public Task DisconnectSessionAsync(string sessionKey)
    {
        return Task.CompletedTask;
    }

    private async Task MaintainConnectionLoopAsync(CancellationToken ct)
    {
        var src = _rule.Source;
        var clientId = string.IsNullOrWhiteSpace(src.MqttClientId)
            ? $"fwd-src-{_rule.Id}-{Environment.ProcessId}"
            : src.MqttClientId;

        var builder = new MqttClientOptionsBuilder()
            .WithTcpServer(src.MqttBrokerHost, src.MqttBrokerPort)
            .WithClientId(clientId)
            .WithCleanSession();

        if (!string.IsNullOrEmpty(src.MqttUsername))
        {
            builder.WithCredentials(src.MqttUsername, src.MqttPassword);
        }

        if (src.MqttUseTls)
        {
            builder.WithTlsOptions(o => o.UseTls());
        }

        var options = builder.Build();
        var subTopic = src.MqttSubTopic;
        var qos = ToQos(src.MqttQos);

        while (!ct.IsCancellationRequested)
        {
            try
            {
                if (!_client.IsConnected)
                {
                    await _client.ConnectAsync(options, ct).ConfigureAwait(false);
                    var filter = new MqttTopicFilterBuilder()
                        .WithTopic(subTopic)
                        .WithQualityOfServiceLevel(qos)
                        .Build();
                    await _client.SubscribeAsync(filter, ct).ConfigureAwait(false);

                    _tracker.Register(_rule.Id, _rule.Name, _sessionKey, "MQTT", $"{src.MqttBrokerHost}:{src.MqttBrokerPort} ({subTopic})");
                    _logs.Info($"[{_rule.Name}] MQTT 入口已连接 {src.MqttBrokerHost}:{src.MqttBrokerPort} 并订阅 [{subTopic}]", _rule.Id);
                }
            }
            catch (OperationCanceledException) { break; }
            catch (Exception ex)
            {
                // Retry subscriptions after a successful connection followed by a failed subscribe.
                if (_client.IsConnected)
                {
                    try { await _client.DisconnectAsync(cancellationToken: ct).ConfigureAwait(false); } catch { }
                }
                _tracker.Unregister(_rule.Id, _sessionKey);
                _logs.Warn($"[{_rule.Name}] MQTT 入口连接失败，3秒后重试: {ex.Message}", _rule.Id);
            }

            try
            {
                await Task.Delay(3000, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) { break; }
        }
    }

    private Task OnDisconnectedAsync(MqttClientDisconnectedEventArgs args)
    {
        _tracker.Unregister(_rule.Id, _sessionKey);
        return Task.CompletedTask;
    }

    private async Task OnMessageReceivedAsync(MqttApplicationMessageReceivedEventArgs e)
    {
        var handler = MessageReceived;
        if (handler == null) return;

        var payload = e.ApplicationMessage.PayloadSegment.ToArray();
        var topic = e.ApplicationMessage.Topic ?? string.Empty;

        var msg = new ForwardMessage
        {
            RuleId = _rule.Id,
            RuleName = _rule.Name,
            SessionKey = _sessionKey,
            SourceProtocol = SourceProtocol.Mqtt,
            SourceEndPoint = topic,
            Payload = payload,
            Metadata = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                ["mqtt.topic"] = topic,
                ["mqtt.qos"] = ((int)e.ApplicationMessage.QualityOfServiceLevel).ToString()
            }
        };

        await handler.Invoke(msg).ConfigureAwait(false);
    }

    internal static MqttQualityOfServiceLevel ToQos(int qos) => qos switch
    {
        1 => MqttQualityOfServiceLevel.AtLeastOnce,
        2 => MqttQualityOfServiceLevel.ExactlyOnce,
        _ => MqttQualityOfServiceLevel.AtMostOnce
    };

    public async ValueTask DisposeAsync()
    {
        await StopAsync(CancellationToken.None).ConfigureAwait(false);
        _client.Dispose();
    }
}
