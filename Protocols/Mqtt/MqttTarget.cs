using MQTTnet;
using MQTTnet.Client;
using IoTForwarder.Config;
using IoTForwarder.Engine;

namespace IoTForwarder.Protocols.Mqtt;

public sealed class MqttTarget : IProtocolTarget
{
    private readonly ForwardRuleConfig _rule;
    private readonly TargetEndpointConfig _config;
    private readonly LogHub _logs;
    private readonly IMqttClient _client;

    private CancellationTokenSource? _cts;
    private Task? _monitorTask;
    private volatile string _lastSessionKey = "*";

    public string TargetId => _config.Id;
    public string TargetName => _config.Name;
    public bool AllowReply => _config.AllowReply;
    public int QueueCapacity => _config.QueueCapacity;

    public event Func<string, byte[], IReadOnlyDictionary<string, string>?, Task>? ReplyReceived;

    public MqttTarget(ForwardRuleConfig rule, TargetEndpointConfig config, LogHub logs)
    {
        _rule = rule;
        _config = config;
        _logs = logs;
        _client = new MqttFactory().CreateMqttClient();
    }

    public Task StartAsync(CancellationToken ct)
    {
        _cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        _client.ApplicationMessageReceivedAsync += OnReplyMessageAsync;
        _monitorTask = MaintainConnectionLoopAsync(_cts.Token);
        return Task.CompletedTask;
    }

    public async Task StopAsync(CancellationToken ct)
    {
        _client.ApplicationMessageReceivedAsync -= OnReplyMessageAsync;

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

        _cts?.Dispose();
        _cts = null;
        _monitorTask = null;
    }

    public async Task SendAsync(ForwardMessage message, CancellationToken ct)
    {
        _lastSessionKey = message.SessionKey;

        if (!_client.IsConnected)
        {
            throw new InvalidOperationException($"MQTT 目标 [{_config.Name}] 尚未连接到 {_config.MqttBrokerHost}:{_config.MqttBrokerPort}");
        }

        var topic = PayloadCodec.ExpandTopicTemplate(_config.MqttPubTopic, message);
        var (body, _) = PayloadCodec.EncodeForTarget(message, _config.PayloadFormat);

        var appMsg = new MqttApplicationMessageBuilder()
            .WithTopic(topic)
            .WithPayload(body)
            .WithQualityOfServiceLevel(MqttSource.ToQos(_config.MqttQos))
            .WithRetainFlag(_config.MqttRetain)
            .Build();

        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeoutCts.CancelAfter(_config.WriteTimeoutMs);
        await _client.PublishAsync(appMsg, timeoutCts.Token).ConfigureAwait(false);
    }

    public Task NotifySessionClosedAsync(string sessionKey) => Task.CompletedTask;

    private async Task MaintainConnectionLoopAsync(CancellationToken ct)
    {
        var clientId = string.IsNullOrWhiteSpace(_config.MqttClientId)
            ? $"fwd-dst-{_rule.Id}-{_config.Id}-{Environment.ProcessId}"
            : _config.MqttClientId;

        var builder = new MqttClientOptionsBuilder()
            .WithTcpServer(_config.MqttBrokerHost, _config.MqttBrokerPort)
            .WithClientId(clientId)
            .WithCleanSession()
            .WithTimeout(TimeSpan.FromMilliseconds(_config.ConnectTimeoutMs));

        if (!string.IsNullOrEmpty(_config.MqttUsername))
        {
            builder.WithCredentials(_config.MqttUsername, _config.MqttPassword);
        }

        if (_config.MqttUseTls)
        {
            builder.WithTlsOptions(o => o.UseTls());
        }

        var options = builder.Build();
        var reconnectMs = Math.Max(1000, _config.ReconnectIntervalMs);

        while (!ct.IsCancellationRequested)
        {
            try
            {
                if (!_client.IsConnected)
                {
                    await _client.ConnectAsync(options, ct).ConfigureAwait(false);
                    _logs.Info($"[{_rule.Name}] MQTT 目标 [{_config.Name}] 已连接 {_config.MqttBrokerHost}:{_config.MqttBrokerPort}", _rule.Id);

                    if (_config.AllowReply && !string.IsNullOrWhiteSpace(_config.MqttSubTopic))
                    {
                        var filter = new MqttTopicFilterBuilder()
                            .WithTopic(_config.MqttSubTopic)
                            .WithQualityOfServiceLevel(MqttSource.ToQos(_config.MqttQos))
                            .Build();
                        await _client.SubscribeAsync(filter, ct).ConfigureAwait(false);
                        _logs.Info($"[{_rule.Name}] MQTT 目标 [{_config.Name}] 已订阅回传主题 [{_config.MqttSubTopic}]", _rule.Id);
                    }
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
                _logs.Warn($"[{_rule.Name}] MQTT 目标 [{_config.Name}] 连接失败，{reconnectMs}ms 后重试: {ex.Message}", _rule.Id);
            }

            try
            {
                await Task.Delay(reconnectMs, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) { break; }
        }
    }

    private async Task OnReplyMessageAsync(MqttApplicationMessageReceivedEventArgs e)
    {
        var handler = ReplyReceived;
        if (handler == null || !_config.AllowReply) return;

        var payload = e.ApplicationMessage.PayloadSegment.ToArray();
        if (payload.Length == 0) return;

        var meta = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
        {
            ["mqtt.topic"] = e.ApplicationMessage.Topic ?? string.Empty
        };

        await handler.Invoke(_lastSessionKey, payload, meta).ConfigureAwait(false);
    }

    public async ValueTask DisposeAsync()
    {
        await StopAsync(CancellationToken.None).ConfigureAwait(false);
        _client.Dispose();
    }
}
