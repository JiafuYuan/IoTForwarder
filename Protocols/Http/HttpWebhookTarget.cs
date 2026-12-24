using System.Net.Http.Headers;
using IoTForwarder.Config;
using IoTForwarder.Engine;

namespace IoTForwarder.Protocols.Http;

public sealed class HttpWebhookTarget : IProtocolTarget
{
    private readonly ForwardRuleConfig _rule;
    private readonly TargetEndpointConfig _config;
    private readonly IHttpClientFactory _httpClientFactory;
    private readonly LogHub _logs;

    public string TargetId => _config.Id;
    public string TargetName => _config.Name;
    public bool AllowReply => _config.AllowReply;
    public int QueueCapacity => _config.QueueCapacity;

    public event Func<string, byte[], IReadOnlyDictionary<string, string>?, Task>? ReplyReceived;

    public HttpWebhookTarget(
        ForwardRuleConfig rule,
        TargetEndpointConfig config,
        IHttpClientFactory httpClientFactory,
        LogHub logs)
    {
        _rule = rule;
        _config = config;
        _httpClientFactory = httpClientFactory;
        _logs = logs;
    }

    public Task StartAsync(CancellationToken ct) => Task.CompletedTask;
    public Task StopAsync(CancellationToken ct) => Task.CompletedTask;
    public Task NotifySessionClosedAsync(string sessionKey) => Task.CompletedTask;

    public async Task SendAsync(ForwardMessage message, CancellationToken ct)
    {
        using var client = _httpClientFactory.CreateClient("ForwarderHttp");
        var method = new HttpMethod(string.IsNullOrWhiteSpace(_config.HttpMethod) ? "POST" : _config.HttpMethod);

        var (body, contentType) = PayloadCodec.EncodeForTarget(message, _config.PayloadFormat);

        using var request = new HttpRequestMessage(method, _config.HttpUrl);
        if (method != HttpMethod.Get && method != HttpMethod.Head)
        {
            var content = new ByteArrayContent(body);
            content.Headers.ContentType = MediaTypeHeaderValue.Parse(contentType);
            request.Content = content;
        }

        request.Headers.TryAddWithoutValidation("X-Forwarder-Rule", _rule.Id);
        request.Headers.TryAddWithoutValidation("X-Forwarder-Session", message.SessionKey);
        request.Headers.TryAddWithoutValidation("X-Forwarder-Source", message.SourceEndPoint);

        foreach (var header in _config.HttpHeaders)
        {
            if (!string.IsNullOrWhiteSpace(header.Key))
            {
                if (!request.Headers.TryAddWithoutValidation(header.Key, header.Value ?? string.Empty))
                {
                    request.Content?.Headers.TryAddWithoutValidation(header.Key, header.Value ?? string.Empty);
                }
            }
        }

        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeoutCts.CancelAfter(_config.WriteTimeoutMs);

        using var response = await client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, timeoutCts.Token).ConfigureAwait(false);
        if (!response.IsSuccessStatusCode)
        {
            _logs.Warn($"[{_rule.Name}] HTTP 目标 [{_config.Name}] 返回状态码 {(int)response.StatusCode} ({response.ReasonPhrase})", _rule.Id);
        }

        if (_config.AllowReply && ReplyReceived != null)
        {
            var respBytes = await response.Content.ReadAsByteArrayAsync(timeoutCts.Token).ConfigureAwait(false);
            if (respBytes.Length > 0)
            {
                var meta = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
                {
                    ["http.statusCode"] = ((int)response.StatusCode).ToString()
                };
                await ReplyReceived.Invoke(message.SessionKey, respBytes, meta).ConfigureAwait(false);
            }
        }
    }

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}
