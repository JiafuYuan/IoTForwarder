using System.Collections.Concurrent;
using IoTForwarder.Config;
using IoTForwarder.Engine;

namespace IoTForwarder.Protocols.Http;

public sealed class HttpServerSource : IProtocolSource
{
    private readonly ForwardRuleConfig _rule;
    private readonly HttpServerRegistry _registry;
    private readonly SessionTracker _tracker;
    private readonly LogHub _logs;
    private readonly ConcurrentDictionary<string, TaskCompletionSource<byte[]>> _pendingReplies = new();

    private bool _registered;
    private int _nextId;

    public event Func<ForwardMessage, Task>? MessageReceived;
    public event Func<string, Task>? SessionClosed;

    public HttpServerSource(
        ForwardRuleConfig rule,
        HttpServerRegistry registry,
        SessionTracker tracker,
        LogHub logs)
    {
        _rule = rule;
        _registry = registry;
        _tracker = tracker;
        _logs = logs;
    }

    public async Task StartAsync(CancellationToken ct)
    {
        await _registry.RegisterRouteAsync(
            _rule.Source.ListenIp,
            _rule.Source.Port,
            _rule.Id,
            _rule.Source.HttpPath,
            _rule.Source.HttpMethod,
            HandleRequestAsync,
            ct).ConfigureAwait(false);
        _registered = true;
    }

    public async Task StopAsync(CancellationToken ct)
    {
        foreach (var kvp in _pendingReplies)
        {
            if (_pendingReplies.TryRemove(kvp.Key, out var tcs))
            {
                tcs.TrySetCanceled();
            }
        }

        if (_registered)
        {
            _registered = false;
            try
            {
                await _registry.UnregisterRouteAsync(_rule.Source.ListenIp, _rule.Source.Port, _rule.Id, ct).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                _logs.Warn($"[{_rule.Name}] HTTP 入口注销异常: {ex.Message}", _rule.Id);
            }
        }
    }

    private async Task HandleRequestAsync(HttpContext context)
    {
        using var ms = new MemoryStream();
        await context.Request.Body.CopyToAsync(ms, context.RequestAborted).ConfigureAwait(false);
        var payload = ms.ToArray();

        var id = Interlocked.Increment(ref _nextId);
        var sessionKey = $"http-{id}";
        var remote = context.Connection.RemoteIpAddress?.ToString() ?? "unknown";

        _tracker.Register(_rule.Id, _rule.Name, sessionKey, "HTTP", $"{remote} {context.Request.Method} {context.Request.Path}");

        var metadata = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
        {
            ["http.method"] = context.Request.Method,
            ["http.path"] = context.Request.Path.Value ?? "/",
            ["http.query"] = context.Request.QueryString.Value ?? string.Empty,
            ["http.contentType"] = context.Request.ContentType ?? string.Empty
        };

        TaskCompletionSource<byte[]>? waitTcs = null;
        var waitMs = _rule.Source.HttpWaitReplyMs;
        if (waitMs > 0)
        {
            waitTcs = new TaskCompletionSource<byte[]>(TaskCreationOptions.RunContinuationsAsynchronously);
            _pendingReplies[sessionKey] = waitTcs;
        }

        try
        {
            var handler = MessageReceived;
            if (handler != null)
            {
                var msg = new ForwardMessage
                {
                    RuleId = _rule.Id,
                    RuleName = _rule.Name,
                    SessionKey = sessionKey,
                    SourceProtocol = SourceProtocol.HttpServer,
                    SourceEndPoint = remote,
                    Payload = payload,
                    Metadata = metadata
                };
                await handler.Invoke(msg).ConfigureAwait(false);
            }

            if (waitTcs != null)
            {
                using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(context.RequestAborted);
                timeoutCts.CancelAfter(waitMs);
                try
                {
                    var reply = await waitTcs.Task.WaitAsync(timeoutCts.Token).ConfigureAwait(false);
                    context.Response.StatusCode = StatusCodes.Status200OK;
                    context.Response.ContentType = "application/octet-stream";
                    await context.Response.Body.WriteAsync(reply, context.RequestAborted).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (!context.RequestAborted.IsCancellationRequested)
                {
                    context.Response.StatusCode = StatusCodes.Status504GatewayTimeout;
                    await context.Response.WriteAsJsonAsync(new
                    {
                        status = "timeout",
                        session = sessionKey,
                        message = $"等待目标回传超时 ({waitMs} ms)"
                    }).ConfigureAwait(false);
                }
            }
            else
            {
                context.Response.StatusCode = StatusCodes.Status202Accepted;
                await context.Response.WriteAsJsonAsync(new
                {
                    status = "accepted",
                    session = sessionKey,
                    bytes = payload.Length
                }).ConfigureAwait(false);
            }
        }
        finally
        {
            _pendingReplies.TryRemove(sessionKey, out _);
            _tracker.Unregister(_rule.Id, sessionKey);
            if (SessionClosed != null)
            {
                try { await SessionClosed.Invoke(sessionKey).ConfigureAwait(false); } catch { }
            }
        }
    }

    public Task SendReplyAsync(
        string sessionKey,
        ReadOnlyMemory<byte> payload,
        IReadOnlyDictionary<string, string>? metadata,
        CancellationToken ct)
    {
        if (_pendingReplies.TryRemove(sessionKey, out var tcs))
        {
            tcs.TrySetResult(payload.ToArray());
        }
        return Task.CompletedTask;
    }

    public Task DisconnectSessionAsync(string sessionKey)
    {
        if (_pendingReplies.TryRemove(sessionKey, out var tcs))
        {
            tcs.TrySetCanceled();
        }
        return Task.CompletedTask;
    }

    public async ValueTask DisposeAsync()
    {
        await StopAsync(CancellationToken.None).ConfigureAwait(false);
    }
}
