using System.Collections.Concurrent;
using System.Net;
using IoTForwarder.Config;
using IoTForwarder.Engine;

namespace IoTForwarder.Protocols.Http;

public sealed class HttpServerSource : IProtocolSource
{
    private readonly ForwardRuleConfig _rule;
    private readonly SessionTracker _tracker;
    private readonly LogHub _logs;
    private readonly ConcurrentDictionary<string, TaskCompletionSource<byte[]>> _pendingReplies = new();

    private WebApplication? _app;
    private int _nextId;

    public event Func<ForwardMessage, Task>? MessageReceived;
    public event Func<string, Task>? SessionClosed;

    public HttpServerSource(ForwardRuleConfig rule, SessionTracker tracker, LogHub logs)
    {
        _rule = rule;
        _tracker = tracker;
        _logs = logs;
    }

    public async Task StartAsync(CancellationToken ct)
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(options =>
        {
            var ip = IPAddress.Parse(_rule.Source.ListenIp);
            options.Listen(ip, _rule.Source.Port);
        });

        var app = builder.Build();
        var configuredPath = _rule.Source.HttpPath;
        var configuredMethod = _rule.Source.HttpMethod;

        app.Run(async context =>
        {
            if (!string.Equals(context.Request.Path.Value, configuredPath, StringComparison.OrdinalIgnoreCase))
            {
                context.Response.StatusCode = StatusCodes.Status404NotFound;
                await context.Response.WriteAsync("Not Found").ConfigureAwait(false);
                return;
            }

            if (!string.Equals(configuredMethod, "ANY", StringComparison.OrdinalIgnoreCase)
                && !string.Equals(context.Request.Method, configuredMethod, StringComparison.OrdinalIgnoreCase))
            {
                context.Response.StatusCode = StatusCodes.Status405MethodNotAllowed;
                await context.Response.WriteAsync("Method Not Allowed").ConfigureAwait(false);
                return;
            }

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
                    catch (OperationCanceledException)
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
        });

        await app.StartAsync(ct).ConfigureAwait(false);
        _app = app;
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

        if (_app != null)
        {
            try
            {
                await _app.StopAsync(ct).ConfigureAwait(false);
                await _app.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                _logs.Warn($"[{_rule.Name}] HTTP 入口关闭异常: {ex.Message}", _rule.Id);
            }
            _app = null;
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
