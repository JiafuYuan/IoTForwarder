using System.Collections.Concurrent;
using System.Net;

namespace IoTForwarder.Protocols.Http;

public sealed class HttpServerRegistry : IAsyncDisposable
{
    private sealed class RouteEntry
    {
        public string RuleId { get; init; } = string.Empty;
        public string Path { get; init; } = "/";
        public string Method { get; init; } = "POST";
        public Func<HttpContext, Task> Handler { get; init; } = null!;
    }

    private sealed class SharedHost
    {
        public WebApplication App { get; init; } = null!;
        public ConcurrentDictionary<string, RouteEntry> Routes { get; } = new(StringComparer.OrdinalIgnoreCase);
    }

    private readonly SemaphoreSlim _lock = new(1, 1);
    private readonly Dictionary<string, SharedHost> _hosts = new(StringComparer.OrdinalIgnoreCase);

    private static string HostKey(string listenIp, int port) => $"{listenIp}:{port}";

    public async Task RegisterRouteAsync(
        string listenIp,
        int port,
        string ruleId,
        string path,
        string method,
        Func<HttpContext, Task> handler,
        CancellationToken ct)
    {
        var key = HostKey(listenIp, port);
        await _lock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (!_hosts.TryGetValue(key, out var host))
            {
                host = await CreateAndStartHostAsync(listenIp, port, ct).ConfigureAwait(false);
                _hosts[key] = host;
            }

            host.Routes[ruleId] = new RouteEntry
            {
                RuleId = ruleId,
                Path = path,
                Method = method,
                Handler = handler
            };
        }
        finally
        {
            _lock.Release();
        }
    }

    public async Task UnregisterRouteAsync(string listenIp, int port, string ruleId, CancellationToken ct)
    {
        var key = HostKey(listenIp, port);
        SharedHost? toStop = null;

        await _lock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (_hosts.TryGetValue(key, out var host))
            {
                host.Routes.TryRemove(ruleId, out _);
                if (host.Routes.IsEmpty)
                {
                    _hosts.Remove(key);
                    toStop = host;
                }
            }
        }
        finally
        {
            _lock.Release();
        }

        if (toStop != null)
        {
            try
            {
                await toStop.App.StopAsync(ct).ConfigureAwait(false);
                await toStop.App.DisposeAsync().ConfigureAwait(false);
            }
            catch
            {
                // Ignore host shutdown errors.
            }
        }
    }

    private static async Task<SharedHost> CreateAndStartHostAsync(string listenIp, int port, CancellationToken ct)
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(options =>
        {
            var ip = IPAddress.Parse(listenIp);
            options.Listen(ip, port);
        });

        var app = builder.Build();
        var host = new SharedHost { App = app };

        app.Run(async context =>
        {
            var reqPath = context.Request.Path.Value ?? "/";
            var reqMethod = context.Request.Method;

            RouteEntry? matched = null;
            var pathMatched = false;

            foreach (var entry in host.Routes.Values)
            {
                if (!string.Equals(reqPath, entry.Path, StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                pathMatched = true;
                if (string.Equals(entry.Method, "ANY", StringComparison.OrdinalIgnoreCase)
                    || string.Equals(entry.Method, reqMethod, StringComparison.OrdinalIgnoreCase))
                {
                    matched = entry;
                    break;
                }
            }

            if (matched != null)
            {
                await matched.Handler(context).ConfigureAwait(false);
                return;
            }

            context.Response.StatusCode = pathMatched ? StatusCodes.Status405MethodNotAllowed : StatusCodes.Status404NotFound;
            await context.Response.WriteAsync(pathMatched ? "Method Not Allowed" : "Not Found").ConfigureAwait(false);
        });

        await app.StartAsync(ct).ConfigureAwait(false);
        return host;
    }

    public async ValueTask DisposeAsync()
    {
        List<SharedHost> remaining;
        await _lock.WaitAsync().ConfigureAwait(false);
        try
        {
            remaining = _hosts.Values.ToList();
            _hosts.Clear();
        }
        finally
        {
            _lock.Release();
        }

        foreach (var host in remaining)
        {
            try
            {
                await host.App.StopAsync().ConfigureAwait(false);
                await host.App.DisposeAsync().ConfigureAwait(false);
            }
            catch { }
        }

        _lock.Dispose();
    }
}
