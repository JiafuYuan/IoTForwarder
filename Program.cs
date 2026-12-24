using System.Net;
using System.Net.NetworkInformation;
using System.Net.Sockets;
using System.Reflection;
using System.Text;
using System.Text.Json;
using IoTForwarder.Config;
using IoTForwarder.Engine;
using IoTForwarder.Protocols.Http;

var configPath = Path.Combine(AppContext.BaseDirectory, "config.json");
var forceNoWeb = false;

for (var i = 0; i < args.Length; i++)
{
    if ((args[i] == "--config" || args[i] == "-c") && i + 1 < args.Length)
    {
        configPath = args[++i];
    }
    else if (args[i] == "--no-web")
    {
        forceNoWeb = true;
    }
}

using var configStore = new ConfigStore(configPath);
var initialConfig = configStore.Current;
var webEnabled = initialConfig.WebUi.Enabled && !forceNoWeb;

if (!webEnabled)
{
    // Pure headless daemon mode (zero Web/Kestrel port opened).
    var hostBuilder = Host.CreateDefaultBuilder(args)
        .UseSystemd()
        .UseWindowsService()
        .ConfigureLogging(logging =>
        {
            logging.ClearProviders();
            logging.AddSimpleConsole(o =>
            {
                o.SingleLine = true;
                o.TimestampFormat = "HH:mm:ss ";
            });
            logging.SetMinimumLevel(LogLevel.Warning);
        })
        .ConfigureServices(services =>
        {
            services.AddHttpClient("ForwarderHttp");
            services.AddSingleton<HttpServerRegistry>();
            services.AddSingleton(configStore);
            services.AddSingleton<LogHub>();
            services.AddSingleton<SessionTracker>();
            services.AddSingleton<ForwardEngine>();
            services.AddHostedService<ForwarderHostedService>();
        });

    var host = hostBuilder.Build();
    Console.WriteLine($"[IoTForwarder] 无界面服务模式启动，配置文件：{configStore.ConfigPath}");
    await host.RunAsync();
    return;
}

// Web configuration + daemon mode.
var builder = WebApplication.CreateBuilder(args);
builder.Host.UseSystemd().UseWindowsService();
builder.Logging.ClearProviders();
builder.Logging.AddSimpleConsole(o =>
{
    o.SingleLine = true;
    o.TimestampFormat = "HH:mm:ss ";
});
builder.Logging.SetMinimumLevel(LogLevel.Warning);

builder.WebHost.ConfigureKestrel(options =>
{
    var ip = IPAddress.TryParse(initialConfig.WebUi.ListenIp, out var parsed) ? parsed : IPAddress.Loopback;
    options.Listen(ip, initialConfig.WebUi.Port);
});

builder.Services.ConfigureHttpJsonOptions(o =>
{
    o.SerializerOptions.PropertyNamingPolicy = JsonNamingPolicy.CamelCase;
    o.SerializerOptions.PropertyNameCaseInsensitive = true;
    o.SerializerOptions.WriteIndented = true;
});

builder.Services.AddHttpClient("ForwarderHttp");
builder.Services.AddSingleton<HttpServerRegistry>();
builder.Services.AddSingleton(configStore);
builder.Services.AddSingleton<LogHub>();
builder.Services.AddSingleton<SessionTracker>();
builder.Services.AddSingleton<ForwardEngine>();
builder.Services.AddHostedService<ForwarderHostedService>();

var app = builder.Build();

// Optional AccessToken auth for /api/*
app.Use(async (context, next) =>
{
    if (context.Request.Path.StartsWithSegments("/api"))
    {
        var token = configStore.Current.WebUi.AccessToken;
        if (!string.IsNullOrEmpty(token))
        {
            var provided = context.Request.Headers["X-Access-Token"].FirstOrDefault()
                           ?? context.Request.Query["token"].FirstOrDefault();
            if (!string.Equals(provided, token, StringComparison.Ordinal))
            {
                context.Response.StatusCode = StatusCodes.Status401Unauthorized;
                await context.Response.WriteAsJsonAsync(new { error = "需要有效的访问令牌 (AccessToken)" });
                return;
            }
        }
    }
    await next();
});

MapResource("/", "index.html", "text/html");
MapResource("/styles.css", "styles.css", "text/css");
MapResource("/app.js", "app.js", "text/javascript");
MapResource("/editor.js", "editor.js", "text/javascript");
MapResource("/visuals.js", "visuals.js", "text/javascript");

app.MapGet("/api/status", (ForwardEngine engine) =>
{
    return Results.Ok(new
    {
        configPath = configStore.ConfigPath,
        engine = engine.GetStatusSnapshot(),
        localIps = GetLocalIpv4Addresses()
    });
});

app.MapGet("/api/sessions", (SessionTracker tracker) => Results.Ok(tracker.GetSessions()));

app.MapPost("/api/sessions/disconnect", async (DisconnectSessionRequest req, SessionTracker tracker) =>
{
    var ok = await tracker.DisconnectAsync(req.RuleId, req.SessionKey);
    return Results.Ok(new { ok });
});

app.MapGet("/api/config", () => Results.Ok(new
{
    configPath = configStore.ConfigPath,
    config = configStore.Current
}));

app.MapPut("/api/config", async (ForwarderConfig newConfig, ForwardEngine engine) =>
{
    var oldWeb = configStore.Current.WebUi;
    var errors = configStore.Save(newConfig);
    if (errors.Count > 0)
    {
        return Results.BadRequest(new { ok = false, errors });
    }

    var webChanged = oldWeb.Enabled != newConfig.WebUi.Enabled
                     || !string.Equals(oldWeb.ListenIp, newConfig.WebUi.ListenIp, StringComparison.OrdinalIgnoreCase)
                     || oldWeb.Port != newConfig.WebUi.Port;

    try
    {
        await engine.ReloadAsync(newConfig);
        return Results.Ok(new
        {
            ok = true,
            message = webChanged
                ? "配置已保存并自动重启转发引擎（Web 管理端口/开关变更需重启进程生效）。"
                : "配置已保存，转发服务已自动重启生效。",
            restartProcessForWeb = webChanged
        });
    }
    catch (Exception ex)
    {
        return Results.BadRequest(new { ok = false, errors = new[] { ex.Message } });
    }
});

app.MapPost("/api/engine/reload", async (ForwardEngine engine) =>
{
    try
    {
        var cfg = configStore.LoadOrCreate();
        await engine.ReloadAsync(cfg);
        return Results.Ok(new { ok = true, message = "已重新加载配置并重启转发引擎。" });
    }
    catch (Exception ex)
    {
        return Results.BadRequest(new { ok = false, errors = new[] { ex.Message } });
    }
});

app.MapPost("/api/stats/reset", (SessionTracker tracker) =>
{
    tracker.ResetTotals();
    return Results.Ok(new { ok = true });
});

app.MapGet("/api/logs", (LogHub logs, int? limit, string? ruleId) =>
{
    return Results.Ok(logs.GetRecent(limit ?? 300, ruleId));
});

app.MapDelete("/api/logs", (LogHub logs) =>
{
    logs.Clear();
    return Results.Ok(new { ok = true });
});

// SSE requires one data line per event. The config file serializer indents JSON.
var streamJson = new JsonSerializerOptions(JsonSerializerDefaults.Web);
app.MapGet("/api/logs/stream", async (HttpContext ctx, LogHub logs) =>
{
    ctx.Response.Headers.ContentType = "text/event-stream; charset=utf-8";
    ctx.Response.Headers.CacheControl = "no-cache";
    ctx.Response.Headers.Connection = "keep-alive";

    var (subId, reader) = logs.Subscribe();
    try
    {
        await ctx.Response.Body.FlushAsync(ctx.RequestAborted);
        await foreach (var entry in reader.ReadAllAsync(ctx.RequestAborted))
        {
            var json = JsonSerializer.Serialize(entry, streamJson);
            await ctx.Response.WriteAsync($"data: {json}\n\n", ctx.RequestAborted);
            await ctx.Response.Body.FlushAsync(ctx.RequestAborted);
        }
    }
    catch (OperationCanceledException)
    {
        // Client disconnected.
    }
    finally
    {
        logs.Unsubscribe(subId);
    }
});

var displayIp = initialConfig.WebUi.ListenIp == "0.0.0.0" ? "127.0.0.1" : initialConfig.WebUi.ListenIp;
Console.WriteLine($"[IoTForwarder] Web 配置管理端：http://{displayIp}:{initialConfig.WebUi.Port}");
Console.WriteLine($"[IoTForwarder] 配置文件路径：{configStore.ConfigPath}");

await app.RunAsync();

void MapResource(string route, string file, string contentType)
{
    var asm = Assembly.GetExecutingAssembly();
    using var stream = asm.GetManifestResourceStream($"IoTForwarder.wwwroot.{file}")
        ?? throw new FileNotFoundException($"Missing Web UI resource: {file}");
    using var reader = new StreamReader(stream, Encoding.UTF8);
    var content = reader.ReadToEnd();
    app.MapGet(route, () => Results.Content(content, contentType, Encoding.UTF8));
}

static List<string> GetLocalIpv4Addresses()
{
    var result = new List<string> { "0.0.0.0", "127.0.0.1" };
    try
    {
        foreach (var nic in NetworkInterface.GetAllNetworkInterfaces())
        {
            if (nic.OperationalStatus != OperationalStatus.Up) continue;
            foreach (var ua in nic.GetIPProperties().UnicastAddresses)
            {
                if (ua.Address.AddressFamily == AddressFamily.InterNetwork)
                {
                    var ip = ua.Address.ToString();
                    if (!result.Contains(ip))
                    {
                        result.Add(ip);
                    }
                }
            }
        }
    }
    catch
    {
        // Ignore network enumeration issues.
    }
    return result;
}

internal sealed record DisconnectSessionRequest(string RuleId, string SessionKey);

internal sealed class ForwarderHostedService : IHostedService
{
    private readonly ConfigStore _store;
    private readonly ForwardEngine _engine;
    private readonly LogHub _logs;

    public ForwarderHostedService(ConfigStore store, ForwardEngine engine, LogHub logs)
    {
        _store = store;
        _engine = engine;
        _logs = logs;
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        _store.ConfigFileChanged += OnConfigFileChangedAsync;
        _store.StartWatching();

        try
        {
            await _engine.ReloadAsync(_store.Current, cancellationToken);
        }
        catch (Exception ex)
        {
            _logs.Error($"初始启动转发引擎存在错误（可通过修改配置文件或 Web 管理端修复）：{ex.Message}");
        }
    }

    private async Task OnConfigFileChangedAsync(ForwarderConfig newConfig)
    {
        _logs.Info("检测到配置文件变更，正在自动重启转发服务...");
        try
        {
            await _engine.ReloadAsync(newConfig);
        }
        catch (Exception ex)
        {
            _logs.Error($"配置文件热重载失败：{ex.Message}");
        }
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        _store.ConfigFileChanged -= OnConfigFileChangedAsync;
        await _engine.StopAsync();
    }
}
