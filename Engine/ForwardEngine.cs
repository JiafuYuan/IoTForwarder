using IoTForwarder.Config;
using IoTForwarder.Protocols.Http;
using IoTForwarder.Protocols.Mqtt;
using IoTForwarder.Protocols.Tcp;
using IoTForwarder.Protocols.Udp;

namespace IoTForwarder.Engine;

public sealed class RuleStatusSnapshot
{
    public string Id { get; init; } = string.Empty;
    public string Name { get; init; } = string.Empty;
    public bool Enabled { get; init; }
    public bool Running { get; init; }
    public string SourceSummary { get; init; } = string.Empty;
    public int TargetCount { get; init; }
    public string? LastError { get; init; }
}

public sealed class EngineStatusSnapshot
{
    public bool IsRunning { get; init; }
    public string? StartedAt { get; init; }
    public string? LastReloadAt { get; init; }
    public string? LastError { get; init; }
    public StatsSnapshot Stats { get; init; } = new();
    public List<RuleStatusSnapshot> Rules { get; init; } = new();
}

public sealed class ForwardEngine : IAsyncDisposable
{
    private readonly SemaphoreSlim _reloadLock = new(1, 1);
    private readonly object _statusLock = new();
    private readonly List<RuleRunner> _runners = new();
    private readonly Dictionary<string, string> _ruleErrors = new(StringComparer.OrdinalIgnoreCase);
    private readonly IHttpClientFactory _httpClientFactory;
    private readonly HttpServerRegistry _httpServerRegistry;
    private readonly SessionTracker _tracker;
    private readonly LogHub _logs;

    private ForwarderConfig _activeConfig = ForwarderConfig.CreateDefault();
    private CancellationTokenSource? _engineCts;
    private DateTime? _startedAt;
    private DateTime? _lastReloadAt;
    private string? _lastError;

    public bool IsRunning { get; private set; }
    public SessionTracker Tracker => _tracker;
    public LogHub Logs => _logs;

    public ForwardEngine(
        IHttpClientFactory httpClientFactory,
        HttpServerRegistry httpServerRegistry,
        SessionTracker tracker,
        LogHub logs)
    {
        _httpClientFactory = httpClientFactory;
        _httpServerRegistry = httpServerRegistry;
        _tracker = tracker;
        _logs = logs;
    }

    public async Task ReloadAsync(ForwarderConfig config, CancellationToken ct = default)
    {
        await _reloadLock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            config.Normalize();
            var errors = ConfigValidator.Validate(config);
            if (errors.Count > 0)
            {
                var msg = string.Join("；", errors);
                lock (_statusLock) _lastError = msg;
                _logs.Error($"配置校验失败，取消重启：{msg}");
                throw new InvalidOperationException(msg);
            }

            _logs.Info("正在重启转发引擎以应用新配置...");
            await StopInternalAsync().ConfigureAwait(false);

            lock (_statusLock)
            {
                _activeConfig = config;
                _ruleErrors.Clear();
            }
            _logs.Configure(config.Logging);

            _engineCts = new CancellationTokenSource();
            var startErrors = new List<string>();

            foreach (var rule in config.Rules.Where(r => r.Enabled))
            {
                RuleRunner? runner = null;
                try
                {
                    runner = await BuildRunnerAsync(rule).ConfigureAwait(false);
                    await runner.StartAsync(_engineCts.Token).ConfigureAwait(false);
                    lock (_statusLock) _runners.Add(runner);
                }
                catch (Exception ex)
                {
                    startErrors.Add($"[{rule.Name}] {ex.Message}");
                    lock (_statusLock) _ruleErrors[rule.Id] = ex.Message;
                    if (runner != null)
                    {
                        try { await runner.DisposeAsync().ConfigureAwait(false); } catch { }
                    }
                }
            }

            lock (_statusLock)
            {
                IsRunning = true;
                _startedAt ??= DateTime.Now;
                _lastReloadAt = DateTime.Now;
                _lastError = startErrors.Count > 0 ? string.Join("；", startErrors) : null;
            }

            _logs.Info($"转发引擎已就绪：已运行 {_runners.Count}/{config.Rules.Count(r => r.Enabled)} 条启用规则。");
        }
        finally
        {
            _reloadLock.Release();
        }
    }

    public async Task StopAsync()
    {
        await _reloadLock.WaitAsync().ConfigureAwait(false);
        try
        {
            await StopInternalAsync().ConfigureAwait(false);
            _logs.Info("转发引擎已全部停止。");
        }
        finally
        {
            _reloadLock.Release();
        }
    }

    private async Task StopInternalAsync()
    {
        RuleRunner[] runners;
        lock (_statusLock)
        {
            IsRunning = false;
            runners = _runners.ToArray();
        }
        if (_engineCts != null)
        {
            try { _engineCts.Cancel(); } catch { }
        }

        foreach (var runner in runners)
        {
            try
            {
                await runner.DisposeAsync().ConfigureAwait(false);
            }
            catch
            {
                // Ignore runner shutdown errors.
            }
        }

        lock (_statusLock) _runners.Clear();
        _engineCts?.Dispose();
        _engineCts = null;
    }

    private async Task<RuleRunner> BuildRunnerAsync(ForwardRuleConfig rule)
    {
        IProtocolSource source = rule.Source.Protocol switch
        {
            SourceProtocol.TcpServer => new TcpServerSource(rule, _tracker, _logs),
            SourceProtocol.Udp => new UdpSource(rule, _tracker, _logs),
            SourceProtocol.HttpServer => new HttpServerSource(rule, _httpServerRegistry, _tracker, _logs),
            SourceProtocol.Mqtt => new MqttSource(rule, _tracker, _logs),
            SourceProtocol.MqttBroker => new MqttBrokerSource(rule, _tracker, _logs),
            _ => throw new NotSupportedException($"不支持的入口协议: {rule.Source.Protocol}")
        };

        var targets = new List<IProtocolTarget>();
        try
        {
            foreach (var t in rule.Targets.Where(x => x.Enabled))
            {
                IProtocolTarget target = t.Protocol switch
                {
                    TargetProtocol.TcpClient => new TcpClientTarget(rule, t, _logs),
                    TargetProtocol.Udp => new UdpTarget(rule, t, _logs),
                    TargetProtocol.HttpWebhook => new HttpWebhookTarget(rule, t, _httpClientFactory, _logs),
                    TargetProtocol.Mqtt => new MqttTarget(rule, t, _logs),
                    _ => throw new NotSupportedException($"不支持的目标协议: {t.Protocol}")
                };
                targets.Add(target);
            }

            return new RuleRunner(rule, source, targets, _tracker, _logs, () => _activeConfig.Logging);
        }
        catch
        {
            foreach (var target in targets)
            {
                try { await target.DisposeAsync().ConfigureAwait(false); } catch { }
            }
            try { await source.DisposeAsync().ConfigureAwait(false); } catch { }
            throw;
        }
    }

    public EngineStatusSnapshot GetStatusSnapshot()
    {
        lock (_statusLock)
        {
            var runnerMap = _runners.ToDictionary(r => r.RuleId, StringComparer.OrdinalIgnoreCase);
            var ruleStatuses = _activeConfig.Rules.Where(r => r != null).Select(r =>
            {
                runnerMap.TryGetValue(r.Id, out var runner);
                return new RuleStatusSnapshot
                {
                    Id = r.Id,
                    Name = r.Name,
                    Enabled = r.Enabled,
                    Running = runner?.IsRunning == true,
                    SourceSummary = r.Source.Summary,
                    TargetCount = r.Targets.Count(t => t != null && t.Enabled),
                    LastError = runner?.LastError ?? _ruleErrors.GetValueOrDefault(r.Id)
                };
            }).ToList();

            return new EngineStatusSnapshot
            {
                IsRunning = IsRunning,
                StartedAt = _startedAt?.ToString("yyyy-MM-dd HH:mm:ss"),
                LastReloadAt = _lastReloadAt?.ToString("yyyy-MM-dd HH:mm:ss"),
                LastError = _lastError,
                Stats = _tracker.GetStats(),
                Rules = ruleStatuses
            };
        }
    }

    public async ValueTask DisposeAsync()
    {
        await StopAsync().ConfigureAwait(false);
        _reloadLock.Dispose();
    }
}
