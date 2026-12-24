using System.Collections.Concurrent;
using System.Threading.Channels;
using IoTForwarder.Config;

namespace IoTForwarder.Engine;

public sealed class RuleRunner : IAsyncDisposable
{
    private readonly record struct TargetWorkItem(ForwardMessage? Message, string? CloseSessionKey);

    private sealed class TargetPipeline : IAsyncDisposable
    {
        public IProtocolTarget Target { get; }
        public Channel<TargetWorkItem> Queue { get; }
        public Channel<bool> Wake { get; } = Channel.CreateBounded<bool>(new BoundedChannelOptions(1)
        {
            FullMode = BoundedChannelFullMode.DropWrite,
            SingleReader = true
        });
        public Task? WorkerTask { get; set; }
        public ConcurrentQueue<string> DroppedClosures { get; } = new();
        public long DroppedCount;

        public TargetPipeline(IProtocolTarget target, Action<long> onMessageDropped)
        {
            Target = target;
            Queue = Channel.CreateBounded<TargetWorkItem>(new BoundedChannelOptions(target.QueueCapacity)
            {
                FullMode = BoundedChannelFullMode.DropOldest,
                SingleReader = true
            }, item =>
            {
                if (item.CloseSessionKey != null)
                {
                    DroppedClosures.Enqueue(item.CloseSessionKey);
                }
                else
                {
                    onMessageDropped(Interlocked.Increment(ref DroppedCount));
                }
            });
        }

        public void Enqueue(TargetWorkItem item)
        {
            if (Queue.Writer.TryWrite(item)) Wake.Writer.TryWrite(true);
        }

        public async ValueTask DisposeAsync()
        {
            Queue.Writer.TryComplete();
            Wake.Writer.TryComplete();
            if (WorkerTask != null)
            {
                try { await WorkerTask.ConfigureAwait(false); } catch { }
            }
            await Target.DisposeAsync().ConfigureAwait(false);
        }
    }

    private readonly ForwardRuleConfig _rule;
    private readonly IProtocolSource _source;
    private readonly List<TargetPipeline> _targets;
    private readonly SessionTracker _tracker;
    private readonly LogHub _logs;
    private readonly Func<LoggingConfig> _loggingProvider;
    private CancellationTokenSource? _cts;

    public string RuleId => _rule.Id;
    public string RuleName => _rule.Name;
    public bool IsRunning { get; private set; }
    public string? LastError { get; private set; }

    public RuleRunner(
        ForwardRuleConfig rule,
        IProtocolSource source,
        IEnumerable<IProtocolTarget> targets,
        SessionTracker tracker,
        LogHub logs,
        Func<LoggingConfig> loggingProvider)
    {
        _rule = rule;
        _source = source;
        _tracker = tracker;
        _logs = logs;
        _loggingProvider = loggingProvider;
        _targets = targets.Select(t => new TargetPipeline(t, dropped =>
        {
            if (dropped == 1 || dropped % 100 == 0)
            {
                _logs.Warn($"[{_rule.Name}] 目标 [{t.TargetName}] 发送队列已满，累计丢弃 {dropped} 条消息。", _rule.Id);
            }
        })).ToList();
    }

    public async Task StartAsync(CancellationToken ct)
    {
        if (IsRunning) return;

        _cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var token = _cts.Token;

        _source.MessageReceived += OnSourceMessageAsync;
        _source.SessionClosed += OnSourceSessionClosedAsync;

        foreach (var pipeline in _targets)
        {
            var target = pipeline.Target;
            if (target.AllowReply)
            {
                target.ReplyReceived += (sessionKey, payload, metadata) =>
                    OnTargetReplyAsync(target, sessionKey, payload, metadata, token);
            }

            try
            {
                await target.StartAsync(token).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                _logs.Warn($"[{_rule.Name}] 目标 [{target.TargetName}] 启动异常（将在运行时重试）: {ex.Message}", _rule.Id);
            }

            pipeline.WorkerTask = Task.Run(() => RunTargetWorkerAsync(pipeline, token), token);
        }

        try
        {
            await _source.StartAsync(token).ConfigureAwait(false);
            IsRunning = true;
            LastError = null;
            var targetSummary = string.Join(", ", _rule.Targets.Where(t => t.Enabled).Select(t => $"{t.Name}({t.Summary})"));
            _logs.Info($"[{_rule.Name}] 规则已启动: {_rule.Source.Summary} -> [{targetSummary}]", _rule.Id);
        }
        catch (Exception ex)
        {
            LastError = ex.Message;
            _logs.Error($"[{_rule.Name}] 入口启动失败 ({_rule.Source.Summary}): {ex.Message}", _rule.Id);
            await StopAsync(CancellationToken.None).ConfigureAwait(false);
            throw;
        }
    }

    public async Task StopAsync(CancellationToken ct)
    {
        if (_cts == null) return;

        IsRunning = false;
        _source.MessageReceived -= OnSourceMessageAsync;
        _source.SessionClosed -= OnSourceSessionClosedAsync;

        try { _cts.Cancel(); } catch { }

        try { await _source.StopAsync(ct).ConfigureAwait(false); } catch { }

        foreach (var pipeline in _targets)
        {
            pipeline.Queue.Writer.TryComplete();
            pipeline.Wake.Writer.TryComplete();
            if (pipeline.WorkerTask != null)
            {
                try { await pipeline.WorkerTask.ConfigureAwait(false); } catch { }
            }
            try { await pipeline.Target.StopAsync(ct).ConfigureAwait(false); } catch { }
        }

        _tracker.ClearRule(_rule.Id);
        _cts.Dispose();
        _cts = null;
        _logs.Info($"[{_rule.Name}] 规则已停止。", _rule.Id);
    }

    private Task OnSourceMessageAsync(ForwardMessage msg)
    {
        _tracker.AddBytesIn(_rule.Id, msg.SessionKey, msg.Payload.Length);

        var logCfg = _loggingProvider();
        if (logCfg.LogPayload)
        {
            var formatted = PayloadCodec.FormatForLog(msg.Payload, logCfg.HexDisplay, logCfg.MaxDisplayBytes);
            _logs.Data($"[{_rule.Name}] [{msg.SessionKey}] 入口 -> 目标 ({msg.Payload.Length} B): {formatted}", _rule.Id);
        }

        foreach (var pipeline in _targets)
        {
            pipeline.Enqueue(new TargetWorkItem(msg, null));
        }

        return Task.CompletedTask;
    }

    private Task OnSourceSessionClosedAsync(string sessionKey)
    {
        foreach (var pipeline in _targets)
        {
            pipeline.Enqueue(new TargetWorkItem(null, sessionKey));
        }
        return Task.CompletedTask;
    }

    private async Task RunTargetWorkerAsync(TargetPipeline pipeline, CancellationToken ct)
    {
        try
        {
            await foreach (var _ in pipeline.Wake.Reader.ReadAllAsync(ct).ConfigureAwait(false))
            {
                while (pipeline.Queue.Reader.TryRead(out var item))
                {
                    while (pipeline.DroppedClosures.TryDequeue(out var closedSession))
                    {
                        try { await pipeline.Target.NotifySessionClosedAsync(closedSession).ConfigureAwait(false); } catch { }
                    }
                    if (item.CloseSessionKey != null)
                    {
                        try
                        {
                            await pipeline.Target.NotifySessionClosedAsync(item.CloseSessionKey).ConfigureAwait(false);
                        }
                        catch
                        {
                            // Ignore target cleanup errors.
                        }
                        continue;
                    }

                    if (item.Message == null) continue;

                    try
                    {
                        await pipeline.Target.SendAsync(item.Message, ct).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (ct.IsCancellationRequested)
                    {
                        break;
                    }
                    catch (Exception ex)
                    {
                        _logs.Warn($"[{_rule.Name}] 转发至 [{pipeline.Target.TargetName}] 失败: {ex.Message}", _rule.Id);
                    }
                }
                while (pipeline.DroppedClosures.TryDequeue(out var closedSession))
                {
                    try { await pipeline.Target.NotifySessionClosedAsync(closedSession).ConfigureAwait(false); } catch { }
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Normal shutdown.
        }
    }

    private async Task OnTargetReplyAsync(
        IProtocolTarget target,
        string sessionKey,
        byte[] payload,
        IReadOnlyDictionary<string, string>? metadata,
        CancellationToken ct)
    {
        if (ct.IsCancellationRequested || payload.Length == 0) return;

        try
        {
            await _source.SendReplyAsync(sessionKey, payload, metadata, ct).ConfigureAwait(false);
            _tracker.AddBytesOut(_rule.Id, sessionKey, payload.Length);

            var logCfg = _loggingProvider();
            if (logCfg.LogPayload)
            {
                var formatted = PayloadCodec.FormatForLog(payload, logCfg.HexDisplay, logCfg.MaxDisplayBytes);
                _logs.Data($"[{_rule.Name}] [{sessionKey}] 目标[{target.TargetName}] -> 入口 ({payload.Length} B): {formatted}", _rule.Id);
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Normal shutdown.
        }
        catch (Exception ex)
        {
            _logs.Warn($"[{_rule.Name}] 目标 [{target.TargetName}] 回传至 [{sessionKey}] 失败: {ex.Message}", _rule.Id);
        }
    }

    public async ValueTask DisposeAsync()
    {
        await StopAsync(CancellationToken.None).ConfigureAwait(false);
        await _source.DisposeAsync().ConfigureAwait(false);
        foreach (var pipeline in _targets)
        {
            await pipeline.DisposeAsync().ConfigureAwait(false);
        }
    }
}
