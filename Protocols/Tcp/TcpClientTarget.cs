using System.Buffers;
using System.Collections.Concurrent;
using System.Net.Sockets;
using IoTForwarder.Config;
using IoTForwarder.Engine;

namespace IoTForwarder.Protocols.Tcp;

public sealed class TcpClientTarget : IProtocolTarget
{
    private sealed class UpstreamConn : IDisposable
    {
        public string SessionKey { get; }
        public TcpClient Client { get; }
        public NetworkStream Stream { get; }
        public SemaphoreSlim WriteLock { get; } = new(1, 1);
        public CancellationTokenSource Cts { get; }
        private int _closed;

        public bool IsAlive => Volatile.Read(ref _closed) == 0;

        public UpstreamConn(string sessionKey, TcpClient client, CancellationToken parentToken)
        {
            SessionKey = sessionKey;
            Client = client;
            Stream = client.GetStream();
            Cts = CancellationTokenSource.CreateLinkedTokenSource(parentToken);
        }

        public void Close()
        {
            if (Interlocked.Exchange(ref _closed, 1) != 0) return;
            try { Cts.Cancel(); } catch { }
            try { Client.Close(); } catch { }
        }

        public void Dispose()
        {
            Close();
            Client.Dispose();
            Cts.Dispose();
            WriteLock.Dispose();
        }
    }

    private const int BufferSize = 16384;

    private readonly ForwardRuleConfig _rule;
    private readonly TargetEndpointConfig _config;
    private readonly LogHub _logs;
    private readonly ConcurrentDictionary<string, UpstreamConn> _connections = new();
    private readonly ConcurrentDictionary<string, SemaphoreSlim> _connectLocks = new();
    private CancellationTokenSource? _cts;

    public string TargetId => _config.Id;
    public string TargetName => _config.Name;
    public bool AllowReply => _config.AllowReply;
    public int QueueCapacity => _config.QueueCapacity;

    public event Func<string, byte[], IReadOnlyDictionary<string, string>?, Task>? ReplyReceived;

    public TcpClientTarget(ForwardRuleConfig rule, TargetEndpointConfig config, LogHub logs)
    {
        _rule = rule;
        _config = config;
        _logs = logs;
    }

    public Task StartAsync(CancellationToken ct)
    {
        _cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken ct)
    {
        if (_cts != null)
        {
            try { _cts.Cancel(); } catch { }
        }

        foreach (var kvp in _connections)
        {
            if (_connections.TryRemove(kvp.Key, out var conn))
            {
                conn.Dispose();
            }
        }

        foreach (var kvp in _connectLocks)
        {
            if (_connectLocks.TryRemove(kvp.Key, out var sem))
            {
                sem.Dispose();
            }
        }

        _cts?.Dispose();
        _cts = null;
        return Task.CompletedTask;
    }

    public async Task SendAsync(ForwardMessage message, CancellationToken ct)
    {
        var token = _cts?.Token ?? ct;
        var conn = await GetOrConnectAsync(message.SessionKey, token).ConfigureAwait(false);
        if (conn == null) return;

        var (body, _) = PayloadCodec.EncodeForTarget(message, _config.PayloadFormat);
        if (body.Length == 0) return;

        using var writeCts = CancellationTokenSource.CreateLinkedTokenSource(token, ct);
        writeCts.CancelAfter(_config.WriteTimeoutMs);

        await conn.WriteLock.WaitAsync(writeCts.Token).ConfigureAwait(false);
        try
        {
            await conn.Stream.WriteAsync(body, writeCts.Token).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _logs.Warn($"[{_rule.Name}] TCP 目标 [{_config.Name}] ({_config.Host}:{_config.Port}) 写入失败，断开重连: {ex.Message}", _rule.Id);
            RemoveAndDispose(message.SessionKey, conn);
            throw;
        }
        finally
        {
            conn.WriteLock.Release();
        }
    }

    public Task NotifySessionClosedAsync(string sessionKey)
    {
        if (_connections.TryRemove(sessionKey, out var conn))
        {
            conn.Dispose();
        }
        if (_connectLocks.TryRemove(sessionKey, out var sem))
        {
            sem.Dispose();
        }
        return Task.CompletedTask;
    }

    private async Task<UpstreamConn?> GetOrConnectAsync(string sessionKey, CancellationToken ct)
    {
        if (_connections.TryGetValue(sessionKey, out var existing) && existing.IsAlive)
        {
            return existing;
        }

        var sem = _connectLocks.GetOrAdd(sessionKey, _ => new SemaphoreSlim(1, 1));
        await sem.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (_connections.TryGetValue(sessionKey, out existing) && existing.IsAlive)
            {
                return existing;
            }

            var client = new TcpClient();
            TcpSocketTuning.Configure(client);

            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            timeoutCts.CancelAfter(_config.ConnectTimeoutMs);

            try
            {
                await client.ConnectAsync(_config.Host, _config.Port, timeoutCts.Token).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                client.Dispose();
                _logs.Warn($"[{_rule.Name}] 连接 TCP 目标 [{_config.Name}] ({_config.Host}:{_config.Port}) 失败: {ex.Message}", _rule.Id);
                return null;
            }

            var conn = new UpstreamConn(sessionKey, client, ct);
            _connections[sessionKey] = conn;
            _logs.Info($"[{_rule.Name}] 会话 {sessionKey} 已连接 TCP 目标 [{_config.Name}] ({_config.Host}:{_config.Port})", _rule.Id);

            if (_config.AllowReply)
            {
                _ = Task.Run(() => ReadRepliesLoopAsync(conn), conn.Cts.Token);
            }

            return conn;
        }
        finally
        {
            sem.Release();
        }
    }

    private async Task ReadRepliesLoopAsync(UpstreamConn conn)
    {
        var buffer = ArrayPool<byte>.Shared.Rent(BufferSize);
        try
        {
            var ct = conn.Cts.Token;
            while (!ct.IsCancellationRequested && conn.IsAlive)
            {
                var bytesRead = await conn.Stream.ReadAsync(buffer.AsMemory(0, BufferSize), ct).ConfigureAwait(false);
                if (bytesRead == 0)
                {
                    break;
                }

                var handler = ReplyReceived;
                if (handler != null)
                {
                    var payload = new byte[bytesRead];
                    Buffer.BlockCopy(buffer, 0, payload, 0, bytesRead);
                    await handler.Invoke(conn.SessionKey, payload, null).ConfigureAwait(false);
                }
            }
        }
        catch (OperationCanceledException) { }
        catch (IOException) { }
        catch (ObjectDisposedException) { }
        catch (Exception ex)
        {
            _logs.Warn($"[{_rule.Name}] TCP 目标 [{_config.Name}] 回传读取中断: {ex.Message}", _rule.Id);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
            RemoveAndDispose(conn.SessionKey, conn);
        }
    }

    private void RemoveAndDispose(string sessionKey, UpstreamConn conn)
    {
        if (_connections.TryGetValue(sessionKey, out var current) && ReferenceEquals(current, conn))
        {
            _connections.TryRemove(sessionKey, out _);
        }
        conn.Dispose();
    }

    public async ValueTask DisposeAsync()
    {
        await StopAsync(CancellationToken.None).ConfigureAwait(false);
    }
}
