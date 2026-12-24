using System.Buffers;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using IoTForwarder.Config;
using IoTForwarder.Engine;

namespace IoTForwarder.Protocols.Tcp;

internal static class TcpSocketTuning
{
    public static void Configure(TcpClient client)
    {
        try
        {
            client.NoDelay = true;
            var sock = client.Client;
            sock.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.KeepAlive, true);
            sock.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveTime, 30);
            sock.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveInterval, 5);
            sock.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveRetryCount, 3);
        }
        catch
        {
            // Some platforms/sockets may not support all keep-alive options.
        }
    }
}

public sealed class TcpServerSource : IProtocolSource
{
    private sealed class ClientSession : IDisposable
    {
        public string SessionKey { get; }
        public string RemoteEndPoint { get; }
        public TcpClient Client { get; }
        public NetworkStream Stream { get; }
        public SemaphoreSlim WriteLock { get; } = new(1, 1);
        public Task ReadTask { get; set; } = Task.CompletedTask;
        private int _closed;

        public ClientSession(string sessionKey, string remoteEndPoint, TcpClient client)
        {
            SessionKey = sessionKey;
            RemoteEndPoint = remoteEndPoint;
            Client = client;
            Stream = client.GetStream();
        }

        public void Close()
        {
            if (Interlocked.Exchange(ref _closed, 1) != 0) return;
            try { Client.Close(); } catch { }
        }

        public void Dispose()
        {
            Close();
            Client.Dispose();
            // Replies may still be unwinding after the socket is closed.
        }
    }

    private const int BufferSize = 16384;
    private const int MaxFrameBytes = 1024 * 1024;

    private readonly ForwardRuleConfig _rule;
    private readonly SessionTracker _tracker;
    private readonly LogHub _logs;
    private readonly ConcurrentDictionary<string, ClientSession> _clients = new();

    private TcpListener? _listener;
    private CancellationTokenSource? _cts;
    private Task? _acceptTask;
    private int _nextId;

    public event Func<ForwardMessage, Task>? MessageReceived;
    public event Func<string, Task>? SessionClosed;

    public TcpServerSource(ForwardRuleConfig rule, SessionTracker tracker, LogHub logs)
    {
        _rule = rule;
        _tracker = tracker;
        _logs = logs;
    }

    public Task StartAsync(CancellationToken ct)
    {
        var ip = IPAddress.Parse(_rule.Source.ListenIp);
        _listener = new TcpListener(ip, _rule.Source.Port);
        _listener.Start();

        _cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        _acceptTask = Task.Run(() => AcceptLoopAsync(_listener, _cts.Token), _cts.Token);
        return Task.CompletedTask;
    }

    public async Task StopAsync(CancellationToken ct)
    {
        if (_cts != null)
        {
            try { _cts.Cancel(); } catch { }
        }

        try { _listener?.Stop(); } catch { }

        if (_acceptTask != null)
        {
            try { await _acceptTask.ConfigureAwait(false); } catch { }
        }

        var sessions = _clients.Values.ToArray();
        foreach (var session in sessions)
        {
            session.Close();
        }
        await Task.WhenAll(sessions.Select(session => session.ReadTask)).ConfigureAwait(false);

        _cts?.Dispose();
        _cts = null;
        _listener = null;
        _acceptTask = null;
    }

    public async Task SendReplyAsync(
        string sessionKey,
        ReadOnlyMemory<byte> payload,
        IReadOnlyDictionary<string, string>? metadata,
        CancellationToken ct)
    {
        if (sessionKey == "*")
        {
            foreach (var session in _clients.Values)
            {
                await WriteToSessionAsync(session, payload, ct).ConfigureAwait(false);
            }
            return;
        }

        if (_clients.TryGetValue(sessionKey, out var targetSession))
        {
            await WriteToSessionAsync(targetSession, payload, ct).ConfigureAwait(false);
        }
    }

    public Task DisconnectSessionAsync(string sessionKey)
    {
        if (_clients.TryGetValue(sessionKey, out var session))
        {
            _logs.Info($"[{_rule.Name}] 手动断开 TCP 会话 {sessionKey} ({session.RemoteEndPoint})", _rule.Id);
            session.Close();
        }
        return Task.CompletedTask;
    }

    private async Task WriteToSessionAsync(ClientSession session, ReadOnlyMemory<byte> payload, CancellationToken ct)
    {
        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeoutCts.CancelAfter(5000);
        await session.WriteLock.WaitAsync(timeoutCts.Token).ConfigureAwait(false);
        try
        {
            await session.Stream.WriteAsync(payload, timeoutCts.Token).ConfigureAwait(false);
        }
        catch
        {
            session.Close();
            throw;
        }
        finally
        {
            session.WriteLock.Release();
        }
    }

    private async Task AcceptLoopAsync(TcpListener listener, CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            TcpClient client;
            try
            {
                client = await listener.AcceptTcpClientAsync(ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) { break; }
            catch (ObjectDisposedException) { break; }
            catch (SocketException ex) when (ct.IsCancellationRequested || ex.SocketErrorCode == SocketError.OperationAborted) { break; }
            catch (Exception ex)
            {
                _logs.Warn($"[{_rule.Name}] TCP Accept 异常: {ex.Message}", _rule.Id);
                continue;
            }

            TcpSocketTuning.Configure(client);
            var id = Interlocked.Increment(ref _nextId);
            var sessionKey = $"tcp-{id}";
            var remote = client.Client.RemoteEndPoint?.ToString() ?? "unknown";
            var session = new ClientSession(sessionKey, remote, client);
            _clients[sessionKey] = session;

            _tracker.Register(_rule.Id, _rule.Name, sessionKey, "TCP", remote, () => DisconnectSessionAsync(sessionKey));
            _logs.Info($"[{_rule.Name}] 新 TCP 连接 {sessionKey}: {remote}", _rule.Id);

            session.ReadTask = ReadLoopAsync(session, ct);
        }
    }

    private async Task ReadLoopAsync(ClientSession session, CancellationToken ct)
    {
        var buffer = ArrayPool<byte>.Shared.Rent(BufferSize);
        var framing = _rule.Source.Framing;
        var idleMs = Math.Clamp(_rule.Source.IdleTimeoutMs, 10, 5000);
        using var accumulator = new MemoryStream();

        try
        {
            while (!ct.IsCancellationRequested)
            {
                int bytesRead;
                if (framing == TcpFramingMode.IdleTimeout && accumulator.Length > 0)
                {
                    using var idleCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                    idleCts.CancelAfter(idleMs);
                    try
                    {
                        bytesRead = await session.Stream.ReadAsync(buffer.AsMemory(0, BufferSize), idleCts.Token).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (!ct.IsCancellationRequested)
                    {
                        await EmitPayloadAsync(session, accumulator.ToArray()).ConfigureAwait(false);
                        accumulator.SetLength(0);
                        continue;
                    }
                }
                else
                {
                    bytesRead = await session.Stream.ReadAsync(buffer.AsMemory(0, BufferSize), ct).ConfigureAwait(false);
                }

                if (bytesRead == 0)
                {
                    if (accumulator.Length > 0)
                    {
                        await EmitPayloadAsync(session, accumulator.ToArray()).ConfigureAwait(false);
                        accumulator.SetLength(0);
                    }
                    break;
                }

                if (framing == TcpFramingMode.None)
                {
                    var payload = new byte[bytesRead];
                    Buffer.BlockCopy(buffer, 0, payload, 0, bytesRead);
                    await EmitPayloadAsync(session, payload).ConfigureAwait(false);
                }
                else if (framing == TcpFramingMode.Line)
                {
                    var offset = 0;
                    while (offset < bytesRead)
                    {
                        var available = Math.Min(bytesRead - offset, MaxFrameBytes - (int)accumulator.Length);
                        var newline = Array.IndexOf(buffer, (byte)'\n', offset, available);
                        var count = newline >= 0 ? newline - offset + 1 : available;
                        accumulator.Write(buffer, offset, count);
                        offset += count;
                        if (newline >= 0 || accumulator.Length >= MaxFrameBytes)
                        {
                            await EmitPayloadAsync(session, accumulator.ToArray()).ConfigureAwait(false);
                            accumulator.SetLength(0);
                        }
                    }
                }
                else // IdleTimeout
                {
                    accumulator.Write(buffer, 0, bytesRead);
                    if (accumulator.Length >= MaxFrameBytes)
                    {
                        await EmitPayloadAsync(session, accumulator.ToArray()).ConfigureAwait(false);
                        accumulator.SetLength(0);
                    }
                }
            }
        }
        catch (OperationCanceledException) { }
        catch (IOException) { }
        catch (ObjectDisposedException) { }
        catch (Exception ex)
        {
            _logs.Warn($"[{_rule.Name}] TCP 会话 {session.SessionKey} 读取中断: {ex.Message}", _rule.Id);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
            _tracker.Unregister(_rule.Id, session.SessionKey);
            session.Dispose();

            _logs.Info($"[{_rule.Name}] TCP 会话已关闭 {session.SessionKey} ({session.RemoteEndPoint})", _rule.Id);
            if (SessionClosed != null)
            {
                try { await SessionClosed.Invoke(session.SessionKey).ConfigureAwait(false); } catch { }
            }
            _clients.TryRemove(session.SessionKey, out _);
        }
    }

    private async Task EmitPayloadAsync(ClientSession session, byte[] payload)
    {
        var handler = MessageReceived;
        if (handler == null || payload.Length == 0) return;

        var msg = new ForwardMessage
        {
            RuleId = _rule.Id,
            RuleName = _rule.Name,
            SessionKey = session.SessionKey,
            SourceProtocol = SourceProtocol.TcpServer,
            SourceEndPoint = session.RemoteEndPoint,
            Payload = payload
        };
        await handler.Invoke(msg).ConfigureAwait(false);
    }

    public async ValueTask DisposeAsync()
    {
        await StopAsync(CancellationToken.None).ConfigureAwait(false);
    }
}
