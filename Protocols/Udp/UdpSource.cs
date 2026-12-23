using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using IoTForwarder.Config;
using IoTForwarder.Engine;

namespace IoTForwarder.Protocols.Udp;

public sealed class UdpSource : IProtocolSource
{
    private sealed class UdpPeer
    {
        public IPEndPoint EndPoint { get; init; } = null!;
        public DateTime LastActiveUtc;
    }

    private readonly ForwardRuleConfig _rule;
    private readonly SessionTracker _tracker;
    private readonly LogHub _logs;
    private readonly ConcurrentDictionary<string, UdpPeer> _peers = new();

    private UdpClient? _udp;
    private CancellationTokenSource? _cts;
    private Task? _recvTask;
    private Task? _cleanupTask;

    public event Func<ForwardMessage, Task>? MessageReceived;
    public event Func<string, Task>? SessionClosed;

    public UdpSource(ForwardRuleConfig rule, SessionTracker tracker, LogHub logs)
    {
        _rule = rule;
        _tracker = tracker;
        _logs = logs;
    }

    public Task StartAsync(CancellationToken ct)
    {
        var ip = IPAddress.Parse(_rule.Source.ListenIp);
        _udp = new UdpClient(new IPEndPoint(ip, _rule.Source.Port));

        _cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        _recvTask = Task.Run(() => ReceiveLoopAsync(_udp, _cts.Token), _cts.Token);
        _cleanupTask = Task.Run(() => CleanupLoopAsync(_cts.Token), _cts.Token);
        return Task.CompletedTask;
    }

    public async Task StopAsync(CancellationToken ct)
    {
        if (_cts != null)
        {
            try { _cts.Cancel(); } catch { }
        }

        try { _udp?.Close(); } catch { }
        _udp?.Dispose();
        _udp = null;

        if (_recvTask != null) { try { await _recvTask.ConfigureAwait(false); } catch { } }
        if (_cleanupTask != null) { try { await _cleanupTask.ConfigureAwait(false); } catch { } }

        foreach (var key in _peers.Keys.ToList())
        {
            _peers.TryRemove(key, out _);
            _tracker.Unregister(_rule.Id, key);
        }

        _cts?.Dispose();
        _cts = null;
    }

    public async Task SendReplyAsync(
        string sessionKey,
        ReadOnlyMemory<byte> payload,
        IReadOnlyDictionary<string, string>? metadata,
        CancellationToken ct)
    {
        var udp = _udp;
        if (udp == null || payload.Length == 0) return;

        if (sessionKey == "*")
        {
            foreach (var peer in _peers.Values)
            {
                await udp.SendAsync(payload, peer.EndPoint, ct).ConfigureAwait(false);
            }
            return;
        }

        if (_peers.TryGetValue(sessionKey, out var targetPeer))
        {
            targetPeer.LastActiveUtc = DateTime.UtcNow;
            await udp.SendAsync(payload, targetPeer.EndPoint, ct).ConfigureAwait(false);
        }
    }

    public async Task DisconnectSessionAsync(string sessionKey)
    {
        if (_peers.TryRemove(sessionKey, out _))
        {
            _tracker.Unregister(_rule.Id, sessionKey);
            if (SessionClosed != null)
            {
                try { await SessionClosed.Invoke(sessionKey).ConfigureAwait(false); } catch { }
            }
        }
    }

    private async Task ReceiveLoopAsync(UdpClient udp, CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            UdpReceiveResult result;
            try
            {
                result = await udp.ReceiveAsync(ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) { break; }
            catch (ObjectDisposedException) { break; }
            catch (SocketException ex) when (ct.IsCancellationRequested || ex.SocketErrorCode == SocketError.OperationAborted) { break; }
            catch (Exception ex)
            {
                _logs.Warn($"[{_rule.Name}] UDP 接收异常: {ex.Message}", _rule.Id);
                continue;
            }

            var remote = result.RemoteEndPoint;
            var sessionKey = $"udp-{remote}";
            var isNew = false;

            var peer = _peers.GetOrAdd(sessionKey, _ =>
            {
                isNew = true;
                return new UdpPeer { EndPoint = remote, LastActiveUtc = DateTime.UtcNow };
            });
            peer.LastActiveUtc = DateTime.UtcNow;

            if (isNew)
            {
                _tracker.Register(_rule.Id, _rule.Name, sessionKey, "UDP", remote.ToString(), () => DisconnectSessionAsync(sessionKey));
                _logs.Info($"[{_rule.Name}] 新 UDP 对端 {sessionKey}", _rule.Id);
            }

            var handler = MessageReceived;
            if (handler != null && result.Buffer.Length > 0)
            {
                var msg = new ForwardMessage
                {
                    RuleId = _rule.Id,
                    RuleName = _rule.Name,
                    SessionKey = sessionKey,
                    SourceProtocol = SourceProtocol.Udp,
                    SourceEndPoint = remote.ToString(),
                    Payload = result.Buffer
                };
                await handler.Invoke(msg).ConfigureAwait(false);
            }
        }
    }

    private async Task CleanupLoopAsync(CancellationToken ct)
    {
        var timeout = TimeSpan.FromSeconds(Math.Clamp(_rule.Source.UdpSessionTimeoutSec, 15, 3600));
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(TimeSpan.FromSeconds(10), ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) { break; }

            var now = DateTime.UtcNow;
            foreach (var kvp in _peers)
            {
                if (now - kvp.Value.LastActiveUtc > timeout)
                {
                    await DisconnectSessionAsync(kvp.Key).ConfigureAwait(false);
                }
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        await StopAsync(CancellationToken.None).ConfigureAwait(false);
    }
}
