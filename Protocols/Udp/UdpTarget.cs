using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using IoTForwarder.Config;
using IoTForwarder.Engine;

namespace IoTForwarder.Protocols.Udp;

public sealed class UdpTarget : IProtocolTarget
{
    private sealed class UdpChannel : IDisposable
    {
        public string SessionKey { get; }
        public UdpClient Client { get; }
        public CancellationTokenSource Cts { get; }
        public CancellationToken Token { get; }
        private int _disposed;

        public UdpChannel(string sessionKey, IPEndPoint endpoint, CancellationToken parentToken)
        {
            SessionKey = sessionKey;
            Client = new UdpClient(endpoint.AddressFamily);
            Client.Connect(endpoint);
            Cts = CancellationTokenSource.CreateLinkedTokenSource(parentToken);
            Token = Cts.Token;
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
            try { Cts.Cancel(); } catch { }
            try { Client.Close(); } catch { }
            Client.Dispose();
            Cts.Dispose();
        }
    }

    private readonly ForwardRuleConfig _rule;
    private readonly TargetEndpointConfig _config;
    private readonly LogHub _logs;
    private readonly ConcurrentDictionary<string, UdpChannel> _channels = new();
    private CancellationTokenSource? _cts;
    private IPEndPoint? _targetEndPoint;

    public string TargetId => _config.Id;
    public string TargetName => _config.Name;
    public bool AllowReply => _config.AllowReply;
    public int QueueCapacity => _config.QueueCapacity;

    public event Func<string, byte[], IReadOnlyDictionary<string, string>?, Task>? ReplyReceived;

    public UdpTarget(ForwardRuleConfig rule, TargetEndpointConfig config, LogHub logs)
    {
        _rule = rule;
        _config = config;
        _logs = logs;
    }

    public async Task StartAsync(CancellationToken ct)
    {
        _cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        _targetEndPoint = await ResolveTargetAsync(ct).ConfigureAwait(false);
    }

    public Task StopAsync(CancellationToken ct)
    {
        if (_cts != null)
        {
            try { _cts.Cancel(); } catch { }
        }

        foreach (var kvp in _channels)
        {
            if (_channels.TryRemove(kvp.Key, out var ch))
            {
                ch.Dispose();
            }
        }

        _cts?.Dispose();
        _cts = null;
        return Task.CompletedTask;
    }

    public async Task SendAsync(ForwardMessage message, CancellationToken ct)
    {
        using var sendCts = CancellationTokenSource.CreateLinkedTokenSource(_cts?.Token ?? ct, ct);
        sendCts.CancelAfter(_config.WriteTimeoutMs);
        var token = sendCts.Token;
        var ep = _targetEndPoint ?? await ResolveTargetAsync(token).ConfigureAwait(false);
        _targetEndPoint = ep;

        if (!_channels.TryGetValue(message.SessionKey, out var channel))
        {
            var created = new UdpChannel(message.SessionKey, ep, _cts?.Token ?? ct);
            channel = _channels.GetOrAdd(message.SessionKey, created);
            if (!ReferenceEquals(channel, created))
            {
                created.Dispose();
            }
            else if (_config.AllowReply)
            {
                _ = ReceiveRepliesLoopAsync(channel);
            }
        }

        var (body, _) = PayloadCodec.EncodeForTarget(message, _config.PayloadFormat);
        if (body.Length == 0) return;

        await channel.Client.SendAsync(body, token).ConfigureAwait(false);
    }

    public Task NotifySessionClosedAsync(string sessionKey)
    {
        if (_channels.TryRemove(sessionKey, out var ch))
        {
            ch.Dispose();
        }
        return Task.CompletedTask;
    }

    private async Task<IPEndPoint> ResolveTargetAsync(CancellationToken ct)
    {
        if (IPAddress.TryParse(_config.Host, out var ip))
        {
            return new IPEndPoint(ip, _config.Port);
        }

        var addresses = await Dns.GetHostAddressesAsync(_config.Host, ct).ConfigureAwait(false);
        if (addresses.Length == 0)
        {
            throw new SocketException((int)SocketError.HostNotFound);
        }
        var ipv4 = addresses.FirstOrDefault(a => a.AddressFamily == AddressFamily.InterNetwork) ?? addresses[0];
        return new IPEndPoint(ipv4, _config.Port);
    }

    private async Task ReceiveRepliesLoopAsync(UdpChannel channel)
    {
        var ct = channel.Token;
        while (!ct.IsCancellationRequested)
        {
            try
            {
                var result = await channel.Client.ReceiveAsync(ct).ConfigureAwait(false);
                var handler = ReplyReceived;
                if (handler != null && result.Buffer.Length > 0)
                {
                    await handler.Invoke(channel.SessionKey, result.Buffer, null).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) { break; }
            catch (ObjectDisposedException) { break; }
            catch (SocketException ex) when (ct.IsCancellationRequested || ex.SocketErrorCode == SocketError.OperationAborted) { break; }
            catch (Exception ex)
            {
                _logs.Warn($"[{_rule.Name}] UDP 目标 [{_config.Name}] 回传接收异常: {ex.Message}", _rule.Id);
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        await StopAsync(CancellationToken.None).ConfigureAwait(false);
    }
}
