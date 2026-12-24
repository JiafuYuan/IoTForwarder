using System.Collections.Concurrent;
using System.Diagnostics;

namespace IoTForwarder.Engine;

public sealed class SessionSnapshot
{
    public string RuleId { get; init; } = string.Empty;
    public string RuleName { get; init; } = string.Empty;
    public string SessionKey { get; init; } = string.Empty;
    public string Protocol { get; init; } = string.Empty;
    public string RemoteEndPoint { get; init; } = string.Empty;
    public string ConnectedAt { get; init; } = string.Empty;
    public long BytesIn { get; init; }
    public long BytesOut { get; init; }
}

public sealed class StatsSnapshot
{
    public int ActiveSessions { get; init; }
    public long TotalConnections { get; init; }
    public long TotalBytesIn { get; init; }
    public long TotalBytesOut { get; init; }
    public double BytesInPerSec { get; init; }
    public double BytesOutPerSec { get; init; }
}

public sealed class SessionTracker
{
    private sealed class SessionRecord
    {
        public string RuleId { get; init; } = string.Empty;
        public string RuleName { get; init; } = string.Empty;
        public string SessionKey { get; init; } = string.Empty;
        public string Protocol { get; init; } = string.Empty;
        public string RemoteEndPoint { get; init; } = string.Empty;
        public DateTime ConnectedAt { get; init; } = DateTime.Now;
        public Func<Task>? DisconnectAction { get; init; }
        public long BytesIn;
        public long BytesOut;
    }

    private readonly ConcurrentDictionary<(string RuleId, string SessionKey), SessionRecord> _sessions = new();
    private long _totalConnections;
    private long _totalBytesIn;
    private long _totalBytesOut;

    private readonly object _rateLock = new();
    private long _lastSampleIn;
    private long _lastSampleOut;
    private long _lastSampleAt = Stopwatch.GetTimestamp();
    private double _rateIn;
    private double _rateOut;

    private static (string RuleId, string SessionKey) CompositeKey(string ruleId, string sessionKey) => (ruleId, sessionKey);

    public void Register(
        string ruleId,
        string ruleName,
        string sessionKey,
        string protocol,
        string remoteEndPoint,
        Func<Task>? disconnectAction = null)
    {
        var key = CompositeKey(ruleId, sessionKey);
        var record = new SessionRecord
        {
            RuleId = ruleId,
            RuleName = ruleName,
            SessionKey = sessionKey,
            Protocol = protocol,
            RemoteEndPoint = remoteEndPoint,
            ConnectedAt = DateTime.Now,
            DisconnectAction = disconnectAction
        };

        if (_sessions.TryAdd(key, record))
        {
            Interlocked.Increment(ref _totalConnections);
        }
    }

    public void Unregister(string ruleId, string sessionKey)
    {
        _sessions.TryRemove(CompositeKey(ruleId, sessionKey), out _);
    }

    public void AddBytesIn(string ruleId, string sessionKey, long count)
    {
        if (count <= 0) return;
        Interlocked.Add(ref _totalBytesIn, count);
        if (_sessions.TryGetValue(CompositeKey(ruleId, sessionKey), out var rec))
        {
            Interlocked.Add(ref rec.BytesIn, count);
        }
    }

    public void AddBytesOut(string ruleId, string sessionKey, long count)
    {
        if (count <= 0) return;
        Interlocked.Add(ref _totalBytesOut, count);
        if (_sessions.TryGetValue(CompositeKey(ruleId, sessionKey), out var rec))
        {
            Interlocked.Add(ref rec.BytesOut, count);
        }
    }

    public async Task<bool> DisconnectAsync(string ruleId, string sessionKey)
    {
        if (_sessions.TryGetValue(CompositeKey(ruleId, sessionKey), out var rec) && rec.DisconnectAction != null)
        {
            await rec.DisconnectAction().ConfigureAwait(false);
            return true;
        }
        return false;
    }

    public void ClearRule(string ruleId)
    {
        foreach (var kvp in _sessions)
        {
            if (kvp.Value.RuleId == ruleId)
            {
                _sessions.TryRemove(kvp.Key, out _);
            }
        }
    }

    public void ResetTotals()
    {
        lock (_rateLock)
        {
            Interlocked.Exchange(ref _totalConnections, 0);
            Interlocked.Exchange(ref _totalBytesIn, 0);
            Interlocked.Exchange(ref _totalBytesOut, 0);
            _lastSampleIn = 0;
            _lastSampleOut = 0;
            _rateIn = 0;
            _rateOut = 0;
            _lastSampleAt = Stopwatch.GetTimestamp();
        }
    }

    public StatsSnapshot GetStats()
    {
        lock (_rateLock)
        {
            var totalIn = Interlocked.Read(ref _totalBytesIn);
            var totalOut = Interlocked.Read(ref _totalBytesOut);
            var now = Stopwatch.GetTimestamp();
            var elapsed = Stopwatch.GetElapsedTime(_lastSampleAt, now).TotalSeconds;
            if (elapsed >= 0.5)
            {
                _rateIn = Math.Max(0, (totalIn - _lastSampleIn) / elapsed);
                _rateOut = Math.Max(0, (totalOut - _lastSampleOut) / elapsed);
                _lastSampleIn = totalIn;
                _lastSampleOut = totalOut;
                _lastSampleAt = now;
            }

            return new StatsSnapshot
            {
                ActiveSessions = _sessions.Count,
                TotalConnections = Interlocked.Read(ref _totalConnections),
                TotalBytesIn = totalIn,
                TotalBytesOut = totalOut,
                BytesInPerSec = Math.Round(_rateIn, 1),
                BytesOutPerSec = Math.Round(_rateOut, 1)
            };
        }
    }

    public List<SessionSnapshot> GetSessions()
    {
        return _sessions.Values
            .OrderByDescending(s => s.ConnectedAt)
            .Select(s => new SessionSnapshot
            {
                RuleId = s.RuleId,
                RuleName = s.RuleName,
                SessionKey = s.SessionKey,
                Protocol = s.Protocol,
                RemoteEndPoint = s.RemoteEndPoint,
                ConnectedAt = s.ConnectedAt.ToString("HH:mm:ss"),
                BytesIn = Interlocked.Read(ref s.BytesIn),
                BytesOut = Interlocked.Read(ref s.BytesOut)
            })
            .ToList();
    }
}
