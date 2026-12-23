using System.Collections.Concurrent;
using System.Text;
using System.Threading.Channels;
using IoTForwarder.Config;

namespace IoTForwarder.Engine;

public sealed record LogEntry(long Seq, string Time, string Level, string RuleId, string Message);

public sealed class LogHub : IDisposable
{
    private readonly object _ringLock = new();
    private readonly Queue<LogEntry> _ring = new();
    private readonly ConcurrentDictionary<Guid, Channel<LogEntry>> _subscribers = new();
    private readonly Channel<string> _fileChannel;
    private readonly CancellationTokenSource _cts = new();
    private readonly Task _fileWriterTask;

    private long _seq;
    private volatile int _maxMemoryLogs = 1000;
    private volatile bool _logToFile = true;
    private volatile string _logDir = Path.Combine(AppContext.BaseDirectory, "logs");

    public LogHub()
    {
        _fileChannel = Channel.CreateBounded<string>(new BoundedChannelOptions(4096)
        {
            FullMode = BoundedChannelFullMode.DropOldest,
            SingleReader = true
        });
        _fileWriterTask = Task.Run(() => FileWriteLoopAsync(_cts.Token));
    }

    public void Configure(LoggingConfig config)
    {
        _maxMemoryLogs = Math.Clamp(config.MaxMemoryLogs, 100, 10000);
        _logToFile = config.LogToFile;
        _logDir = Path.IsPathRooted(config.LogDirectory)
            ? config.LogDirectory
            : Path.Combine(AppContext.BaseDirectory, config.LogDirectory);

        lock (_ringLock)
        {
            while (_ring.Count > _maxMemoryLogs)
            {
                _ring.Dequeue();
            }
        }
    }

    public void Info(string message, string ruleId = "") => Write("INFO", message, ruleId);
    public void Warn(string message, string ruleId = "") => Write("WARN", message, ruleId);
    public void Error(string message, string ruleId = "") => Write("ERROR", message, ruleId);
    public void Data(string message, string ruleId = "") => Write("DATA", message, ruleId);

    public void Write(string level, string message, string ruleId = "")
    {
        var now = DateTime.Now;
        var entry = new LogEntry(
            Interlocked.Increment(ref _seq),
            now.ToString("HH:mm:ss.fff"),
            level,
            ruleId,
            message);

        lock (_ringLock)
        {
            _ring.Enqueue(entry);
            while (_ring.Count > _maxMemoryLogs)
            {
                _ring.Dequeue();
            }
        }

        var line = $"[{now:yyyy-MM-dd HH:mm:ss.fff}] [{level}] {message}";
        if (level != "DATA")
        {
            Console.WriteLine(line);
        }

        if (_logToFile)
        {
            _fileChannel.Writer.TryWrite(line);
        }

        foreach (var kvp in _subscribers)
        {
            kvp.Value.Writer.TryWrite(entry);
        }
    }

    public List<LogEntry> GetRecent(int limit = 300, string? ruleId = null)
    {
        lock (_ringLock)
        {
            IEnumerable<LogEntry> query = _ring;
            if (!string.IsNullOrWhiteSpace(ruleId))
            {
                query = query.Where(x => string.Equals(x.RuleId, ruleId, StringComparison.OrdinalIgnoreCase));
            }
            return query.TakeLast(Math.Clamp(limit, 1, 5000)).ToList();
        }
    }

    public void Clear()
    {
        lock (_ringLock)
        {
            _ring.Clear();
        }
    }

    public (Guid Id, ChannelReader<LogEntry> Reader) Subscribe()
    {
        var id = Guid.NewGuid();
        var ch = Channel.CreateBounded<LogEntry>(new BoundedChannelOptions(512)
        {
            FullMode = BoundedChannelFullMode.DropOldest,
            SingleReader = true
        });
        _subscribers[id] = ch;
        return (id, ch.Reader);
    }

    public void Unsubscribe(Guid id)
    {
        if (_subscribers.TryRemove(id, out var ch))
        {
            ch.Writer.TryComplete();
        }
    }

    private async Task FileWriteLoopAsync(CancellationToken ct)
    {
        try
        {
            await foreach (var line in _fileChannel.Reader.ReadAllAsync(ct).ConfigureAwait(false))
            {
                try
                {
                    var dir = _logDir;
                    Directory.CreateDirectory(dir);
                    var file = Path.Combine(dir, $"forwarder-{DateTime.Now:yyyyMMdd}.log");
                    await File.AppendAllTextAsync(file, line + Environment.NewLine, Encoding.UTF8, ct).ConfigureAwait(false);
                }
                catch
                {
                    // Ignore file write errors to never impact forwarding.
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Normal shutdown.
        }
    }

    public void Dispose()
    {
        _fileChannel.Writer.TryComplete();
        _cts.Cancel();
        try { _fileWriterTask.Wait(1000); } catch { }
        _cts.Dispose();
    }
}
