using System.Collections.Concurrent;
using System.Text;
using System.Threading.Channels;
using IoTForwarder.Config;

namespace IoTForwarder.Engine;

public sealed record LogEntry(long Seq, string Time, string Level, string RuleId, string Message);

public sealed class LogHub : IDisposable
{
    private sealed record FileLogLine(string Path, string Text);
    private readonly object _ringLock = new();
    private readonly Queue<LogEntry> _ring = new();
    private readonly ConcurrentDictionary<Guid, Channel<LogEntry>> _subscribers = new();
    private readonly Channel<FileLogLine> _fileChannel;
    private readonly CancellationTokenSource _cts = new();
    private readonly Task _fileWriterTask;

    private long _seq;
    private int _disposed;
    private volatile int _maxMemoryLogs = 1000;
    private volatile bool _logToFile = true;
    private volatile string _logDir = Path.Combine(AppContext.BaseDirectory, "logs");

    public LogHub()
    {
        _fileChannel = Channel.CreateBounded<FileLogLine>(new BoundedChannelOptions(4096)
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
        if (Volatile.Read(ref _disposed) != 0) return;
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
            var file = Path.Combine(_logDir, $"forwarder-{now:yyyyMMdd}.log");
            _fileChannel.Writer.TryWrite(new FileLogLine(file, line));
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
        if (Volatile.Read(ref _disposed) != 0) Unsubscribe(id);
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
        StreamWriter? writer = null;
        string? currentPath = null;
        try
        {
            while (await _fileChannel.Reader.WaitToReadAsync(ct).ConfigureAwait(false))
            {
                try
                {
                    var batchSize = 0;
                    while (batchSize++ < 256 && _fileChannel.Reader.TryRead(out var line))
                    {
                        if (writer == null || currentPath != line.Path)
                        {
                            if (writer != null) await writer.DisposeAsync().ConfigureAwait(false);
                            writer = null;
                            Directory.CreateDirectory(Path.GetDirectoryName(line.Path)!);
                            var stream = new FileStream(line.Path, FileMode.Append, FileAccess.Write, FileShare.ReadWrite,
                                16384, FileOptions.Asynchronous | FileOptions.SequentialScan);
                            writer = new StreamWriter(stream, new UTF8Encoding(false));
                            currentPath = line.Path;
                        }
                        await writer.WriteLineAsync(line.Text.AsMemory(), ct).ConfigureAwait(false);
                    }
                    if (writer != null) await writer.FlushAsync(ct).ConfigureAwait(false);
                }
                catch
                {
                    // Ignore file write errors to never impact forwarding.
                    if (writer != null)
                    {
                        try { await writer.DisposeAsync().ConfigureAwait(false); } catch { }
                        writer = null;
                    }
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Normal shutdown.
        }
        finally
        {
            if (writer != null)
            {
                try { await writer.DisposeAsync().ConfigureAwait(false); } catch { }
            }
        }
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
        _fileChannel.Writer.TryComplete();
        foreach (var subscriber in _subscribers.Keys) Unsubscribe(subscriber);
        try
        {
            if (!_fileWriterTask.Wait(2000)) _cts.Cancel();
        }
        catch { }
        if (_fileWriterTask.IsCompleted)
        {
            _cts.Dispose();
        }
        else
        {
            _ = _fileWriterTask.ContinueWith(_ => _cts.Dispose(), TaskScheduler.Default);
        }
    }
}
