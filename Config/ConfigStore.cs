using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

namespace IoTForwarder.Config;

public sealed class ConfigStore : IDisposable
{
    public static readonly JsonSerializerOptions JsonOptions = new()
    {
        WriteIndented = true,
        PropertyNameCaseInsensitive = true,
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase
    };

    private readonly object _sync = new();
    private readonly SemaphoreSlim _changeLock = new(1, 1);
    private FileSystemWatcher? _watcher;
    private Timer? _debounceTimer;
    private string _lastHash = string.Empty;
    private long _revision;
    private bool _disposed;

    public string ConfigPath { get; }
    public ForwarderConfig Current { get; private set; }

    public event Func<ForwarderConfig, Task>? ConfigFileChanged;

    public ConfigStore(string configPath)
    {
        ConfigPath = Path.GetFullPath(configPath);
        Current = LoadOrCreate(validate: false);
    }

    public ForwarderConfig LoadOrCreate() => LoadOrCreate(validate: true);

    private ForwarderConfig LoadOrCreate(bool validate)
    {
        lock (_sync)
        {
            if (!File.Exists(ConfigPath))
            {
                var def = ForwarderConfig.CreateDefault();
                def.Normalize();
                WriteFileAtomic(def);
                Current = def;
                return def;
            }

            var json = File.ReadAllText(ConfigPath, Encoding.UTF8);
            var cfg = JsonSerializer.Deserialize<ForwarderConfig>(json, JsonOptions)
                      ?? throw new JsonException("配置文件必须包含 JSON 对象。");
            cfg.Normalize();
            if (validate)
            {
                var errors = ConfigValidator.Validate(cfg);
                if (errors.Count > 0) throw new InvalidOperationException(string.Join(" | ", errors));
            }
            _lastHash = ComputeHash(json);
            _revision++;
            Current = cfg;
            return cfg;
        }
    }

    public List<string> Save(ForwarderConfig config)
    {
        config.Normalize();
        var errors = ConfigValidator.Validate(config);
        if (errors.Count > 0)
        {
            return errors;
        }

        lock (_sync)
        {
            WriteFileAtomic(config);
            Current = config;
        }

        return errors;
    }

    public void StartWatching()
    {
        lock (_sync)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_watcher != null) return;
            var dir = Path.GetDirectoryName(ConfigPath);
            var fileName = Path.GetFileName(ConfigPath);
            if (string.IsNullOrEmpty(dir) || string.IsNullOrEmpty(fileName)) return;

            Directory.CreateDirectory(dir);
            _debounceTimer = new Timer(_ => _ = HandleFileChangedAsync(), null, Timeout.Infinite, Timeout.Infinite);

            _watcher = new FileSystemWatcher(dir, fileName)
            {
                NotifyFilter = NotifyFilters.LastWrite | NotifyFilters.Size | NotifyFilters.FileName | NotifyFilters.CreationTime,
                EnableRaisingEvents = false
            };

            _watcher.Changed += OnWatcherEvent;
            _watcher.Created += OnWatcherEvent;
            _watcher.Renamed += OnWatcherEvent;
            _watcher.EnableRaisingEvents = true;
        }
    }

    private void OnWatcherEvent(object sender, FileSystemEventArgs e)
    {
        lock (_sync)
        {
            if (!_disposed) _debounceTimer?.Change(400, Timeout.Infinite);
        }
    }

    private async Task HandleFileChangedAsync()
    {
        await _changeLock.WaitAsync().ConfigureAwait(false);
        try
        {
            ForwarderConfig? loaded = null;
            for (var attempt = 0; attempt < 3; attempt++)
            {
                try
                {
                    long revision;
                    lock (_sync)
                    {
                        if (_disposed) return;
                        revision = _revision;
                    }
                    if (!File.Exists(ConfigPath)) return;

                    var json = await File.ReadAllTextAsync(ConfigPath, Encoding.UTF8).ConfigureAwait(false);
                    var hash = ComputeHash(json);
                    lock (_sync)
                    {
                        if (hash == _lastHash) return;
                    }

                    var cfg = JsonSerializer.Deserialize<ForwarderConfig>(json, JsonOptions);
                    if (cfg == null) return;

                    cfg.Normalize();
                    var errors = ConfigValidator.Validate(cfg);
                    if (errors.Count > 0)
                    {
                        Console.Error.WriteLine($"[ConfigStore] 检测到配置文件变更，但校验失败（保持旧配置运行）：{string.Join(" | ", errors)}");
                        return;
                    }

                    lock (_sync)
                    {
                        if (_disposed || revision != _revision) return;
                        _lastHash = hash;
                        Current = cfg;
                        _revision++;
                    }

                    loaded = cfg;
                    break;
                }
                catch (IOException)
                {
                    await Task.Delay(150).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    Console.Error.WriteLine($"[ConfigStore] 解析配置文件失败（保持旧配置运行）：{ex.Message}");
                    return;
                }
            }

            var handlers = ConfigFileChanged;
            if (loaded != null && handlers != null)
            {
                foreach (Func<ForwarderConfig, Task> handler in handlers.GetInvocationList())
                {
                    await handler(loaded).ConfigureAwait(false);
                }
            }
        }
        catch (Exception ex)
        {
            Console.Error.WriteLine($"[ConfigStore] 配置热重载失败：{ex.Message}");
        }
        finally
        {
            _changeLock.Release();
        }
    }

    private void WriteFileAtomic(ForwarderConfig config)
    {
        var dir = Path.GetDirectoryName(ConfigPath);
        if (!string.IsNullOrEmpty(dir))
        {
            Directory.CreateDirectory(dir);
        }

        var json = JsonSerializer.Serialize(config, JsonOptions);
        var tmpPath = ConfigPath + ".tmp";
        File.WriteAllText(tmpPath, json, new UTF8Encoding(false));
        File.Move(tmpPath, ConfigPath, overwrite: true);
        _lastHash = ComputeHash(json);
        _revision++;
    }

    private static string ComputeHash(string text)
    {
        var bytes = SHA256.HashData(Encoding.UTF8.GetBytes(text));
        return Convert.ToHexString(bytes);
    }

    public void Dispose()
    {
        lock (_sync)
        {
            if (_disposed) return;
            _disposed = true;
            _debounceTimer?.Dispose();
            _watcher?.Dispose();
        }
        _changeLock.Dispose();
    }
}
