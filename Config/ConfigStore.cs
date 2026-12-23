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
    private FileSystemWatcher? _watcher;
    private Timer? _debounceTimer;
    private string _lastHash = string.Empty;

    public string ConfigPath { get; }
    public ForwarderConfig Current { get; private set; }

    public event Func<ForwarderConfig, Task>? ConfigFileChanged;

    public ConfigStore(string configPath)
    {
        ConfigPath = Path.GetFullPath(configPath);
        Current = LoadOrCreate();
    }

    public ForwarderConfig LoadOrCreate()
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
                      ?? ForwarderConfig.CreateDefault();
            cfg.Normalize();
            _lastHash = ComputeHash(json);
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
        var dir = Path.GetDirectoryName(ConfigPath);
        var fileName = Path.GetFileName(ConfigPath);
        if (string.IsNullOrEmpty(dir) || string.IsNullOrEmpty(fileName))
        {
            return;
        }

        Directory.CreateDirectory(dir);

        _watcher = new FileSystemWatcher(dir, fileName)
        {
            NotifyFilter = NotifyFilters.LastWrite | NotifyFilters.Size | NotifyFilters.FileName | NotifyFilters.CreationTime,
            EnableRaisingEvents = true
        };

        _watcher.Changed += OnWatcherEvent;
        _watcher.Created += OnWatcherEvent;
        _watcher.Renamed += OnWatcherEvent;
    }

    private void OnWatcherEvent(object sender, FileSystemEventArgs e)
    {
        _debounceTimer?.Dispose();
        _debounceTimer = new Timer(_ => _ = HandleFileChangedAsync(), null, 400, Timeout.Infinite);
    }

    private async Task HandleFileChangedAsync()
    {
        ForwarderConfig? loaded = null;
        for (var attempt = 0; attempt < 3; attempt++)
        {
            try
            {
                if (!File.Exists(ConfigPath))
                {
                    return;
                }

                var json = await File.ReadAllTextAsync(ConfigPath, Encoding.UTF8).ConfigureAwait(false);
                var hash = ComputeHash(json);
                lock (_sync)
                {
                    if (hash == _lastHash)
                    {
                        return;
                    }
                }

                var cfg = JsonSerializer.Deserialize<ForwarderConfig>(json, JsonOptions);
                if (cfg == null)
                {
                    return;
                }

                cfg.Normalize();
                var errors = ConfigValidator.Validate(cfg);
                if (errors.Count > 0)
                {
                    Console.Error.WriteLine($"[ConfigStore] 检测到配置文件变更，但校验失败（保持旧配置运行）：{string.Join(" | ", errors)}");
                    return;
                }

                lock (_sync)
                {
                    _lastHash = hash;
                    Current = cfg;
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

        if (loaded != null && ConfigFileChanged != null)
        {
            await ConfigFileChanged.Invoke(loaded).ConfigureAwait(false);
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
    }

    private static string ComputeHash(string text)
    {
        var bytes = SHA256.HashData(Encoding.UTF8.GetBytes(text));
        return Convert.ToHexString(bytes);
    }

    public void Dispose()
    {
        _debounceTimer?.Dispose();
        _watcher?.Dispose();
    }
}
