using System.Text.Json.Serialization;

namespace IoTForwarder.Config;

[JsonConverter(typeof(JsonStringEnumConverter))]
public enum SourceProtocol
{
    TcpServer,
    Udp,
    HttpServer,
    Mqtt,
    MqttBroker
}

[JsonConverter(typeof(JsonStringEnumConverter))]
public enum TargetProtocol
{
    TcpClient,
    Udp,
    HttpWebhook,
    Mqtt
}

[JsonConverter(typeof(JsonStringEnumConverter))]
public enum TcpFramingMode
{
    None,
    Line,
    IdleTimeout
}

[JsonConverter(typeof(JsonStringEnumConverter))]
public enum PayloadFormat
{
    Raw,
    HexText,
    Utf8Text,
    HexJson,
    Base64Json
}

public sealed class ForwarderConfig
{
    public WebUiConfig WebUi { get; set; } = new();
    public LoggingConfig Logging { get; set; } = new();
    public List<ForwardRuleConfig> Rules { get; set; } = new();

    public static ForwarderConfig CreateDefault()
    {
        return new ForwarderConfig
        {
            WebUi = new WebUiConfig
            {
                Enabled = true,
                ListenIp = "127.0.0.1",
                Port = 16099,
                AccessToken = string.Empty
            },
            Logging = new LoggingConfig
            {
                LogPayload = true,
                HexDisplay = true,
                MaxDisplayBytes = 256,
                MaxMemoryLogs = 1000,
                LogToFile = true,
                LogDirectory = "logs"
            },
            Rules = new List<ForwardRuleConfig>
            {
                new()
                {
                    Id = "rule-tcp-default",
                    Name = "默认 TCP 转发",
                    Enabled = true,
                    Source = new SourceEndpointConfig
                    {
                        Protocol = SourceProtocol.TcpServer,
                        ListenIp = "0.0.0.0",
                        Port = 16000,
                        Framing = TcpFramingMode.None,
                        IdleTimeoutMs = 50
                    },
                    Targets = new List<TargetEndpointConfig>
                    {
                        new()
                        {
                            Id = "target-1",
                            Name = "本地目标服务",
                            Enabled = true,
                            Protocol = TargetProtocol.TcpClient,
                            Host = "127.0.0.1",
                            Port = 16001,
                            AllowReply = true,
                            ConnectTimeoutMs = 5000,
                            WriteTimeoutMs = 5000,
                            QueueCapacity = 256,
                            AutoReconnect = true,
                            ReconnectIntervalMs = 3000,
                            PayloadFormat = PayloadFormat.Raw
                        }
                    }
                }
            }
        };
    }

    public void Normalize()
    {
        WebUi ??= new WebUiConfig();
        Logging ??= new LoggingConfig();
        Rules ??= new List<ForwardRuleConfig>();

        WebUi.ListenIp = string.IsNullOrWhiteSpace(WebUi.ListenIp) ? "127.0.0.1" : WebUi.ListenIp.Trim();
        WebUi.AccessToken = WebUi.AccessToken?.Trim() ?? string.Empty;

        Logging.MaxDisplayBytes = Math.Clamp(Logging.MaxDisplayBytes <= 0 ? 256 : Logging.MaxDisplayBytes, 32, 4096);
        Logging.MaxMemoryLogs = Math.Clamp(Logging.MaxMemoryLogs <= 0 ? 1000 : Logging.MaxMemoryLogs, 100, 10000);
        Logging.LogDirectory = string.IsNullOrWhiteSpace(Logging.LogDirectory) ? "logs" : Logging.LogDirectory.Trim();

        for (var i = 0; i < Rules.Count; i++)
        {
            var rule = Rules[i];
            if (rule == null) continue;
            if (string.IsNullOrWhiteSpace(rule.Id))
            {
                rule.Id = $"rule-{Guid.NewGuid():N}"[..13];
            }
            if (string.IsNullOrWhiteSpace(rule.Name))
            {
                rule.Name = $"规则 #{i + 1}";
            }

            rule.Source ??= new SourceEndpointConfig();
            rule.Source.ListenIp = string.IsNullOrWhiteSpace(rule.Source.ListenIp) ? "0.0.0.0" : rule.Source.ListenIp.Trim();
            var httpPath = rule.Source.HttpPath?.Trim();
            rule.Source.HttpPath = string.IsNullOrEmpty(httpPath)
                ? "/ingest"
                : (httpPath.StartsWith('/') ? httpPath : "/" + httpPath);
            rule.Source.HttpMethod = string.IsNullOrWhiteSpace(rule.Source.HttpMethod) ? "POST" : rule.Source.HttpMethod.Trim().ToUpperInvariant();
            rule.Source.MqttBrokerHost = rule.Source.MqttBrokerHost?.Trim() ?? string.Empty;
            rule.Source.MqttSubTopic = rule.Source.MqttSubTopic?.Trim() ?? string.Empty;
            rule.Source.MqttPubTopic = rule.Source.MqttPubTopic?.Trim() ?? string.Empty;
            rule.Source.MqttClientId = rule.Source.MqttClientId?.Trim() ?? string.Empty;

            rule.Targets ??= new List<TargetEndpointConfig>();
            for (var j = 0; j < rule.Targets.Count; j++)
            {
                var target = rule.Targets[j];
                if (target == null) continue;
                if (string.IsNullOrWhiteSpace(target.Id))
                {
                    target.Id = $"target-{Guid.NewGuid():N}"[..15];
                }
                if (string.IsNullOrWhiteSpace(target.Name))
                {
                    target.Name = $"目标 #{j + 1}";
                }
                target.Host = target.Host?.Trim() ?? string.Empty;
                target.HttpUrl = target.HttpUrl?.Trim() ?? string.Empty;
                target.HttpMethod = string.IsNullOrWhiteSpace(target.HttpMethod) ? "POST" : target.HttpMethod.Trim().ToUpperInvariant();
                target.HttpHeaders ??= new Dictionary<string, string>();
                target.MqttBrokerHost = target.MqttBrokerHost?.Trim() ?? string.Empty;
                target.MqttPubTopic = target.MqttPubTopic?.Trim() ?? string.Empty;
                target.MqttSubTopic = target.MqttSubTopic?.Trim() ?? string.Empty;
                target.MqttClientId = target.MqttClientId?.Trim() ?? string.Empty;
                target.ConnectTimeoutMs = target.ConnectTimeoutMs < 500 ? 5000 : target.ConnectTimeoutMs;
                target.WriteTimeoutMs = target.WriteTimeoutMs < 500 ? 5000 : target.WriteTimeoutMs;
                target.QueueCapacity = Math.Clamp(target.QueueCapacity <= 0 ? 256 : target.QueueCapacity, 16, 10000);
                target.ReconnectIntervalMs = target.ReconnectIntervalMs < 500 ? 3000 : target.ReconnectIntervalMs;
            }
        }
    }
}

public sealed class WebUiConfig
{
    public bool Enabled { get; set; } = true;
    public string ListenIp { get; set; } = "127.0.0.1";
    public int Port { get; set; } = 16099;
    public string AccessToken { get; set; } = string.Empty;
}

public sealed class LoggingConfig
{
    public bool LogPayload { get; set; } = true;
    public bool HexDisplay { get; set; } = true;
    public int MaxDisplayBytes { get; set; } = 256;
    public int MaxMemoryLogs { get; set; } = 1000;
    public bool LogToFile { get; set; } = true;
    public string LogDirectory { get; set; } = "logs";
}

public sealed class ForwardRuleConfig
{
    public string Id { get; set; } = string.Empty;
    public string Name { get; set; } = string.Empty;
    public bool Enabled { get; set; } = true;
    public SourceEndpointConfig Source { get; set; } = new();
    public List<TargetEndpointConfig> Targets { get; set; } = new();
}

public sealed class SourceEndpointConfig
{
    public SourceProtocol Protocol { get; set; } = SourceProtocol.TcpServer;

    // TCP / UDP / HTTP Server
    public string ListenIp { get; set; } = "0.0.0.0";
    public int Port { get; set; } = 16000;

    // TCP framing & UDP session expiry
    public TcpFramingMode Framing { get; set; } = TcpFramingMode.None;
    public int IdleTimeoutMs { get; set; } = 50;
    public int UdpSessionTimeoutSec { get; set; } = 120;

    // HTTP Server
    public string HttpPath { get; set; } = "/ingest";
    public string HttpMethod { get; set; } = "POST";
    public int HttpWaitReplyMs { get; set; } = 0;

    // MQTT Source
    public string MqttBrokerHost { get; set; } = "127.0.0.1";
    public int MqttBrokerPort { get; set; } = 1883;
    public string MqttClientId { get; set; } = string.Empty;
    public string MqttUsername { get; set; } = string.Empty;
    public string MqttPassword { get; set; } = string.Empty;
    public bool MqttUseTls { get; set; } = false;
    public string MqttSubTopic { get; set; } = "iot/up/#";
    public string MqttPubTopic { get; set; } = string.Empty;
    public int MqttQos { get; set; } = 0;

    public string Summary => Protocol switch
    {
        SourceProtocol.TcpServer => $"TCP {ListenIp}:{Port}",
        SourceProtocol.Udp => $"UDP {ListenIp}:{Port}",
        SourceProtocol.HttpServer => $"HTTP {ListenIp}:{Port}{HttpPath} [{HttpMethod}]",
        SourceProtocol.Mqtt => $"MQTT Client {MqttBrokerHost}:{MqttBrokerPort} sub:{MqttSubTopic}",
        SourceProtocol.MqttBroker => $"MQTT Broker {ListenIp}:{Port} filter:{(string.IsNullOrWhiteSpace(MqttSubTopic) ? "#" : MqttSubTopic)}",
        _ => Protocol.ToString()
    };
}

public sealed class TargetEndpointConfig
{
    public string Id { get; set; } = string.Empty;
    public string Name { get; set; } = string.Empty;
    public bool Enabled { get; set; } = true;
    public TargetProtocol Protocol { get; set; } = TargetProtocol.TcpClient;
    public bool AllowReply { get; set; } = true;
    public PayloadFormat PayloadFormat { get; set; } = PayloadFormat.Raw;

    // TCP / UDP
    public string Host { get; set; } = "127.0.0.1";
    public int Port { get; set; } = 16001;
    public int ConnectTimeoutMs { get; set; } = 5000;
    public int WriteTimeoutMs { get; set; } = 5000;
    public int QueueCapacity { get; set; } = 256;
    public bool AutoReconnect { get; set; } = true;
    public int ReconnectIntervalMs { get; set; } = 3000;

    // HTTP Webhook
    public string HttpUrl { get; set; } = "http://127.0.0.1:8080/ingest";
    public string HttpMethod { get; set; } = "POST";
    public Dictionary<string, string> HttpHeaders { get; set; } = new();

    // MQTT Target
    public string MqttBrokerHost { get; set; } = "127.0.0.1";
    public int MqttBrokerPort { get; set; } = 1883;
    public string MqttClientId { get; set; } = string.Empty;
    public string MqttUsername { get; set; } = string.Empty;
    public string MqttPassword { get; set; } = string.Empty;
    public bool MqttUseTls { get; set; } = false;
    public string MqttPubTopic { get; set; } = "iot/forward/{rule}";
    public string MqttSubTopic { get; set; } = string.Empty;
    public int MqttQos { get; set; } = 0;
    public bool MqttRetain { get; set; } = false;

    public string Summary => Protocol switch
    {
        TargetProtocol.TcpClient => $"TCP {Host}:{Port}",
        TargetProtocol.Udp => $"UDP {Host}:{Port}",
        TargetProtocol.HttpWebhook => $"HTTP {HttpMethod} {HttpUrl}",
        TargetProtocol.Mqtt => $"MQTT {MqttBrokerHost}:{MqttBrokerPort} pub:{MqttPubTopic}",
        _ => Protocol.ToString()
    };
}
