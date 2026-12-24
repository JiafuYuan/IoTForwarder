using System.Net;

namespace IoTForwarder.Config;

public static class ConfigValidator
{
    public static List<string> Validate(ForwarderConfig config)
    {
        var errors = new List<string>();
        config.Normalize();

        if (config.WebUi.Enabled)
        {
            if (!IPAddress.TryParse(config.WebUi.ListenIp, out _))
            {
                errors.Add($"Web 管理端监听 IP 无效: {config.WebUi.ListenIp}");
            }
            if (config.WebUi.Port is < 1 or > 65535)
            {
                errors.Add($"Web 管理端端口必须在 1-65535 之间: {config.WebUi.Port}");
            }
        }

        var usedTcpPorts = new Dictionary<int, string>();
        var usedUdpPorts = new Dictionary<int, string>();
        var usedHttpEndpoints = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var ruleIds = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        if (config.WebUi.Enabled)
        {
            usedTcpPorts[config.WebUi.Port] = "Web 管理端";
        }

        foreach (var rule in config.Rules)
        {
            if (rule == null)
            {
                errors.Add("规则列表不能包含 null。");
                continue;
            }
            if (!ruleIds.Add(rule.Id))
            {
                errors.Add($"存在重复的规则 ID: {rule.Id}");
            }

            var prefix = $"规则 [{rule.Name}]";
            var targetIds = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            foreach (var target in rule.Targets)
            {
                if (target == null)
                {
                    errors.Add($"{prefix}: 目标列表不能包含 null。");
                }
                else if (!targetIds.Add(target.Id))
                {
                    errors.Add($"{prefix}: 存在重复的目标 ID: {target.Id}");
                }
            }
            if (!rule.Enabled)
            {
                continue;
            }

            ValidateSource(rule, prefix, usedTcpPorts, usedUdpPorts, usedHttpEndpoints, errors);
            var enabledTargets = rule.Targets.Where(t => t != null && t.Enabled).ToList();
            if (enabledTargets.Count == 0)
            {
                errors.Add($"{prefix}: 至少需要启用一个输出目标。");
            }

            foreach (var target in enabledTargets)
            {
                ValidateTarget(rule, target, $"{prefix} -> 目标 [{target.Name}]", errors);
            }
        }

        return errors;
    }

    private static void ValidateSource(
        ForwardRuleConfig rule,
        string prefix,
        Dictionary<int, string> usedTcpPorts,
        Dictionary<int, string> usedUdpPorts,
        HashSet<string> usedHttpEndpoints,
        List<string> errors)
    {
        var src = rule.Source;
        if (!Enum.IsDefined(src.Protocol))
        {
            errors.Add($"{prefix}: 入口协议无效。");
        }
        if (src.Protocol == SourceProtocol.TcpServer
            && (!Enum.IsDefined(src.Framing) || (src.Framing == TcpFramingMode.IdleTimeout && src.IdleTimeoutMs <= 0)))
        {
            errors.Add($"{prefix}: TCP 分帧模式无效或空闲分帧超时必须大于 0。");
        }
        if (src.Protocol == SourceProtocol.Udp && src.UdpSessionTimeoutSec <= 0)
        {
            errors.Add($"{prefix}: UDP 会话超时必须大于 0 秒。");
        }
        if (src.Protocol == SourceProtocol.HttpServer && src.HttpWaitReplyMs < 0)
        {
            errors.Add($"{prefix}: HTTP 等待回包时间不能小于 0。");
        }
        switch (src.Protocol)
        {
            case SourceProtocol.TcpServer:
                ValidateListenAddress(src.ListenIp, src.Port, prefix, errors);
                if (usedTcpPorts.TryGetValue(src.Port, out var tcpOwner))
                {
                    errors.Add($"{prefix}: TCP 端口 {src.Port} 与 {tcpOwner} 冲突。");
                }
                else
                {
                    usedTcpPorts[src.Port] = prefix;
                }
                break;

            case SourceProtocol.Udp:
                ValidateListenAddress(src.ListenIp, src.Port, prefix, errors);
                if (usedUdpPorts.TryGetValue(src.Port, out var udpOwner))
                {
                    errors.Add($"{prefix}: UDP 端口 {src.Port} 与 {udpOwner} 冲突。");
                }
                else
                {
                    usedUdpPorts[src.Port] = prefix;
                }
                break;

            case SourceProtocol.HttpServer:
                ValidateListenAddress(src.ListenIp, src.Port, prefix, errors);
                var httpKey = $"HTTP:{src.ListenIp}:{src.Port}";
                if (usedTcpPorts.TryGetValue(src.Port, out var owner) && owner != httpKey)
                {
                    errors.Add($"{prefix}: HTTP 端口 {src.Port} 与 {owner} 冲突（同端口多路径规则需使用相同的监听 IP）。");
                }
                else
                {
                    usedTcpPorts[src.Port] = httpKey;
                }

                var routeKey = $"{src.ListenIp}:{src.Port}|{src.HttpMethod}|{src.HttpPath}";
                if (!usedHttpEndpoints.Add(routeKey))
                {
                    errors.Add($"{prefix}: HTTP 入口 {src.ListenIp}:{src.Port} {src.HttpMethod} {src.HttpPath} 重复。");
                }
                break;

            case SourceProtocol.MqttBroker:
                ValidateListenAddress(src.ListenIp, src.Port, prefix, errors);
                if (usedTcpPorts.TryGetValue(src.Port, out var brokerOwner))
                {
                    errors.Add($"{prefix}: MQTT Broker 端口 {src.Port} 与 {brokerOwner} 冲突。");
                }
                else
                {
                    usedTcpPorts[src.Port] = prefix;
                }
                if (src.MqttQos is < 0 or > 2)
                {
                    errors.Add($"{prefix}: MQTT QoS 必须为 0、1 或 2。");
                }
                break;

            case SourceProtocol.Mqtt:
                if (string.IsNullOrWhiteSpace(src.MqttBrokerHost))
                {
                    errors.Add($"{prefix}: MQTT Broker 主机不能为空。");
                }
                if (src.MqttBrokerPort is < 1 or > 65535)
                {
                    errors.Add($"{prefix}: MQTT Broker 端口必须在 1-65535 之间。");
                }
                if (string.IsNullOrWhiteSpace(src.MqttSubTopic))
                {
                    errors.Add($"{prefix}: MQTT 订阅主题 (MqttSubTopic) 不能为空。");
                }
                if (src.MqttQos is < 0 or > 2)
                {
                    errors.Add($"{prefix}: MQTT QoS 必须为 0、1 或 2。");
                }
                break;
        }
    }

    private static void ValidateTarget(
        ForwardRuleConfig rule,
        TargetEndpointConfig target,
        string prefix,
        List<string> errors)
    {
        if (!Enum.IsDefined(target.Protocol))
        {
            errors.Add($"{prefix}: 输出协议无效。");
        }
        if (!Enum.IsDefined(target.PayloadFormat))
        {
            errors.Add($"{prefix}: 载荷格式无效。");
        }
        switch (target.Protocol)
        {
            case TargetProtocol.TcpClient:
                if (string.IsNullOrWhiteSpace(target.Host))
                {
                    errors.Add($"{prefix}: 目标主机不能为空。");
                }
                if (target.Port is < 1 or > 65535)
                {
                    errors.Add($"{prefix}: 目标端口必须在 1-65535 之间。");
                }
                if (rule.Source.Protocol == SourceProtocol.TcpServer
                    && target.Port == rule.Source.Port
                    && IsLoopbackMatch(rule.Source.ListenIp, target.Host))
                {
                    errors.Add($"{prefix}: 检测到 TCP 自环转发 ({target.Host}:{target.Port})，已拦截。");
                }
                break;

            case TargetProtocol.Udp:
                if (string.IsNullOrWhiteSpace(target.Host))
                {
                    errors.Add($"{prefix}: 目标主机不能为空。");
                }
                if (target.Port is < 1 or > 65535)
                {
                    errors.Add($"{prefix}: 目标端口必须在 1-65535 之间。");
                }
                if (rule.Source.Protocol == SourceProtocol.Udp
                    && target.Port == rule.Source.Port
                    && IsLoopbackMatch(rule.Source.ListenIp, target.Host))
                {
                    errors.Add($"{prefix}: 检测到 UDP 自环转发 ({target.Host}:{target.Port})，已拦截。");
                }
                break;

            case TargetProtocol.HttpWebhook:
                if (!Uri.TryCreate(target.HttpUrl, UriKind.Absolute, out var uri)
                    || (uri.Scheme != Uri.UriSchemeHttp && uri.Scheme != Uri.UriSchemeHttps))
                {
                    errors.Add($"{prefix}: HTTP URL 无效 ({target.HttpUrl})，必须以 http:// 或 https:// 开头。");
                }
                break;

            case TargetProtocol.Mqtt:
                if (string.IsNullOrWhiteSpace(target.MqttBrokerHost))
                {
                    errors.Add($"{prefix}: MQTT Broker 主机不能为空。");
                }
                if (target.MqttBrokerPort is < 1 or > 65535)
                {
                    errors.Add($"{prefix}: MQTT Broker 端口必须在 1-65535 之间。");
                }
                if (string.IsNullOrWhiteSpace(target.MqttPubTopic))
                {
                    errors.Add($"{prefix}: MQTT 发布主题 (MqttPubTopic) 不能为空。");
                }
                if (target.MqttQos is < 0 or > 2)
                {
                    errors.Add($"{prefix}: MQTT QoS 必须为 0、1 或 2。");
                }
                break;
        }
    }

    private static void ValidateListenAddress(string ip, int port, string prefix, List<string> errors)
    {
        if (!IPAddress.TryParse(ip, out _))
        {
            errors.Add($"{prefix}: 监听 IP 无效: {ip}");
        }
        if (port is < 1 or > 65535)
        {
            errors.Add($"{prefix}: 监听端口必须在 1-65535 之间: {port}");
        }
    }

    private static bool IsLoopbackMatch(string listenIp, string targetHost)
    {
        var host = targetHost.Trim();
        if (string.Equals(listenIp, host, StringComparison.OrdinalIgnoreCase))
        {
            return true;
        }
        if (listenIp == "0.0.0.0" || listenIp == "::")
        {
            return string.Equals(host, "127.0.0.1", StringComparison.OrdinalIgnoreCase)
                || string.Equals(host, "localhost", StringComparison.OrdinalIgnoreCase)
                || host == "::1";
        }
        return false;
    }
}
