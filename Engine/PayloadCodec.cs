using System.Text;
using System.Text.Json;
using IoTForwarder.Config;

namespace IoTForwarder.Engine;

public static class PayloadCodec
{
    public static (byte[] Body, string ContentType) EncodeForTarget(ForwardMessage msg, PayloadFormat format)
    {
        switch (format)
        {
            case PayloadFormat.Raw:
                return (msg.Payload, "application/octet-stream");

            case PayloadFormat.HexText:
            {
                var hex = ToHexSpaced(msg.Payload);
                return (Encoding.UTF8.GetBytes(hex), "text/plain; charset=utf-8");
            }

            case PayloadFormat.Utf8Text:
                return (msg.Payload, "text/plain; charset=utf-8");

            case PayloadFormat.HexJson:
            {
                var envelope = new
                {
                    ruleId = msg.RuleId,
                    ruleName = msg.RuleName,
                    session = msg.SessionKey,
                    sourceProtocol = msg.SourceProtocol.ToString(),
                    source = msg.SourceEndPoint,
                    timestamp = msg.Timestamp.ToString("O"),
                    length = msg.Payload.Length,
                    hex = ToHexSpaced(msg.Payload),
                    metadata = msg.Metadata
                };
                var bytes = JsonSerializer.SerializeToUtf8Bytes(envelope);
                return (bytes, "application/json; charset=utf-8");
            }

            case PayloadFormat.Base64Json:
            {
                var envelope = new
                {
                    ruleId = msg.RuleId,
                    ruleName = msg.RuleName,
                    session = msg.SessionKey,
                    sourceProtocol = msg.SourceProtocol.ToString(),
                    source = msg.SourceEndPoint,
                    timestamp = msg.Timestamp.ToString("O"),
                    length = msg.Payload.Length,
                    base64 = Convert.ToBase64String(msg.Payload),
                    metadata = msg.Metadata
                };
                var bytes = JsonSerializer.SerializeToUtf8Bytes(envelope);
                return (bytes, "application/json; charset=utf-8");
            }

            default:
                return (msg.Payload, "application/octet-stream");
        }
    }

    public static string ExpandTopicTemplate(string template, ForwardMessage msg)
    {
        if (string.IsNullOrEmpty(template))
        {
            return "forwarder/data";
        }

        var safeSession = SanitizeTopicSegment(msg.SessionKey);
        var safeRule = SanitizeTopicSegment(msg.RuleId);
        var safeSource = SanitizeTopicSegment(msg.SourceEndPoint);

        return template
            .Replace("{rule}", safeRule, StringComparison.OrdinalIgnoreCase)
            .Replace("{ruleId}", safeRule, StringComparison.OrdinalIgnoreCase)
            .Replace("{session}", safeSession, StringComparison.OrdinalIgnoreCase)
            .Replace("{source}", safeSource, StringComparison.OrdinalIgnoreCase);
    }

    public static string FormatForLog(ReadOnlySpan<byte> data, bool hexMode, int maxDisplayBytes = 256)
    {
        var displayLen = Math.Min(data.Length, maxDisplayBytes);
        var truncated = data.Length > maxDisplayBytes;

        if (hexMode)
        {
            var sb = new StringBuilder(displayLen * 3 + 24);
            for (var i = 0; i < displayLen; i++)
            {
                if (i > 0) sb.Append(' ');
                sb.Append(data[i].ToString("X2"));
            }
            if (truncated)
            {
                sb.Append($" ... (共 {data.Length} B)");
            }
            return sb.ToString();
        }
        else
        {
            var text = Encoding.UTF8.GetString(data[..displayLen])
                .Replace("\r", "\\r")
                .Replace("\n", "\\n");
            if (truncated)
            {
                text += $" ... (共 {data.Length} B)";
            }
            return text;
        }
    }

    private static string ToHexSpaced(byte[] data)
    {
        if (data.Length == 0) return string.Empty;
        var sb = new StringBuilder(data.Length * 3);
        for (var i = 0; i < data.Length; i++)
        {
            if (i > 0) sb.Append(' ');
            sb.Append(data[i].ToString("X2"));
        }
        return sb.ToString();
    }

    private static string SanitizeTopicSegment(string input)
    {
        if (string.IsNullOrEmpty(input)) return "default";
        var sb = new StringBuilder(input.Length);
        foreach (var ch in input)
        {
            if (ch is '/' or '+' or '#' or ' ')
            {
                sb.Append('_');
            }
            else
            {
                sb.Append(ch);
            }
        }
        return sb.ToString();
    }
}
