using System.Diagnostics;
using System.Text.Json;
using Utilities;
using WEB.CMS.Chatbot.Auth;

namespace WEB.CMS.Chatbot.Services
{
    /// <summary>
    /// Audit write + structured log mỗi lần gọi chatbot (không PII).
    /// </summary>
    public class ChatbotAuditLogger
    {
        private readonly ILogger<ChatbotAuditLogger> _logger;
        private static readonly JsonSerializerOptions JsonOptions = new()
        {
            WriteIndented = false,
            DefaultIgnoreCondition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull
        };

        public ChatbotAuditLogger(ILogger<ChatbotAuditLogger> logger)
        {
            _logger = logger;
        }

        public void LogWrite(
            HttpContext http,
            string action,
            object? payload,
            bool success,
            string? resultMessage,
            int? entityId = null)
        {
            var keyName = ResolveKeyName(http);

            string payloadJson;
            try
            {
                payloadJson = payload == null ? "null" : JsonSerializer.Serialize(payload, JsonOptions);
            }
            catch
            {
                payloadJson = "<unserializable>";
            }

            var line =
                $"[ChatbotAPI] key={keyName} action={action} success={success} id={entityId} " +
                $"at={DateTime.Now:yyyy-MM-dd HH:mm:ss} result={resultMessage} payload={payloadJson}";

            if (success)
                _logger.LogInformation("{ChatbotAudit}", line);
            else
                _logger.LogWarning("{ChatbotAudit}", line);

            _ = Task.Run(() => LogHelper.InsertLogTelegram(line));
        }

        /// <summary>
        /// Structured call log: key name, endpoint, latency, row count — no PII (no plate/phone).
        /// </summary>
        public void LogApiCall(
            HttpContext http,
            string endpoint,
            long latencyMs,
            int rowCount,
            bool success,
            string? code = null)
        {
            var keyName = ResolveKeyName(http);
            _logger.LogInformation(
                "ChatbotApiCall key={KeyName} endpoint={Endpoint} latencyMs={LatencyMs} rowCount={RowCount} success={Success} code={Code}",
                keyName,
                endpoint,
                latencyMs,
                rowCount,
                success,
                code ?? (success ? "OK" : "ERROR"));
        }

        public static Stopwatch StartTimer() => Stopwatch.StartNew();

        private static string ResolveKeyName(HttpContext http) =>
            http.Items.TryGetValue(ChatbotHttpContextKeys.ApiKeyName, out var nameObj)
                ? nameObj?.ToString() ?? "unknown"
                : "unknown";
    }
}
