using System.Text.Json;
using Utilities;
using WEB.CMS.Chatbot.Auth;

namespace WEB.CMS.Chatbot.Services
{
    /// <summary>
    /// Audit mọi thao tác ghi của chatbot qua ILogger + Telegram (LogHelper hiện có của dự án).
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
            var keyName = http.Items.TryGetValue(ChatbotHttpContextKeys.ApiKeyName, out var nameObj)
                ? nameObj?.ToString() ?? "unknown"
                : "unknown";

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
    }
}
