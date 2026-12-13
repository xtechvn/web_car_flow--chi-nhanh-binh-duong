using WEB.CMS.Chatbot.Cache;

namespace WEB.CMS.Chatbot.Models
{
    /// <summary>
    /// Cấu hình xác thực API chatbot (appsettings: ChatbotApi).
    /// Không hardcode key — đặt trong appsettings / secret store.
    /// </summary>
    public class ChatbotApiOptions
    {
        public const string SectionName = "ChatbotApi";

        /// <summary>Tên header chứa API key. Mặc định X-Api-Key.</summary>
        public string HeaderName { get; set; } = "X-Api-Key";

        public int DefaultPageSize { get; set; } = 20;
        public int MaxPageSize { get; set; } = 100;

        /// <summary>
        /// Bật endpoint ghi (register/status/notes). Mặc định false — chatbot chỉ Q&amp;A đọc.
        /// Khi false: write trả 404 và bị ẩn khỏi Swagger.
        /// </summary>
        public bool WritesEnabled { get; set; }

        /// <summary>Offset phút trước TIME_RESET khi đợt STT về 1 (khớp FE CounterResetOffsetMinutes).</summary>
        public int CounterResetOffsetMinutes { get; set; } = 5;

        /// <summary>Khóa biển số trùng (phút) — rule đăng ký FE.</summary>
        public int SamePlateLockMinutes { get; set; } = 15;

        /// <summary>Redis cache-aside + latency budget (p95 ≤ 300 ms).</summary>
        public ChatbotCacheOptions Cache { get; set; } = new();

        /// <summary>Danh sách key được phép gọi API.</summary>
        public List<ChatbotApiKeyEntry> Keys { get; set; } = new();
    }

    public class ChatbotApiKeyEntry
    {
        /// <summary>Tên định danh key (ghi audit log).</summary>
        public string Name { get; set; } = string.Empty;

        /// <summary>Giá trị secret của key.</summary>
        public string Key { get; set; } = string.Empty;

        /// <summary>Quyền: "driver", "read", "write". Write bao gồm read; read bao gồm driver endpoints.</summary>
        public List<string> Permissions { get; set; } = new();

        public bool IsEnabled { get; set; } = true;
    }
}
