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

        /// <summary>Danh sách key được phép gọi API.</summary>
        public List<ChatbotApiKeyEntry> Keys { get; set; } = new();
    }

    public class ChatbotApiKeyEntry
    {
        /// <summary>Tên định danh key (ghi audit log).</summary>
        public string Name { get; set; } = string.Empty;

        /// <summary>Giá trị secret của key.</summary>
        public string Key { get; set; } = string.Empty;

        /// <summary>Quyền: "read", "write". Write bao gồm luôn read.</summary>
        public List<string> Permissions { get; set; } = new();

        public bool IsEnabled { get; set; } = true;
    }
}
