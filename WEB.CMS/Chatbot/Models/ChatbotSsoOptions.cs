namespace WEB.CMS.Chatbot.Models
{
    /// <summary>
    /// CMS → Python chatbot browser SSO (appsettings section "Chatbot").
    /// Distinct from ChatbotApi (HTTP API keys for LangGraph tools).
    /// </summary>
    public sealed class ChatbotSsoOptions
    {
        public const string SectionName = "Chatbot";

        /// <summary>Python chatbot base URL. Default http://127.0.0.1:8000</summary>
        public string BaseUrl { get; set; } = "http://127.0.0.1:8000";

        /// <summary>
        /// Shared HMAC secret (≥32 chars). Set via env Chatbot__SsoSecret — never commit a real value.
        /// </summary>
        public string SsoSecret { get; set; } = string.Empty;
    }
}
