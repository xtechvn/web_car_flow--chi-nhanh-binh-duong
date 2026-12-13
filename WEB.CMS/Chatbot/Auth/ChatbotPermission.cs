namespace WEB.CMS.Chatbot.Auth
{
    public static class ChatbotPermission
    {
        /// <summary>Chỉ driver/* và info/*.</summary>
        public const string Driver = "driver";

        /// <summary>Mọi endpoint đọc (gồm cả driver/*).</summary>
        public const string Read = "read";

        /// <summary>Ghi (hiện tắt mặc định qua WritesEnabled).</summary>
        public const string Write = "write";
    }

    public static class ChatbotHttpContextKeys
    {
        public const string ApiKeyName = "ChatbotApiKeyName";
        public const string Permissions = "ChatbotPermissions";
    }
}
