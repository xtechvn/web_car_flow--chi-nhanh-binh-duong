namespace WEB.CMS.Chatbot.Auth
{
    public static class ChatbotPermission
    {
        public const string Read = "read";
        public const string Write = "write";
    }

    public static class ChatbotHttpContextKeys
    {
        public const string ApiKeyName = "ChatbotApiKeyName";
        public const string Permissions = "ChatbotPermissions";
    }
}
