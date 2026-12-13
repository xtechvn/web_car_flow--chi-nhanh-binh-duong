using Microsoft.AspNetCore.Mvc;

namespace WEB.CMS.Chatbot.Auth
{
    /// <summary>
    /// Yêu cầu API key chatbot với quyền tối thiểu (read hoặc write).
    /// </summary>
    [AttributeUsage(AttributeTargets.Class | AttributeTargets.Method, AllowMultiple = false, Inherited = true)]
    public sealed class ChatbotApiKeyAttribute : TypeFilterAttribute
    {
        public ChatbotApiKeyAttribute(string permission = ChatbotPermission.Read)
            : base(typeof(ChatbotApiKeyAuthorizationFilter))
        {
            Arguments = new object[] { permission };
        }
    }
}
