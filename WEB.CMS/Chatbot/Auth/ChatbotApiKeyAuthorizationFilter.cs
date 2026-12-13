using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.Filters;
using Microsoft.Extensions.Options;
using WEB.CMS.Chatbot.Models;

namespace WEB.CMS.Chatbot.Auth
{
    public sealed class ChatbotApiKeyAuthorizationFilter : IAuthorizationFilter
    {
        private readonly string _requiredPermission;
        private readonly ChatbotApiOptions _options;

        public ChatbotApiKeyAuthorizationFilter(string requiredPermission, IOptions<ChatbotApiOptions> options)
        {
            _requiredPermission = string.IsNullOrWhiteSpace(requiredPermission)
                ? ChatbotPermission.Read
                : requiredPermission.Trim().ToLowerInvariant();
            _options = options.Value ?? new ChatbotApiOptions();
        }

        public void OnAuthorization(AuthorizationFilterContext context)
        {
            var headerName = string.IsNullOrWhiteSpace(_options.HeaderName) ? "X-Api-Key" : _options.HeaderName;
            context.HttpContext.Request.Headers.TryGetValue(headerName, out var provided);

            var result = ChatbotApiKeyAuthenticator.Authenticate(_options, provided.ToString(), _requiredPermission);
            if (!result.Success)
            {
                var status = result.FailureCode == "FORBIDDEN" ? 403 : 401;
                context.Result = new ObjectResult(ChatbotApiEnvelope<object>.Fail(
                    result.FailureMessage ?? "Unauthorized",
                    result.FailureCode ?? "UNAUTHORIZED"))
                {
                    StatusCode = status
                };
                return;
            }

            context.HttpContext.Items[ChatbotHttpContextKeys.ApiKeyName] = result.KeyName;
            context.HttpContext.Items[ChatbotHttpContextKeys.Permissions] = result.Permissions;
        }
    }
}
