using System.Security.Claims;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Options;
using Repositories.IRepositories;
using WEB.CMS.Chatbot.Models;
using WEB.CMS.Chatbot.Services;

namespace WEB.CMS.Controllers
{
    /// <summary>
    /// Browser SSO bridge: CMS cookie session → signed token → Python chatbot /auth/cms.
    /// Not part of /api/chatbot (API-key) surface.
    /// </summary>
    [Authorize]
    [Route("chatbot")]
    public class ChatbotSsoController : Controller
    {
        private readonly ChatbotSsoOptions _options;
        private readonly IUserRepository _users;
        private readonly ILogger<ChatbotSsoController> _logger;

        public ChatbotSsoController(
            IOptions<ChatbotSsoOptions> options,
            IUserRepository users,
            ILogger<ChatbotSsoController> logger)
        {
            _options = options.Value ?? new ChatbotSsoOptions();
            _users = users;
            _logger = logger;
        }

        /// <summary>
        /// GET /chatbot/sso?next=/optional/relative/path
        /// Requires authenticated CMS cookie user. Redirects 302 to Chatbot BaseUrl.
        /// </summary>
        [HttpGet("sso")]
        public async Task<IActionResult> Sso([FromQuery] string? next = null)
        {
            if (!ChatbotSsoTokenSigner.IsSecretConfigured(_options.SsoSecret))
            {
                _logger.LogWarning(
                    "Chatbot SSO misconfigured: Chatbot:SsoSecret is missing or shorter than {Min} characters. Refusing to issue token.",
                    ChatbotSsoTokenSigner.MinSecretLength);
                return Content(MisconfiguredHtml(), "text/html; charset=utf-8");
            }

            var sub = User.FindFirstValue(ClaimTypes.NameIdentifier);
            var uname = User.FindFirstValue(ClaimTypes.Name) ?? string.Empty;
            if (string.IsNullOrWhiteSpace(sub))
            {
                _logger.LogWarning("Chatbot SSO: authenticated principal missing NameIdentifier claim.");
                return Content(MisconfiguredHtml("Không xác định được tài khoản đăng nhập. Vui lòng đăng nhập lại."),
                    "text/html; charset=utf-8");
            }

            var name = await ResolveDisplayNameAsync(sub, uname);
            var roles = await ResolveRolesAsync(sub);
            var iat = DateTimeOffset.UtcNow.ToUnixTimeSeconds();
            var nonce = ChatbotSsoTokenSigner.CreateNonceHex();
            var token = ChatbotSsoTokenSigner.Sign(_options.SsoSecret, sub, name, uname, roles, iat, nonce);
            var redirect = ChatbotSsoTokenSigner.BuildRedirectUrl(_options.BaseUrl, token, next);
            return Redirect(redirect);
        }

        private async Task<string> ResolveDisplayNameAsync(string sub, string uname)
        {
            try
            {
                if (long.TryParse(sub, out var id) && id > 0)
                {
                    var user = await _users.GetById(id);
                    if (user != null && !string.IsNullOrWhiteSpace(user.FullName))
                        return user.FullName.Trim();
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Chatbot SSO: could not load FullName for user id claim; falling back to username.");
            }

            return string.IsNullOrWhiteSpace(uname) ? sub : uname;
        }

        /// <summary>
        /// Role names from dbo.Role via UserRole (IUserRepository.GetUserActiveRoleList).
        /// Cookie ClaimTypes.Role only stores numeric RoleIds — names are loaded from DB for the SSO payload.
        /// </summary>
        private async Task<IReadOnlyList<string>> ResolveRolesAsync(string sub)
        {
            try
            {
                if (!int.TryParse(sub, out var id) || id <= 0)
                    return Array.Empty<string>();

                var roles = await _users.GetUserActiveRoleList(id);
                if (roles == null || roles.Count == 0)
                    return Array.Empty<string>();

                return roles
                    .Select(r => r?.Name?.Trim())
                    .Where(n => !string.IsNullOrWhiteSpace(n))
                    .Distinct(StringComparer.OrdinalIgnoreCase)
                    .OrderBy(n => n, StringComparer.OrdinalIgnoreCase)
                    .Cast<string>()
                    .ToList();
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Chatbot SSO: could not load roles for user; emitting empty roles[].");
                return Array.Empty<string>();
            }
        }

        private static string MisconfiguredHtml(string? detail = null)
        {
            var body = detail
                ?? "Trợ lý Chatbot chưa được cấu hình trên máy chủ (thiếu khóa SSO). Vui lòng liên hệ IT.";
            return
                "<!DOCTYPE html><html lang=\"vi\"><head><meta charset=\"utf-8\"/>" +
                "<meta name=\"viewport\" content=\"width=device-width,initial-scale=1\"/>" +
                "<title>Trợ lý Chatbot</title>" +
                "<style>body{font-family:system-ui,sans-serif;max-width:36rem;margin:3rem auto;padding:0 1rem;color:#222}" +
                "h1{font-size:1.25rem}p{line-height:1.5;color:#444}a{color:#0b5}</style></head><body>" +
                "<h1>Không mở được Trợ lý Chatbot</h1>" +
                "<p>" + System.Net.WebUtility.HtmlEncode(body) + "</p>" +
                "<p><a href=\"/\">← Về trang chủ CMS</a></p>" +
                "</body></html>";
        }
    }
}
