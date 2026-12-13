using System.Security.Cryptography;
using System.Text;
using WEB.CMS.Chatbot.Models;

namespace WEB.CMS.Chatbot.Auth
{
    /// <summary>
    /// Xác thực API key chatbot (fixed-time compare). Testable không phụ thuộc HttpContext.
    /// </summary>
    public static class ChatbotApiKeyAuthenticator
    {
        public sealed class AuthResult
        {
            public bool Success { get; init; }
            public string? KeyName { get; init; }
            public IReadOnlyList<string> Permissions { get; init; } = Array.Empty<string>();
            public string? FailureCode { get; init; }
            public string? FailureMessage { get; init; }
        }

        public static AuthResult Authenticate(ChatbotApiOptions options, string? providedKey, string requiredPermission)
        {
            if (options?.Keys == null || options.Keys.Count == 0)
            {
                return new AuthResult
                {
                    Success = false,
                    FailureCode = "AUTH_NOT_CONFIGURED",
                    FailureMessage = "ChatbotApi:Keys chưa được cấu hình"
                };
            }

            if (string.IsNullOrWhiteSpace(providedKey))
            {
                return new AuthResult
                {
                    Success = false,
                    FailureCode = "UNAUTHORIZED",
                    FailureMessage = $"Thiếu header {(string.IsNullOrWhiteSpace(options.HeaderName) ? "X-Api-Key" : options.HeaderName)}"
                };
            }

            ChatbotApiKeyEntry? matched = null;
            foreach (var entry in options.Keys.Where(k => k.IsEnabled && !string.IsNullOrEmpty(k.Key)))
            {
                if (FixedTimeEquals(entry.Key, providedKey))
                {
                    matched = entry;
                    break;
                }
            }

            if (matched == null)
            {
                return new AuthResult
                {
                    Success = false,
                    FailureCode = "UNAUTHORIZED",
                    FailureMessage = "Sai hoặc thiếu API key"
                };
            }

            var perms = NormalizePermissions(matched.Permissions);
            if (!HasPermission(perms, requiredPermission))
            {
                return new AuthResult
                {
                    Success = false,
                    KeyName = matched.Name,
                    Permissions = perms,
                    FailureCode = "FORBIDDEN",
                    FailureMessage = $"API key '{matched.Name}' không có quyền '{requiredPermission}'"
                };
            }

            return new AuthResult
            {
                Success = true,
                KeyName = string.IsNullOrWhiteSpace(matched.Name) ? "unnamed" : matched.Name.Trim(),
                Permissions = perms
            };
        }

        public static bool HasPermission(IEnumerable<string> permissions, string required)
        {
            var set = new HashSet<string>(permissions ?? Array.Empty<string>(), StringComparer.OrdinalIgnoreCase);
            if (string.Equals(required, ChatbotPermission.Read, StringComparison.OrdinalIgnoreCase))
            {
                // write implies read
                return set.Contains(ChatbotPermission.Read) || set.Contains(ChatbotPermission.Write);
            }
            if (string.Equals(required, ChatbotPermission.Write, StringComparison.OrdinalIgnoreCase))
            {
                return set.Contains(ChatbotPermission.Write);
            }
            return set.Contains(required);
        }

        public static IReadOnlyList<string> NormalizePermissions(IEnumerable<string>? permissions)
        {
            if (permissions == null) return Array.Empty<string>();
            return permissions
                .Where(p => !string.IsNullOrWhiteSpace(p))
                .Select(p => p.Trim().ToLowerInvariant())
                .Distinct()
                .ToList();
        }

        public static bool FixedTimeEquals(string expected, string provided)
        {
            var a = Encoding.UTF8.GetBytes(expected);
            var b = Encoding.UTF8.GetBytes(provided);
            return a.Length == b.Length && CryptographicOperations.FixedTimeEquals(a, b);
        }
    }
}
