using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

namespace WEB.CMS.Chatbot.Services
{
    /// <summary>
    /// Shared CMS ↔ chatbot SSO token:
    /// base64url(payload_json_utf8) + "." + base64url(HMAC-SHA256(secret, payload_b64)).
    /// No padding on either segment.
    /// </summary>
    public static class ChatbotSsoTokenSigner
    {
        public const int MinSecretLength = 32;
        public const int TokenTtlSeconds = 120;

        public static bool IsSecretConfigured(string? secret) =>
            !string.IsNullOrEmpty(secret) && secret.Length >= MinSecretLength;

        /// <summary>
        /// Relative path starting with "/" and not "//"; otherwise null (drop).
        /// </summary>
        public static string? SanitizeNextPath(string? next)
        {
            if (string.IsNullOrWhiteSpace(next)) return null;
            var path = next.Trim();
            if (!path.StartsWith('/')) return null;
            if (path.StartsWith("//", StringComparison.Ordinal)) return null;
            return path;
        }

        public static string CreateNonceHex()
        {
            Span<byte> bytes = stackalloc byte[16];
            RandomNumberGenerator.Fill(bytes);
            return Convert.ToHexString(bytes).ToLowerInvariant();
        }

        public static string BuildPayloadJson(
            string sub,
            string name,
            string uname,
            IEnumerable<string>? roles,
            long iat,
            long exp,
            string nonce)
        {
            // Compact JSON, fixed key order — must match Python and golden vector.
            // Order: v, sub, name, uname, roles, iat, exp, nonce
            using var stream = new MemoryStream();
            using (var writer = new Utf8JsonWriter(stream))
            {
                writer.WriteStartObject();
                writer.WriteNumber("v", 1);
                writer.WriteString("sub", sub ?? string.Empty);
                writer.WriteString("name", name ?? string.Empty);
                writer.WriteString("uname", uname ?? string.Empty);
                writer.WritePropertyName("roles");
                writer.WriteStartArray();
                if (roles != null)
                {
                    foreach (var role in roles)
                    {
                        if (!string.IsNullOrWhiteSpace(role))
                            writer.WriteStringValue(role.Trim());
                    }
                }
                writer.WriteEndArray();
                writer.WriteNumber("iat", iat);
                writer.WriteNumber("exp", exp);
                writer.WriteString("nonce", nonce ?? string.Empty);
                writer.WriteEndObject();
            }
            return Encoding.UTF8.GetString(stream.ToArray());
        }

        public static string Sign(string secret, string payloadJson)
        {
            if (!IsSecretConfigured(secret))
                throw new InvalidOperationException("Chatbot SSO secret is not configured.");

            var payloadB64 = ToBase64Url(Encoding.UTF8.GetBytes(payloadJson));
            using var hmac = new HMACSHA256(Encoding.UTF8.GetBytes(secret));
            var sig = hmac.ComputeHash(Encoding.UTF8.GetBytes(payloadB64));
            var sigB64 = ToBase64Url(sig);
            return payloadB64 + "." + sigB64;
        }

        public static string Sign(
            string secret,
            string sub,
            string name,
            string uname,
            IEnumerable<string>? roles,
            long iat,
            string nonce)
        {
            var exp = iat + TokenTtlSeconds;
            var json = BuildPayloadJson(sub, name, uname, roles, iat, exp, nonce);
            return Sign(secret, json);
        }

        public static string ToBase64Url(byte[] data)
        {
            return Convert.ToBase64String(data)
                .TrimEnd('=')
                .Replace('+', '-')
                .Replace('/', '_');
        }

        public static string BuildRedirectUrl(string baseUrl, string token, string? next)
        {
            var root = (baseUrl ?? string.Empty).TrimEnd('/');
            if (string.IsNullOrWhiteSpace(root))
                root = "http://127.0.0.1:8000";

            var safeNext = SanitizeNextPath(next);
            var sb = new StringBuilder();
            sb.Append(root);
            sb.Append("/auth/cms?token=");
            sb.Append(Uri.EscapeDataString(token));
            if (safeNext != null)
            {
                sb.Append("&next=");
                sb.Append(Uri.EscapeDataString(safeNext));
            }
            return sb.ToString();
        }
    }
}
