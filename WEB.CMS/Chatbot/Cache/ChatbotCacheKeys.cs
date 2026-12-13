using System.Security.Cryptography;
using System.Text;

namespace WEB.CMS.Chatbot.Cache
{
    public static class ChatbotCacheKeys
    {
        public const string GenerationSuffix = "gen";

        public static string HashIdentity(string normalizedPlate, string phoneLast4)
        {
            var raw = $"{normalizedPlate}|{phoneLast4}";
            var hash = SHA256.HashData(Encoding.UTF8.GetBytes(raw));
            return Convert.ToHexString(hash).ToLowerInvariant()[..16];
        }

        public static string HashParams(params string?[] parts)
        {
            var raw = string.Join("|", parts.Select(p => p ?? ""));
            var hash = SHA256.HashData(Encoding.UTF8.GetBytes(raw));
            return Convert.ToHexString(hash).ToLowerInvariant()[..16];
        }

        public static string GenerationKey(string prefix) => $"{prefix}:{GenerationSuffix}";

        public static string Build(string prefix, long generation, string endpoint, string paramHash) =>
            $"{prefix}:g{generation}:{endpoint}:{paramHash}";
    }
}
