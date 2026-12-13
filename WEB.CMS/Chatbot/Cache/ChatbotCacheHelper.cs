using System.Diagnostics;
using Microsoft.Extensions.Options;
using WEB.CMS.Chatbot.Models;

namespace WEB.CMS.Chatbot.Cache
{
    /// <summary>Cache-aside helper used by query services; records hit/miss + SQL ms into HttpContext.</summary>
    public sealed class ChatbotCacheHelper
    {
        public static class HttpItems
        {
            public const string CacheOutcome = "ChatbotCacheOutcome";
            public const string CacheMs = "ChatbotCacheMs";
            public const string SqlMs = "ChatbotSqlMs";
        }

        private readonly IChatbotCache _cache;
        private readonly ChatbotCacheOptions _opts;
        private readonly IHttpContextAccessor _http;

        public ChatbotCacheHelper(
            IChatbotCache cache,
            IOptions<ChatbotApiOptions> options,
            IHttpContextAccessor http)
        {
            _cache = cache;
            _opts = options.Value?.Cache ?? new ChatbotCacheOptions();
            _http = http;
        }

        public ChatbotCacheOptions Options => _opts;

        public async Task<T> GetOrLoadAsync<T>(
            string endpoint,
            string paramHash,
            TimeSpan ttl,
            Func<CancellationToken, Task<T>> load,
            CancellationToken ct = default)
        {
            var (cached, outcome, cacheMs) = await _cache.TryGetAsync<T>(endpoint, paramHash, ct);
            RecordCache(outcome, cacheMs);

            if (outcome == ChatbotCacheOutcome.Hit && cached is not null)
                return cached;

            var sw = Stopwatch.StartNew();
            var value = await load(ct);
            sw.Stop();
            RecordSql(sw.ElapsedMilliseconds);

            if (value is not null)
                await _cache.SetAsync(endpoint, paramHash, value, ttl, ct);

            return value;
        }

        private void RecordCache(ChatbotCacheOutcome outcome, long ms)
        {
            var ctx = _http.HttpContext;
            if (ctx == null) return;
            ctx.Items[HttpItems.CacheOutcome] = outcome.ToString().ToLowerInvariant();
            ctx.Items[HttpItems.CacheMs] = ms;
        }

        private void RecordSql(long ms)
        {
            var ctx = _http.HttpContext;
            if (ctx == null) return;
            var prev = ctx.Items.TryGetValue(HttpItems.SqlMs, out var o) && o is long l ? l : 0L;
            ctx.Items[HttpItems.SqlMs] = prev + ms;
        }
    }
}
