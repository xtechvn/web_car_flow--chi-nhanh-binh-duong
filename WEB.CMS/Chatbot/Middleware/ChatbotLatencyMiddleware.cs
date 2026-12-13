using System.Diagnostics;
using Microsoft.Extensions.Options;
using WEB.CMS.Chatbot.Cache;
using WEB.CMS.Chatbot.Models;

namespace WEB.CMS.Chatbot.Middleware
{
    /// <summary>
    /// Per-request latency for /api/chatbot: Server-Timing header, structured log, warn if &gt; budget.
    /// </summary>
    public sealed class ChatbotLatencyMiddleware
    {
        private readonly RequestDelegate _next;
        private readonly ILogger<ChatbotLatencyMiddleware> _logger;

        public ChatbotLatencyMiddleware(RequestDelegate next, ILogger<ChatbotLatencyMiddleware> logger)
        {
            _next = next;
            _logger = logger;
        }

        public async Task InvokeAsync(HttpContext context, IOptions<ChatbotApiOptions> options)
        {
            if (!context.Request.Path.StartsWithSegments("/api/chatbot"))
            {
                await _next(context);
                return;
            }

            var budget = options.Value?.Cache?.LatencyBudgetMs ?? 300;
            var sw = Stopwatch.StartNew();
            try
            {
                await _next(context);
            }
            finally
            {
                sw.Stop();
                var totalMs = sw.ElapsedMilliseconds;
                var cache = context.Items.TryGetValue(ChatbotCacheHelper.HttpItems.CacheOutcome, out var c)
                    ? c?.ToString() ?? "n/a"
                    : "n/a";
                var cacheMs = context.Items.TryGetValue(ChatbotCacheHelper.HttpItems.CacheMs, out var cm) && cm is long cml
                    ? cml
                    : 0L;
                var sqlMs = context.Items.TryGetValue(ChatbotCacheHelper.HttpItems.SqlMs, out var sm) && sm is long sml
                    ? sml
                    : 0L;

                var endpoint = $"{context.Request.Method} {context.Request.Path}";
                var serverTiming =
                    $"total;dur={totalMs}, cache;dur={cacheMs};desc=\"{cache}\", sql;dur={sqlMs}";

                try
                {
                    if (!context.Response.HasStarted)
                        context.Response.Headers["Server-Timing"] = serverTiming;
                }
                catch
                {
                    /* ignore */
                }

                _logger.LogInformation(
                    "ChatbotLatency endpoint={Endpoint} totalMs={TotalMs} cache={Cache} cacheMs={CacheMs} sqlMs={SqlMs} status={Status}",
                    endpoint, totalMs, cache, cacheMs, sqlMs, context.Response.StatusCode);

                if (totalMs > budget)
                {
                    _logger.LogWarning(
                        "ChatbotLatencyBudgetExceeded endpoint={Endpoint} totalMs={TotalMs} budgetMs={BudgetMs} cache={Cache} sqlMs={SqlMs}",
                        endpoint, totalMs, budget, cache, sqlMs);
                }
            }
        }
    }
}
