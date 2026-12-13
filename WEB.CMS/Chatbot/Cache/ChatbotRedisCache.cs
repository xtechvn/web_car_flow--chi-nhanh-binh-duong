using System.Diagnostics;
using System.Text.Json;
using Microsoft.Extensions.Options;
using WEB.CMS.Chatbot.Models;
using WEB.CMS.Services;

namespace WEB.CMS.Chatbot.Cache
{
    /// <summary>
    /// Cache-aside over existing <see cref="RedisConn"/>. Fail-open: Redis down/slow → miss → SQL.
    /// </summary>
    public sealed class ChatbotRedisCache : IChatbotCache
    {
        private static readonly JsonSerializerOptions JsonOpts = new()
        {
            PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
            DefaultIgnoreCondition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull
        };

        private readonly RedisConn _redis;
        private readonly ChatbotCacheOptions _cache;
        private readonly IConfiguration _configuration;
        private readonly ILogger<ChatbotRedisCache> _logger;
        private readonly int _dbIndex;

        public ChatbotRedisCache(
            RedisConn redis,
            IOptions<ChatbotApiOptions> apiOptions,
            IConfiguration configuration,
            ILogger<ChatbotRedisCache> logger)
        {
            _redis = redis;
            _cache = apiOptions.Value?.Cache ?? new ChatbotCacheOptions();
            _configuration = configuration;
            _logger = logger;
            _dbIndex = _cache.RedisDb
                       ?? TryParseInt(_configuration["Redis:Database:db_common"])
                       ?? 15;
        }

        public async Task<(T? Value, ChatbotCacheOutcome Outcome, long CacheMs)> TryGetAsync<T>(
            string endpoint,
            string paramHash,
            CancellationToken ct = default)
        {
            if (!_cache.Enabled)
                return (default, ChatbotCacheOutcome.Bypass, 0);

            var sw = Stopwatch.StartNew();
            try
            {
                if (!EnsureReady())
                    return (default, ChatbotCacheOutcome.Bypass, sw.ElapsedMilliseconds);

                var gen = await GetGenerationAsync(ct);
                var key = ChatbotCacheKeys.Build(_cache.KeyPrefix, gen, endpoint, paramHash);
                var raw = await WithTimeout(_redis.GetAsync(key, _dbIndex), ct);
                sw.Stop();

                if (string.IsNullOrEmpty(raw))
                    return (default, ChatbotCacheOutcome.Miss, sw.ElapsedMilliseconds);

                var value = JsonSerializer.Deserialize<T>(raw, JsonOpts);
                return (value, ChatbotCacheOutcome.Hit, sw.ElapsedMilliseconds);
            }
            catch (Exception ex)
            {
                sw.Stop();
                _logger.LogDebug(ex, "Chatbot cache get fail-open endpoint={Endpoint}", endpoint);
                return (default, ChatbotCacheOutcome.Error, sw.ElapsedMilliseconds);
            }
        }

        public async Task SetAsync<T>(
            string endpoint,
            string paramHash,
            T value,
            TimeSpan ttl,
            CancellationToken ct = default)
        {
            if (!_cache.Enabled || value is null) return;

            try
            {
                if (!EnsureReady()) return;

                var gen = await GetGenerationAsync(ct);
                var key = ChatbotCacheKeys.Build(_cache.KeyPrefix, gen, endpoint, paramHash);
                var json = JsonSerializer.Serialize(value, JsonOpts);
                await WithTimeout(_redis.SetAsync(key, json, ttl, _dbIndex), ct);
            }
            catch (Exception ex)
            {
                _logger.LogDebug(ex, "Chatbot cache set fail-open endpoint={Endpoint}", endpoint);
            }
        }

        public async Task BumpGenerationAsync(CancellationToken ct = default)
        {
            if (!_cache.Enabled) return;
            try
            {
                if (!EnsureReady()) return;
                var key = ChatbotCacheKeys.GenerationKey(_cache.KeyPrefix);
                // Store as string int; INCR via get+set to stay on RedisConn API surface
                var current = await WithTimeout(_redis.GetAsync(key, _dbIndex), ct);
                var next = (long.TryParse(current, out var n) ? n : 0) + 1;
                await WithTimeout(
                    _redis.SetAsync(key, next.ToString(), TimeSpan.FromDays(7), _dbIndex),
                    ct);
                _logger.LogInformation("Chatbot cache generation bumped to {Generation}", next);
            }
            catch (Exception ex)
            {
                _logger.LogDebug(ex, "Chatbot cache bump fail-open");
            }
        }

        public void BumpGenerationFireAndForget(string? plateHint = null)
        {
            _ = Task.Run(async () =>
            {
                try
                {
                    await BumpGenerationAsync();
                    if (!string.IsNullOrWhiteSpace(plateHint))
                        _logger.LogDebug("Chatbot cache bump after plate change (hashed only)");
                }
                catch
                {
                    /* fail-open */
                }
            });
        }

        private async Task<long> GetGenerationAsync(CancellationToken ct)
        {
            try
            {
                var key = ChatbotCacheKeys.GenerationKey(_cache.KeyPrefix);
                var raw = await WithTimeout(_redis.GetAsync(key, _dbIndex), ct);
                return long.TryParse(raw, out var n) ? n : 0;
            }
            catch
            {
                return 0;
            }
        }

        private bool EnsureReady()
        {
            try
            {
                return _redis.EnsureConnected();
            }
            catch
            {
                return false;
            }
        }

        private async Task<T> WithTimeout<T>(Task<T> task, CancellationToken ct)
        {
            var timeoutMs = _cache.RedisTimeoutMs <= 0 ? 50 : _cache.RedisTimeoutMs;
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct);
            linked.CancelAfter(timeoutMs);
            var delay = Task.Delay(timeoutMs + 5, linked.Token);
            var completed = await Task.WhenAny(task, delay);
            if (completed != task)
                throw new TimeoutException($"Redis exceeded {timeoutMs}ms");
            return await task;
        }

        private async Task WithTimeout(Task task, CancellationToken ct)
        {
            var timeoutMs = _cache.RedisTimeoutMs <= 0 ? 50 : _cache.RedisTimeoutMs;
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct);
            linked.CancelAfter(timeoutMs);
            var delay = Task.Delay(timeoutMs + 5, linked.Token);
            var completed = await Task.WhenAny(task, delay);
            if (completed != task)
                throw new TimeoutException($"Redis exceeded {timeoutMs}ms");
            await task;
        }

        private static int? TryParseInt(string? s) =>
            int.TryParse(s, out var n) ? n : null;
    }
}
