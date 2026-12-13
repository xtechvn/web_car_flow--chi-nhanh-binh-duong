using System.Collections.Concurrent;
using System.Text.Json;
using WEB.CMS.Chatbot.Cache;

namespace WEB.CMS.Tests.Fakes;

/// <summary>In-memory IChatbotCache for unit tests (supports fail-open simulation).</summary>
public sealed class MemoryChatbotCache : IChatbotCache
{
    private readonly ConcurrentDictionary<string, (string Json, DateTime Expires)> _store = new();
    private long _generation;
    private static readonly JsonSerializerOptions JsonOpts = new() { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };

    public bool FailOpen { get; set; }
    public int GetCount { get; private set; }
    public int SetCount { get; private set; }
    public int HitCount { get; private set; }
    public long Generation => Interlocked.Read(ref _generation);

    public Task<(T? Value, ChatbotCacheOutcome Outcome, long CacheMs)> TryGetAsync<T>(
        string endpoint, string paramHash, CancellationToken ct = default)
    {
        GetCount++;
        if (FailOpen)
            return Task.FromResult<(T?, ChatbotCacheOutcome, long)>((default, ChatbotCacheOutcome.Error, 1));

        var key = ChatbotCacheKeys.Build("chatbot:binh_duong", Generation, endpoint, paramHash);
        if (_store.TryGetValue(key, out var entry) && entry.Expires > DateTime.UtcNow)
        {
            HitCount++;
            var value = JsonSerializer.Deserialize<T>(entry.Json, JsonOpts);
            return Task.FromResult((value, ChatbotCacheOutcome.Hit, 1L));
        }

        return Task.FromResult<(T?, ChatbotCacheOutcome, long)>((default, ChatbotCacheOutcome.Miss, 1));
    }

    public Task SetAsync<T>(string endpoint, string paramHash, T value, TimeSpan ttl, CancellationToken ct = default)
    {
        if (FailOpen) return Task.CompletedTask;
        SetCount++;
        var key = ChatbotCacheKeys.Build("chatbot:binh_duong", Generation, endpoint, paramHash);
        _store[key] = (JsonSerializer.Serialize(value, JsonOpts), DateTime.UtcNow.Add(ttl));
        return Task.CompletedTask;
    }

    public Task BumpGenerationAsync(CancellationToken ct = default)
    {
        Interlocked.Increment(ref _generation);
        return Task.CompletedTask;
    }

    public void BumpGenerationFireAndForget(string? plateHint = null) =>
        _ = BumpGenerationAsync();
}
