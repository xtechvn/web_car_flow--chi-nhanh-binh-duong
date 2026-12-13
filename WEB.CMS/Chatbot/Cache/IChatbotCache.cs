namespace WEB.CMS.Chatbot.Cache
{
    public enum ChatbotCacheOutcome
    {
        Hit,
        Miss,
        Bypass,
        Error
    }

    public interface IChatbotCache
    {
        Task<(T? Value, ChatbotCacheOutcome Outcome, long CacheMs)> TryGetAsync<T>(
            string endpoint,
            string paramHash,
            CancellationToken ct = default);

        Task SetAsync<T>(
            string endpoint,
            string paramHash,
            T value,
            TimeSpan ttl,
            CancellationToken ct = default);

        /// <summary>
        /// Optional generation bump (manual / future owner-approved hooks).
        /// Production invalidation is TTL-only — CMS write paths do not call this.
        /// </summary>
        Task BumpGenerationAsync(CancellationToken ct = default);

        void BumpGenerationFireAndForget(string? plateHint = null);
    }
}
