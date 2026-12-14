namespace WEB.CMS.Chatbot.Cache
{
    /// <summary>TTL / Redis settings nested under ChatbotApi:Cache.</summary>
    public sealed class ChatbotCacheOptions
    {
        public bool Enabled { get; set; } = true;

        /// <summary>Reuse CMS Redis:Database:db_common when null.</summary>
        public int? RedisDb { get; set; }

        /// <summary>Fail-open timeout for Redis get/set (ms).</summary>
        public int RedisTimeoutMs { get; set; } = 50;

        /// <summary>SqlCommand.CommandTimeout (seconds) for chatbot SPs.</summary>
        public int SqlCommandTimeoutSeconds { get; set; } = 2;

        /// <summary>v3 bumps cache after open unmask (full phones/plates).</summary>
        public string KeyPrefix { get; set; } = "chatbot:binh_duong:v3";

        /// <summary>Warn when total request latency exceeds this (ms). Owner budget p95 ≤ 300.</summary>
        public int LatencyBudgetMs { get; set; } = 300;

        // TTLs (seconds) — short for live boards; longer for stable config
        public int TtlDriverLiveSeconds { get; set; } = 5;
        public int TtlTroughsSeconds { get; set; } = 5;
        public int TtlWeighingExceptionsSeconds { get; set; } = 15;
        public int TtlInspectionsExpiringSeconds { get; set; } = 30;
        public int TtlObdDailySeconds { get; set; } = 30;
        public int TtlStatsSeconds { get; set; } = 20;
        public int TtlVehiclesSeconds { get; set; } = 10;
        public int TtlVehiclesAudioSeconds { get; set; } = 10;
        public int TtlRegistrationRulesSeconds { get; set; } = 120;
        public int TtlLookupsSeconds { get; set; } = 300;
    }
}
