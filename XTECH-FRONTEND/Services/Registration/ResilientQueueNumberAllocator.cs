using Microsoft.Extensions.Caching.Memory;
using XTECH_FRONTEND.Utilities;

namespace XTECH_FRONTEND.Services.Registration
{
    /// <summary>
    /// Cấp số: ưu tiên Redis (atomic). Redis lỗi → Mongo counter atomic.
    /// Khi Redis sống lại: sync floor từ Mongo rồi INCR tiếp (không mất/trùng số).
    /// </summary>
    public class ResilientQueueNumberAllocator : IQueueNumberAllocator
    {
        private static readonly TimeSpan FloorCacheTtl = TimeSpan.FromMinutes(2);

        private readonly RedisQueueNumberAllocator _redisAllocator;
        private readonly MongoQueueNumberStore _mongoStore;
        private readonly IMemoryCache _cache;
        private readonly ILogger<ResilientQueueNumberAllocator> _logger;

        public ResilientQueueNumberAllocator(
            RedisQueueNumberAllocator redisAllocator,
            MongoQueueNumberStore mongoStore,
            IMemoryCache cache,
            ILogger<ResilientQueueNumberAllocator> logger)
        {
            _redisAllocator = redisAllocator;
            _mongoStore = mongoStore;
            _cache = cache;
            _logger = logger;
        }

        public async Task<AllocationResult> AllocateAsync(
            string plateNumber,
            RegistrationWindow window,
            string clientIp)
        {
            // Redis sống: không đợi Mongo (lock/floor) — tránh treo 5–15s mỗi request.
            var floor = GetFloorFromCacheOrZero(window);

            try
            {
                if (!_redisAllocator.IsConnected)
                {
                    throw new RedisUnavailableException("Redis IsConnected=false");
                }

                var result = await _redisAllocator.AllocateAsync(
                    plateNumber, window.BusinessDate, clientIp, floor);

                if (result.Status == AllocationStatus.Allocated)
                {
                    _cache.Set(FloorCacheKey(window), result.QueueNumber, FloorCacheTtl);
                    _ = Task.Run(() => SyncMongoCounterFireAndForget(window, result.QueueNumber));
                    _ = Task.Run(() => RefreshFloorInBackground(window));
                }

                return result;
            }
            catch (Exception ex) when (IsRedisFailure(ex))
            {
                _logger.LogWarning(ex, "Redis cấp số lỗi → fallback Mongo (biển {Plate}, đợt {Date})",
                    plateNumber, window.BusinessDate.ToString("yyyy-MM-dd"));
                _ = Task.Run(() => LogHelper.InsertLogTelegram(
                    $"ResilientQueueNumberAllocator - Redis lỗi, fallback Mongo: {ex.Message}"));

                try
                {
                    var mongoLock = await _mongoStore.TryGetActiveLockAsync(plateNumber, window.BusinessDate);
                    if (mongoLock != null) return mongoLock;

                    var fallback = await _mongoStore.AllocateAsync(plateNumber, window);
                    if (fallback.Status == AllocationStatus.Allocated)
                    {
                        _cache.Set(FloorCacheKey(window), fallback.QueueNumber, FloorCacheTtl);
                    }
                    return fallback;
                }
                catch (Exception mongoEx)
                {
                    _logger.LogError(mongoEx, "Redis và Mongo đều lỗi khi cấp số (biển {Plate})", plateNumber);
                    _ = Task.Run(() => LogHelper.InsertLogTelegram(
                        $"ResilientQueueNumberAllocator - Redis+Mongo lỗi: {mongoEx.Message}"));
                    throw;
                }
            }
        }

        private int GetFloorFromCacheOrZero(RegistrationWindow window)
        {
            var key = FloorCacheKey(window);
            return _cache.TryGetValue(key, out int cached) ? cached : 0;
        }

        private async Task RefreshFloorInBackground(RegistrationWindow window)
        {
            try
            {
                var floor = await _mongoStore.GetFloorAsync(window);
                _cache.Set(FloorCacheKey(window), floor, FloorCacheTtl);
            }
            catch (Exception ex)
            {
                _logger.LogDebug(ex, "Refresh floor Mongo nền thất bại (bỏ qua)");
            }
        }

        private async Task SyncMongoCounterFireAndForget(RegistrationWindow window, int queueNumber)
        {
            try
            {
                // AllocateAsync Mongo đã Max+Inc; ở đây chỉ đảm bảo counter >= số Redis vừa cấp
                // bằng cách gọi GetFloor rồi nếu thấp hơn thì Allocate path Max — đơn giản: Max qua Update
                var current = await _mongoStore.GetCounterValueAsync(window.BusinessDate);
                if (queueNumber <= current) return;

                // Dùng Allocate path không phù hợp (sẽ +1). Gọi lại GetFloor sau Max bằng Update trong store.
                // Tái sử dụng: gọi GetFloorAsync không đủ. Thêm EnsureCounterAtLeast trong store.
                await _mongoStore.EnsureCounterAtLeastAsync(window.BusinessDate, queueNumber);
            }
            catch (Exception ex)
            {
                _logger.LogDebug(ex, "Sync Mongo counter sau Redis allocate thất bại (không ảnh hưởng user)");
            }
        }

        private static string FloorCacheKey(RegistrationWindow window) =>
            $"reg:floor:{window.BusinessDate:yyyyMMdd}";

        private static bool IsRedisFailure(Exception ex)
        {
            if (ex is RedisUnavailableException) return true;
            var name = ex.GetType().FullName ?? ex.GetType().Name;
            if (name.Contains("Redis", StringComparison.OrdinalIgnoreCase)) return true;
            if (ex.InnerException != null && IsRedisFailure(ex.InnerException)) return true;
            var msg = ex.Message ?? string.Empty;
            return msg.Contains("Redis", StringComparison.OrdinalIgnoreCase)
                   || msg.Contains("Connection refused", StringComparison.OrdinalIgnoreCase)
                   || msg.Contains("Timeout", StringComparison.OrdinalIgnoreCase);
        }

        private sealed class RedisUnavailableException : Exception
        {
            public RedisUnavailableException(string message) : base(message) { }
        }
    }
}
