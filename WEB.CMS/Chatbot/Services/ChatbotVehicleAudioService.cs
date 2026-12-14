using Microsoft.Extensions.Options;
using WEB.CMS.Chatbot.Cache;
using WEB.CMS.Chatbot.Data;
using WEB.CMS.Chatbot.Models;

namespace WEB.CMS.Chatbot.Services
{
    public sealed class ChatbotVehicleAudioService
    {
        private readonly IChatbotReadRepository _repo;
        private readonly ChatbotCacheHelper _cache;
        private readonly ChatbotAudioReachabilityService _reachability;
        private readonly ChatbotApiOptions _options;

        public ChatbotVehicleAudioService(
            IChatbotReadRepository repo,
            ChatbotCacheHelper cache,
            ChatbotAudioReachabilityService reachability,
            IOptions<ChatbotApiOptions> options)
        {
            _repo = repo;
            _cache = cache;
            _reachability = reachability;
            _options = options.Value ?? new ChatbotApiOptions();
        }

        /// <summary>
        /// Returns null when no trips and no history (caller maps to 404).
        /// </summary>
        public Task<ChatbotVehicleAudioDto?> GetAsync(
            string? plate,
            int? vehicleInspectionId,
            DateTime? date,
            int top,
            bool checkReachable)
        {
            var norm = ChatbotPlateNormalizer.Normalize(plate);
            if (top <= 0) top = 20;
            if (top > 100) top = 100;

            var ttl = TimeSpan.FromSeconds(
                _cache.Options.TtlVehiclesAudioSeconds > 0
                    ? _cache.Options.TtlVehiclesAudioSeconds
                    : _cache.Options.TtlVehiclesSeconds);

            var paramHash = ChatbotCacheKeys.HashParams(
                "v3",
                norm,
                vehicleInspectionId?.ToString(),
                date?.ToString("yyyy-MM-dd"),
                top.ToString(),
                checkReachable ? "1" : "0");

            return _cache.GetOrLoadAsync(
                "vehicles/audio",
                paramHash,
                ttl,
                ct => LoadAsync(norm, vehicleInspectionId, date, top, checkReachable, ct));
        }

        private async Task<ChatbotVehicleAudioDto?> LoadAsync(
            string? normalizedPlate,
            int? vehicleInspectionId,
            DateTime? date,
            int top,
            bool checkReachable,
            CancellationToken ct)
        {
            var (trips, history, clips) = await _repo.GetVehicleAudioAsync(
                string.IsNullOrEmpty(normalizedPlate) ? null : normalizedPlate,
                vehicleInspectionId,
                date,
                top,
                ct);

            if ((trips == null || trips.Count == 0) && (history == null || history.Count == 0))
                return null;

            var clipByNo = (clips ?? Array.Empty<ChatbotTroughAudioClipRow>())
                .Where(c => c.TroughNo > 0 && !string.IsNullOrWhiteSpace(c.AudioUrl))
                .GroupBy(c => c.TroughNo)
                .ToDictionary(g => g.Key, g => g.First().AudioUrl);

            var plate = trips?.FirstOrDefault(t => !string.IsNullOrWhiteSpace(t.Plate))?.Plate
                ?? history?.FirstOrDefault(h => !string.IsNullOrWhiteSpace(h.Plate))?.Plate
                ?? normalizedPlate;

            var tripDtos = (trips ?? Array.Empty<ChatbotVehicleAudioTripRow>())
                .Select(t =>
                {
                    var troughNo = t.TroughNo;
                    var troughClip = t.TroughNumberAudioUrl;
                    if (string.IsNullOrWhiteSpace(troughClip) && troughNo is > 0
                        && clipByNo.TryGetValue(troughNo.Value, out var clipUrl))
                        troughClip = clipUrl;

                    return new ChatbotVehicleAudioTripDto
                    {
                        VehicleInspectionId = t.VehicleInspectionId,
                        RegisterDate = t.RegisterDateOnline,
                        ScaleAudioUrl = NullIfEmpty(t.ScaleAudioUrl),
                        TroughAudioUrl = NullIfEmpty(t.TroughAudioUrl),
                        TroughNo = troughNo,
                        TroughNumberAudioUrl = NullIfEmpty(troughClip)
                    };
                })
                .ToList();

            var historyDtos = (history ?? Array.Empty<ChatbotVehicleAudioHistoryRow>())
                .Select(h =>
                {
                    var url = NullIfEmpty(h.Url);
                    var kind = string.IsNullOrWhiteSpace(h.Kind)
                        ? ChatbotAudioUrlHelper.ClassifyKind(url)
                        : h.Kind!.Trim().ToLowerInvariant();
                    if (kind is not (ChatbotAudioUrlHelper.KindScale or ChatbotAudioUrlHelper.KindTrough))
                        kind = ChatbotAudioUrlHelper.ClassifyKind(url);

                    var sourceId = h.SourceInspectionId;
                    if (sourceId is null or <= 0)
                        sourceId = ChatbotAudioUrlHelper.ParseSourceInspectionId(url);

                    return new ChatbotVehicleAudioHistoryDto
                    {
                        Url = url,
                        Kind = kind,
                        SourceInspectionId = sourceId is > 0 ? sourceId : null,
                        CreatedAt = h.CreatedAt
                    };
                })
                .ToList();

            var latest = BuildLatest(tripDtos, historyDtos);
            var messageVi = BuildMessageVi(plate, tripDtos.Count, historyDtos.Count);

            var dto = new ChatbotVehicleAudioDto
            {
                Plate = plate,
                Trips = tripDtos,
                History = historyDtos,
                Latest = latest,
                MessageVi = messageVi
            };

            if (checkReachable)
                await ApplyReachabilityAsync(dto, ct);

            return dto;
        }

        private static ChatbotVehicleAudioLatestDto BuildLatest(
            List<ChatbotVehicleAudioTripDto> trips,
            List<ChatbotVehicleAudioHistoryDto> history)
        {
            string? scale = trips.Select(t => t.ScaleAudioUrl).FirstOrDefault(u => !string.IsNullOrWhiteSpace(u));
            string? trough = trips.Select(t => t.TroughAudioUrl).FirstOrDefault(u => !string.IsNullOrWhiteSpace(u));

            if (string.IsNullOrWhiteSpace(scale))
                scale = history.FirstOrDefault(h => h.Kind == ChatbotAudioUrlHelper.KindScale)?.Url;
            if (string.IsNullOrWhiteSpace(trough))
                trough = history.FirstOrDefault(h => h.Kind == ChatbotAudioUrlHelper.KindTrough)?.Url;

            return new ChatbotVehicleAudioLatestDto
            {
                ScaleAudioUrl = scale,
                TroughAudioUrl = trough
            };
        }

        private static string BuildMessageVi(string? plate, int tripCount, int historyCount)
        {
            var plateLabel = string.IsNullOrWhiteSpace(plate) ? "biển này" : plate;
            return $"Đã tìm thấy {tripCount} chuyến và {historyCount} file audio lịch sử cho {plateLabel}.";
        }

        private async Task ApplyReachabilityAsync(ChatbotVehicleAudioDto dto, CancellationToken ct)
        {
            var urls = new List<string?>();
            foreach (var t in dto.Trips)
            {
                urls.Add(t.ScaleAudioUrl);
                urls.Add(t.TroughAudioUrl);
                urls.Add(t.TroughNumberAudioUrl);
            }
            foreach (var h in dto.History)
                urls.Add(h.Url);
            urls.Add(dto.Latest.ScaleAudioUrl);
            urls.Add(dto.Latest.TroughAudioUrl);

            var map = await _reachability.CheckAsync(urls, ct);

            bool? Lookup(string? url) =>
                string.IsNullOrWhiteSpace(url) ? null
                : map.TryGetValue(url, out var v) ? v : null;

            foreach (var t in dto.Trips)
            {
                t.ScaleAudioReachable = Lookup(t.ScaleAudioUrl);
                t.TroughAudioReachable = Lookup(t.TroughAudioUrl);
                t.TroughNumberAudioReachable = Lookup(t.TroughNumberAudioUrl);
            }

            foreach (var h in dto.History)
                h.Reachable = Lookup(h.Url);

            dto.Latest.ScaleAudioReachable = Lookup(dto.Latest.ScaleAudioUrl);
            dto.Latest.TroughAudioReachable = Lookup(dto.Latest.TroughAudioUrl);
        }

        private static string? NullIfEmpty(string? s) =>
            string.IsNullOrWhiteSpace(s) ? null : s.Trim();
    }
}
