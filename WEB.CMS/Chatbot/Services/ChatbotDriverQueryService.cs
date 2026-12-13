using Microsoft.Extensions.Options;
using WEB.CMS.Chatbot.Cache;
using WEB.CMS.Chatbot.Data;
using WEB.CMS.Chatbot.Models;

namespace WEB.CMS.Chatbot.Services
{
    public sealed class ChatbotDriverQueryService
    {
        public const string GenericNotFoundMessage = "Không tìm thấy xe phù hợp";
        public const string GenericNotFoundCode = "NOT_FOUND";
        public const string AmbiguousCode = "AMBIGUOUS";
        public const string AmbiguousMessageVi =
            "Có nhiều xe trùng 4 số cuối SĐT. Vui lòng cung cấp biển số.";
        public const string MissingIdentityMessageVi =
            "Cần biển số (plate) hoặc 4 số cuối SĐT (phoneLast4)";

        private const int DefaultTop = 50;
        private const int MinSamplesForEstimate = 3;

        private readonly IChatbotReadRepository _repo;
        private readonly ChatbotApiOptions _options;
        private readonly ChatbotCacheHelper _cache;

        public ChatbotDriverQueryService(
            IChatbotReadRepository repo,
            IOptions<ChatbotApiOptions> options,
            ChatbotCacheHelper cache)
        {
            _repo = repo;
            _options = options.Value ?? new ChatbotApiOptions();
            _cache = cache;
        }

        public async Task<ChatbotDriverLookupResult<ChatbotDriverMyVehicleDto>> GetMyVehicleAsync(
            string? plate,
            string? phoneLast4,
            CancellationToken ct = default)
        {
            if (!TryIdentity(plate, phoneLast4, out var normPlate, out var last4))
                return ChatbotDriverLookupResult<ChatbotDriverMyVehicleDto>.NotFound();

            var ttl = TimeSpan.FromSeconds(_cache.Options.TtlDriverLiveSeconds);
            var hash = ChatbotCacheKeys.HashIdentity(normPlate, last4);
            var cached = await _cache.GetOrLoadAsync(
                "driver/my-vehicle",
                hash,
                ttl,
                async token =>
                {
                    var window = await ResolveWindowAsync(token);
                    var rows = await _repo.FindDriverVehicleAsync(
                        normPlate, last4, window.CutoffToday, window.BusinessDate, DefaultTop, token);
                    return MapVehicle(rows, window.BusinessDate);
                },
                ct);

            return cached ?? ChatbotDriverLookupResult<ChatbotDriverMyVehicleDto>.NotFound();
        }

        public async Task<ChatbotDriverLookupResult<ChatbotDriverQueuePositionDto>> GetQueuePositionAsync(
            string? plate,
            string? phoneLast4,
            CancellationToken ct = default)
        {
            if (!TryIdentity(plate, phoneLast4, out var normPlate, out var last4))
                return ChatbotDriverLookupResult<ChatbotDriverQueuePositionDto>.NotFound();

            var ttl = TimeSpan.FromSeconds(_cache.Options.TtlDriverLiveSeconds);
            var hash = ChatbotCacheKeys.HashIdentity(normPlate, last4);
            var cached = await _cache.GetOrLoadAsync(
                "driver/queue-position",
                hash,
                ttl,
                async token =>
                {
                    var window = await ResolveWindowAsync(token);
                    var rows = await _repo.GetDriverQueuePositionAsync(
                        normPlate, last4, window.CutoffToday, window.BusinessDate, DefaultTop, token);
                    return MapQueue(rows);
                },
                ct);

            return cached ?? ChatbotDriverLookupResult<ChatbotDriverQueuePositionDto>.NotFound();
        }

        public async Task<ChatbotDriverLookupResult<ChatbotDriverCallStatusDto>> GetCallStatusAsync(
            string? plate,
            string? phoneLast4,
            CancellationToken ct = default)
        {
            if (!TryIdentity(plate, phoneLast4, out var normPlate, out var last4))
                return ChatbotDriverLookupResult<ChatbotDriverCallStatusDto>.NotFound();

            var ttl = TimeSpan.FromSeconds(_cache.Options.TtlDriverLiveSeconds);
            var hash = ChatbotCacheKeys.HashIdentity(normPlate, last4);
            var cached = await _cache.GetOrLoadAsync(
                "driver/call-status",
                hash,
                ttl,
                async token =>
                {
                    var window = await ResolveWindowAsync(token);
                    var rows = await _repo.GetDriverCallStatusAsync(
                        normPlate, last4, window.CutoffToday, window.BusinessDate, DefaultTop, token);
                    return MapCall(rows);
                },
                ct);

            return cached ?? ChatbotDriverLookupResult<ChatbotDriverCallStatusDto>.NotFound();
        }

        public async Task<ChatbotDriverLookupResult<ChatbotDriverInspectionDto>> GetInspectionAsync(
            string? plate,
            string? phoneLast4,
            CancellationToken ct = default)
        {
            if (!TryIdentity(plate, phoneLast4, out var normPlate, out var last4))
                return ChatbotDriverLookupResult<ChatbotDriverInspectionDto>.NotFound();

            var ttl = TimeSpan.FromSeconds(_cache.Options.TtlDriverLiveSeconds);
            var hash = ChatbotCacheKeys.HashIdentity(normPlate, last4);
            var cached = await _cache.GetOrLoadAsync(
                "driver/inspection",
                hash,
                ttl,
                async token =>
                {
                    var window = await ResolveWindowAsync(token);
                    var rows = await _repo.GetDriverInspectionAsync(
                        normPlate, last4, window.CutoffToday, window.BusinessDate, DefaultTop, token);
                    return MapInspection(rows);
                },
                ct);

            return cached ?? ChatbotDriverLookupResult<ChatbotDriverInspectionDto>.NotFound();
        }

        public async Task<(ChatbotRegistrationRulesDto Data, int RowCount)> GetRegistrationRulesAsync(
            CancellationToken ct = default)
        {
            var ttl = TimeSpan.FromSeconds(_cache.Options.TtlRegistrationRulesSeconds);
            var dto = await _cache.GetOrLoadAsync(
                "info/registration-rules",
                "now",
                ttl,
                async token =>
                {
                    var offset = _options.CounterResetOffsetMinutes <= 0 ? 5 : _options.CounterResetOffsetMinutes;
                    var lockMinutes = _options.SamePlateLockMinutes <= 0 ? 15 : _options.SamePlateLockMinutes;
                    var row = await _repo.GetRegistrationRulesAsync(offset, lockMinutes, token);

                    var now = DateTime.Now;
                    var timeReset = ChatbotBusinessDate.DefaultTimeReset;
                    if (row?.TimeReset != null && TimeSpan.TryParse(row.TimeReset, out var parsed))
                        timeReset = parsed;

                    var window = ChatbotBusinessDate.Resolve(now, timeReset, offset);
                    return new ChatbotRegistrationRulesDto
                    {
                        TimeReset = ChatbotBusinessDate.FormatTimeReset(timeReset),
                        CounterResetOffsetMinutes = offset,
                        SamePlateLockMinutes = lockMinutes,
                        Now = now,
                        BusinessDateForRegistrationNow = window.BusinessDate,
                        PeriodStart = window.PeriodStart,
                        PeriodEnd = window.PeriodEnd,
                        ExplanationVi =
                            $"Cut-off TIME_RESET={ChatbotBusinessDate.FormatTimeReset(timeReset)}. " +
                            $"STT về 1 lúc TIME_RESET − {offset} phút. " +
                            $"Biển trùng bị khóa {lockMinutes} phút. " +
                            $"Đăng ký lúc hiện tại thuộc ngày nghiệp vụ {window.BusinessDate:yyyy-MM-dd}.",
                        ExplanationEn =
                            $"Cut-off TIME_RESET={ChatbotBusinessDate.FormatTimeReset(timeReset)}. " +
                            $"Queue counter resets at TIME_RESET minus {offset} minutes. " +
                            $"Same-plate lock is {lockMinutes} minutes. " +
                            $"A registration made now belongs to business date {window.BusinessDate:yyyy-MM-dd}."
                    };
                },
                ct);

            return (dto, 1);
        }

        private static ChatbotDriverLookupResult<ChatbotDriverMyVehicleDto> MapVehicle(
            IReadOnlyList<ChatbotDriverVehicleRow> rows, DateTime businessDate)
        {
            if (rows.Count == 0)
                return ChatbotDriverLookupResult<ChatbotDriverMyVehicleDto>.NotFound();

            if (IsAmbiguous(rows[0].MatchStatus))
            {
                return ChatbotDriverLookupResult<ChatbotDriverMyVehicleDto>.AmbiguousMatch(
                    BuildAmbiguous(rows[0].MatchCount, rows.Select(r => r.MaskedPlate)));
            }

            var row = rows[0];
            var stage = ChatbotFlowStage.Resolve(row);
            var listKind = row.ListKind ?? "at_factory";
            return ChatbotDriverLookupResult<ChatbotDriverMyVehicleDto>.Found(new ChatbotDriverMyVehicleDto
            {
                QueueNumber = row.LoadingOrder is > 0 ? row.LoadingOrder.Value : (row.RecordNumber ?? 0),
                RegistrationTime = row.RegisterDateOnline,
                BusinessDate = row.BusinessDate == default ? businessDate : row.BusinessDate,
                CurrentStage = stage,
                CurrentStageLabelVi = ChatbotFlowStage.LabelVi(stage),
                ListKind = listKind,
                ListKindLabelVi = ChatbotFlowStage.ListKindLabelVi(listKind),
                VehicleNumber = row.VehicleNumber,
                PhoneNumber = row.PhoneNumber
            });
        }

        private static ChatbotDriverLookupResult<ChatbotDriverQueuePositionDto> MapQueue(
            IReadOnlyList<ChatbotQueuePositionRow> rows)
        {
            if (rows.Count == 0)
                return ChatbotDriverLookupResult<ChatbotDriverQueuePositionDto>.NotFound();

            if (IsAmbiguous(rows[0].MatchStatus))
            {
                return ChatbotDriverLookupResult<ChatbotDriverQueuePositionDto>.AmbiguousMatch(
                    BuildAmbiguous(rows[0].MatchCount, rows.Select(r => r.MaskedPlate)));
            }

            var row = rows[0];
            var stage = string.IsNullOrWhiteSpace(row.CurrentStage) ? "unknown" : row.CurrentStage!;
            int? estimate = row.EstimatedWaitMinutes;
            if (row.SampleCount < MinSamplesForEstimate)
                estimate = null;

            return ChatbotDriverLookupResult<ChatbotDriverQueuePositionDto>.Found(new ChatbotDriverQueuePositionDto
            {
                QueueNumber = row.RecordNumber ?? 0,
                CurrentStage = stage,
                CurrentStageLabelVi = ChatbotFlowStage.LabelVi(stage),
                ListKind = row.ListKind ?? "at_factory",
                VehiclesAhead = Math.Max(0, row.VehiclesAhead),
                EstimatedWaitMinutes = estimate,
                AvgMinutesPerVehicleToday = row.AvgMinutesPerVehicle,
                SampleCount = row.SampleCount
            });
        }

        private static ChatbotDriverLookupResult<ChatbotDriverCallStatusDto> MapCall(
            IReadOnlyList<ChatbotCallStatusRow> rows)
        {
            if (rows.Count == 0)
                return ChatbotDriverLookupResult<ChatbotDriverCallStatusDto>.NotFound();

            if (IsAmbiguous(rows[0].MatchStatus))
            {
                return ChatbotDriverLookupResult<ChatbotDriverCallStatusDto>.AmbiguousMatch(
                    BuildAmbiguous(rows[0].MatchCount, rows.Select(r => r.MaskedPlate)));
            }

            var row = rows[0];
            return ChatbotDriverLookupResult<ChatbotDriverCallStatusDto>.Found(new ChatbotDriverCallStatusDto
            {
                CalledToScale = row.CalledToScale != 0,
                CalledToScaleAt = row.CalledToScaleAt,
                CalledToTrough = row.CalledToTrough != 0,
                CalledToTroughAt = row.CalledToTroughAt,
                TroughNumber = row.TroughNumber,
                TroughStatus = row.TroughStatus,
                TroughStatusLabelVi = row.TroughStatusLabelVi
                    ?? ChatbotFlowStage.TroughStatusLabelVi(row.TroughStatus),
                TroughStatusSince = row.TroughStatusSince
            });
        }

        private static ChatbotDriverLookupResult<ChatbotDriverInspectionDto> MapInspection(
            IReadOnlyList<ChatbotInspectionRow> rows)
        {
            if (rows.Count == 0)
                return ChatbotDriverLookupResult<ChatbotDriverInspectionDto>.NotFound();

            if (IsAmbiguous(rows[0].MatchStatus))
            {
                return ChatbotDriverLookupResult<ChatbotDriverInspectionDto>.AmbiguousMatch(
                    BuildAmbiguous(rows[0].MatchCount, rows.Select(r => r.MaskedPlate)));
            }

            var row = rows[0];
            var status = row.Status is >= 1 and <= 4 ? row.Status : 1;
            return ChatbotDriverLookupResult<ChatbotDriverInspectionDto>.Found(new ChatbotDriverInspectionDto
            {
                ExpirationDate = row.ExpirationDate?.Date,
                Status = status,
                StatusLabelVi = ChatbotFlowStage.InspectionStatusLabelVi(status)
            });
        }

        private static bool IsAmbiguous(string? matchStatus) =>
            string.Equals(matchStatus, ChatbotDriverLookupResult<object>.StatusAmbiguous, StringComparison.OrdinalIgnoreCase);

        private static ChatbotDriverAmbiguousDto BuildAmbiguous(int matchCount, IEnumerable<string?> masked)
        {
            var plates = masked
                .Where(p => !string.IsNullOrWhiteSpace(p))
                .Select(p => p!)
                .Distinct(StringComparer.OrdinalIgnoreCase)
                .OrderBy(p => p, StringComparer.OrdinalIgnoreCase)
                .ToList();
            return new ChatbotDriverAmbiguousDto
            {
                MatchStatus = "ambiguous",
                MatchCount = matchCount > 0 ? matchCount : plates.Count,
                MaskedPlates = plates,
                Plates = plates,
                MessageVi = AmbiguousMessageVi
            };
        }

        private async Task<ChatbotBusinessWindow> ResolveWindowAsync(CancellationToken ct)
        {
            var timeReset = await _repo.GetTimeResetAsync(ct);
            return ChatbotBusinessDate.Resolve(
                DateTime.Now,
                timeReset,
                _options.CounterResetOffsetMinutes <= 0 ? 5 : _options.CounterResetOffsetMinutes);
        }

        /// <summary>At least one of plate / phoneLast4. Empty phone when plate-only; empty plate when phone-only.</summary>
        public static bool TryIdentity(string? plate, string? phoneLast4, out string? normPlate, out string? last4)
        {
            normPlate = null;
            last4 = null;

            var hasPlateInput = !string.IsNullOrWhiteSpace(plate);
            var hasPhoneInput = !string.IsNullOrWhiteSpace(phoneLast4);

            if (!hasPlateInput && !hasPhoneInput)
                return false;

            if (hasPlateInput)
            {
                var n = ChatbotPlateNormalizer.Normalize(plate);
                if (string.IsNullOrEmpty(n)) return false;
                normPlate = n;
            }

            if (hasPhoneInput)
            {
                if (!ChatbotPlateNormalizer.TryNormalizePhoneLast4(phoneLast4, out var p4))
                    return false;
                last4 = p4;
            }

            return normPlate != null || last4 != null;
        }
    }
}
