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

        public async Task<(ChatbotDriverMyVehicleDto? Data, int RowCount)> GetMyVehicleAsync(
            string plate,
            string phoneLast4,
            CancellationToken ct = default)
        {
            if (!TryIdentity(plate, phoneLast4, out var normPlate, out var last4))
                return (null, 0);

            var ttl = TimeSpan.FromSeconds(_cache.Options.TtlDriverLiveSeconds);
            var hash = ChatbotCacheKeys.HashIdentity(normPlate, last4);
            var dto = await _cache.GetOrLoadAsync(
                "driver/my-vehicle",
                hash,
                ttl,
                async token =>
                {
                    var window = await ResolveWindowAsync(token);
                    var row = await _repo.FindDriverVehicleAsync(
                        normPlate, last4, window.CutoffToday, window.BusinessDate, DefaultTop, token);
                    if (row == null) return null;

                    var stage = ChatbotFlowStage.Resolve(row);
                    var listKind = row.ListKind ?? "at_factory";
                    return new ChatbotDriverMyVehicleDto
                    {
                        QueueNumber = row.LoadingOrder is > 0 ? row.LoadingOrder.Value : (row.RecordNumber ?? 0),
                        RegistrationTime = row.RegisterDateOnline,
                        BusinessDate = row.BusinessDate == default ? window.BusinessDate : row.BusinessDate,
                        CurrentStage = stage,
                        CurrentStageLabelVi = ChatbotFlowStage.LabelVi(stage),
                        ListKind = listKind,
                        ListKindLabelVi = ChatbotFlowStage.ListKindLabelVi(listKind),
                        VehicleNumber = row.VehicleNumber
                    };
                },
                ct);

            return dto == null ? (null, 0) : (dto, 1);
        }

        public async Task<(ChatbotDriverQueuePositionDto? Data, int RowCount)> GetQueuePositionAsync(
            string plate,
            string phoneLast4,
            CancellationToken ct = default)
        {
            if (!TryIdentity(plate, phoneLast4, out var normPlate, out var last4))
                return (null, 0);

            var ttl = TimeSpan.FromSeconds(_cache.Options.TtlDriverLiveSeconds);
            var hash = ChatbotCacheKeys.HashIdentity(normPlate, last4);
            var dto = await _cache.GetOrLoadAsync(
                "driver/queue-position",
                hash,
                ttl,
                async token =>
                {
                    var window = await ResolveWindowAsync(token);
                    var row = await _repo.GetDriverQueuePositionAsync(
                        normPlate, last4, window.CutoffToday, window.BusinessDate, DefaultTop, token);
                    if (row == null) return null;

                    var stage = string.IsNullOrWhiteSpace(row.CurrentStage) ? "unknown" : row.CurrentStage!;
                    int? estimate = row.EstimatedWaitMinutes;
                    if (row.SampleCount < MinSamplesForEstimate)
                        estimate = null;

                    return new ChatbotDriverQueuePositionDto
                    {
                        QueueNumber = row.RecordNumber ?? 0,
                        CurrentStage = stage,
                        CurrentStageLabelVi = ChatbotFlowStage.LabelVi(stage),
                        ListKind = row.ListKind ?? "at_factory",
                        VehiclesAhead = Math.Max(0, row.VehiclesAhead),
                        EstimatedWaitMinutes = estimate,
                        AvgMinutesPerVehicleToday = row.AvgMinutesPerVehicle,
                        SampleCount = row.SampleCount
                    };
                },
                ct);

            return dto == null ? (null, 0) : (dto, 1);
        }

        public async Task<(ChatbotDriverCallStatusDto? Data, int RowCount)> GetCallStatusAsync(
            string plate,
            string phoneLast4,
            CancellationToken ct = default)
        {
            if (!TryIdentity(plate, phoneLast4, out var normPlate, out var last4))
                return (null, 0);

            var ttl = TimeSpan.FromSeconds(_cache.Options.TtlDriverLiveSeconds);
            var hash = ChatbotCacheKeys.HashIdentity(normPlate, last4);
            var dto = await _cache.GetOrLoadAsync(
                "driver/call-status",
                hash,
                ttl,
                async token =>
                {
                    var window = await ResolveWindowAsync(token);
                    var row = await _repo.GetDriverCallStatusAsync(
                        normPlate, last4, window.CutoffToday, window.BusinessDate, DefaultTop, token);
                    if (row == null) return null;

                    return new ChatbotDriverCallStatusDto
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
                    };
                },
                ct);

            return dto == null ? (null, 0) : (dto, 1);
        }

        public async Task<(ChatbotDriverInspectionDto? Data, int RowCount)> GetInspectionAsync(
            string plate,
            string phoneLast4,
            CancellationToken ct = default)
        {
            if (!TryIdentity(plate, phoneLast4, out var normPlate, out var last4))
                return (null, 0);

            var ttl = TimeSpan.FromSeconds(_cache.Options.TtlDriverLiveSeconds);
            var hash = ChatbotCacheKeys.HashIdentity(normPlate, last4);
            var dto = await _cache.GetOrLoadAsync(
                "driver/inspection",
                hash,
                ttl,
                async token =>
                {
                    var window = await ResolveWindowAsync(token);
                    var row = await _repo.GetDriverInspectionAsync(
                        normPlate, last4, window.CutoffToday, window.BusinessDate, DefaultTop, token);
                    if (row == null) return null;

                    var status = row.Status is >= 1 and <= 4 ? row.Status : 1;
                    return new ChatbotDriverInspectionDto
                    {
                        ExpirationDate = row.ExpirationDate?.Date,
                        Status = status,
                        StatusLabelVi = ChatbotFlowStage.InspectionStatusLabelVi(status)
                    };
                },
                ct);

            return dto == null ? (null, 0) : (dto, 1);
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

        private async Task<ChatbotBusinessWindow> ResolveWindowAsync(CancellationToken ct)
        {
            var timeReset = await _repo.GetTimeResetAsync(ct);
            return ChatbotBusinessDate.Resolve(
                DateTime.Now,
                timeReset,
                _options.CounterResetOffsetMinutes <= 0 ? 5 : _options.CounterResetOffsetMinutes);
        }

        private static bool TryIdentity(string plate, string phoneLast4, out string normPlate, out string last4)
        {
            normPlate = ChatbotPlateNormalizer.Normalize(plate);
            last4 = string.Empty;
            if (string.IsNullOrEmpty(normPlate)) return false;
            return ChatbotPlateNormalizer.TryNormalizePhoneLast4(phoneLast4, out last4);
        }
    }
}
