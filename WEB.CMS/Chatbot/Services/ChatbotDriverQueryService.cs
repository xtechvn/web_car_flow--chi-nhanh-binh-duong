using Microsoft.Extensions.Options;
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

        public ChatbotDriverQueryService(IChatbotReadRepository repo, IOptions<ChatbotApiOptions> options)
        {
            _repo = repo;
            _options = options.Value ?? new ChatbotApiOptions();
        }

        public async Task<(ChatbotDriverMyVehicleDto? Data, int RowCount)> GetMyVehicleAsync(
            string plate,
            string phoneLast4,
            CancellationToken ct = default)
        {
            if (!TryIdentity(plate, phoneLast4, out var normPlate, out var last4))
                return (null, 0);

            var window = await ResolveWindowAsync(ct);
            var row = await _repo.FindDriverVehicleAsync(
                normPlate, last4, window.CutoffToday, window.BusinessDate, DefaultTop, ct);
            if (row == null) return (null, 0);

            var stage = ChatbotFlowStage.Resolve(row);
            var listKind = row.ListKind ?? "at_factory";
            var dto = new ChatbotDriverMyVehicleDto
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
            return (dto, 1);
        }

        public async Task<(ChatbotDriverQueuePositionDto? Data, int RowCount)> GetQueuePositionAsync(
            string plate,
            string phoneLast4,
            CancellationToken ct = default)
        {
            if (!TryIdentity(plate, phoneLast4, out var normPlate, out var last4))
                return (null, 0);

            var window = await ResolveWindowAsync(ct);
            var row = await _repo.GetDriverQueuePositionAsync(
                normPlate, last4, window.CutoffToday, window.BusinessDate, DefaultTop, ct);
            if (row == null) return (null, 0);

            var stage = string.IsNullOrWhiteSpace(row.CurrentStage) ? "unknown" : row.CurrentStage!;
            int? estimate = row.EstimatedWaitMinutes;
            if (row.SampleCount < MinSamplesForEstimate)
                estimate = null;

            var dto = new ChatbotDriverQueuePositionDto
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
            return (dto, 1);
        }

        public async Task<(ChatbotDriverCallStatusDto? Data, int RowCount)> GetCallStatusAsync(
            string plate,
            string phoneLast4,
            CancellationToken ct = default)
        {
            if (!TryIdentity(plate, phoneLast4, out var normPlate, out var last4))
                return (null, 0);

            var window = await ResolveWindowAsync(ct);
            var row = await _repo.GetDriverCallStatusAsync(
                normPlate, last4, window.CutoffToday, window.BusinessDate, DefaultTop, ct);
            if (row == null) return (null, 0);

            var dto = new ChatbotDriverCallStatusDto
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
            return (dto, 1);
        }

        public async Task<(ChatbotDriverInspectionDto? Data, int RowCount)> GetInspectionAsync(
            string plate,
            string phoneLast4,
            CancellationToken ct = default)
        {
            if (!TryIdentity(plate, phoneLast4, out var normPlate, out var last4))
                return (null, 0);

            var window = await ResolveWindowAsync(ct);
            var row = await _repo.GetDriverInspectionAsync(
                normPlate, last4, window.CutoffToday, window.BusinessDate, DefaultTop, ct);
            if (row == null) return (null, 0);

            var status = row.Status is >= 1 and <= 4 ? row.Status : 1;
            var dto = new ChatbotDriverInspectionDto
            {
                ExpirationDate = row.ExpirationDate?.Date,
                Status = status,
                StatusLabelVi = ChatbotFlowStage.InspectionStatusLabelVi(status)
            };
            return (dto, 1);
        }

        public async Task<(ChatbotRegistrationRulesDto Data, int RowCount)> GetRegistrationRulesAsync(
            CancellationToken ct = default)
        {
            var offset = _options.CounterResetOffsetMinutes <= 0 ? 5 : _options.CounterResetOffsetMinutes;
            var lockMinutes = _options.SamePlateLockMinutes <= 0 ? 15 : _options.SamePlateLockMinutes;
            var row = await _repo.GetRegistrationRulesAsync(offset, lockMinutes, ct);

            var now = DateTime.Now;
            var timeReset = ChatbotBusinessDate.DefaultTimeReset;
            if (row?.TimeReset != null && TimeSpan.TryParse(row.TimeReset, out var parsed))
                timeReset = parsed;

            var window = ChatbotBusinessDate.Resolve(now, timeReset, offset);
            var dto = new ChatbotRegistrationRulesDto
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
