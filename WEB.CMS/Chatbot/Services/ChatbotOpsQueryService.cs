using Microsoft.Extensions.Options;
using WEB.CMS.Chatbot.Data;
using WEB.CMS.Chatbot.Models;

namespace WEB.CMS.Chatbot.Services
{
    public sealed class ChatbotOpsQueryService
    {
        private const int DefaultTop = 200;

        private readonly IChatbotReadRepository _repo;
        private readonly ChatbotApiOptions _options;

        public ChatbotOpsQueryService(IChatbotReadRepository repo, IOptions<ChatbotApiOptions> options)
        {
            _repo = repo;
            _options = options.Value ?? new ChatbotApiOptions();
        }

        public async Task<(ChatbotTroughBoardDto Data, int RowCount)> GetTroughsBoardAsync(CancellationToken ct = default)
        {
            var window = await ResolveWindowAsync(ct);
            var rows = await _repo.GetTroughsBoardAsync(window.CutoffToday, DefaultTop, ct);

            var byNumber = rows.ToDictionary(r => r.TroughNumber);
            var troughs = new List<ChatbotTroughBoardItemDto>();
            for (var n = 1; n <= 9; n++)
            {
                if (byNumber.TryGetValue(n, out var row))
                {
                    troughs.Add(new ChatbotTroughBoardItemDto
                    {
                        TroughNumber = n,
                        VehicleNumber = row.VehicleNumber,
                        QueueNumber = row.QueueNumber,
                        TroughStatus = row.TroughStatus,
                        TroughStatusLabelVi = row.TroughStatusLabelVi
                            ?? ChatbotFlowStage.TroughStatusLabelVi(row.TroughStatus),
                        StatusSince = row.StatusSince,
                        IsOccupied = row.IsOccupied != 0
                    });
                }
                else
                {
                    troughs.Add(new ChatbotTroughBoardItemDto
                    {
                        TroughNumber = n,
                        IsOccupied = false,
                        TroughStatusLabelVi = "Trống"
                    });
                }
            }

            return (new ChatbotTroughBoardDto
            {
                BusinessDate = window.BusinessDate,
                Troughs = troughs
            }, troughs.Count(t => t.IsOccupied));
        }

        public async Task<(IReadOnlyList<ChatbotWeighingExceptionDto> Data, int RowCount)> GetWeighingExceptionsAsync(
            DateTime? date,
            CancellationToken ct = default)
        {
            var timeReset = await _repo.GetTimeResetAsync(ct);
            var businessDate = (date ?? DateTime.Today).Date;
            var cutoff = businessDate.Add(timeReset);
            var rows = await _repo.GetWeighingExceptionsAsync(businessDate, cutoff, DefaultTop, ct);

            var list = rows.Select(r => new ChatbotWeighingExceptionDto
            {
                Id = r.Id,
                VehicleNumber = r.VehicleNumber,
                QueueNumber = r.LoadingOrder is > 0 ? r.LoadingOrder : r.RecordNumber,
                CustomerName = r.CustomerName,
                ExceptionKind = r.ExceptionKind ?? r.WeightApproveStatus ?? "UNKNOWN",
                WeightApproveStatus = r.WeightApproveStatus,
                CheckLoadWeight = r.CheckLoadWeight,
                VehicleWeightMax = r.VehicleWeightMax,
                ObdNetWeightTotal = r.ObdNetWeightTotal,
                GoodsType = r.GoodsType
            }).ToList();

            return (list, list.Count);
        }

        public async Task<(IReadOnlyList<ChatbotInspectionExpiringDto> Data, int RowCount)> GetInspectionsExpiringAsync(
            int days,
            CancellationToken ct = default)
        {
            if (days < 1) days = 7;
            if (days > 90) days = 90;

            var window = await ResolveWindowAsync(ct);
            var rows = await _repo.GetInspectionsExpiringAsync(window.CutoffToday, days, DefaultTop, ct);
            var list = rows.Select(r => new ChatbotInspectionExpiringDto
            {
                VehicleId = r.VehicleId,
                VehicleNumber = r.VehicleNumber,
                QueueNumber = r.RecordNumber,
                ExpirationDate = r.ExpirationDate?.Date,
                Status = r.Status,
                StatusLabelVi = ChatbotFlowStage.InspectionStatusLabelVi(r.Status)
            }).ToList();
            return (list, list.Count);
        }

        public async Task<(ChatbotObdDailyDto Data, int RowCount)> GetObdDailyAsync(
            DateTime? date,
            CancellationToken ct = default)
        {
            var businessDate = (date ?? DateTime.Today).Date;
            var (summary, byShipTo) = await _repo.GetObdDailyAsync(businessDate, DefaultTop, ct);
            var dto = new ChatbotObdDailyDto
            {
                BusinessDate = businessDate,
                Count = summary.Count,
                TotalNetWeight = summary.TotalNetWeight,
                ByShipTo = byShipTo.Select(x => new ChatbotObdShipToSummaryDto
                {
                    ShipToParty = x.ShipToParty,
                    ShipToPartyName = x.ShipToPartyName,
                    Count = x.Count,
                    TotalNetWeight = x.TotalNetWeight
                }).ToList()
            };
            return (dto, dto.Count);
        }

        private async Task<ChatbotBusinessWindow> ResolveWindowAsync(CancellationToken ct)
        {
            var timeReset = await _repo.GetTimeResetAsync(ct);
            var offset = _options.CounterResetOffsetMinutes <= 0 ? 5 : _options.CounterResetOffsetMinutes;
            return ChatbotBusinessDate.Resolve(DateTime.Now, timeReset, offset);
        }
    }
}
