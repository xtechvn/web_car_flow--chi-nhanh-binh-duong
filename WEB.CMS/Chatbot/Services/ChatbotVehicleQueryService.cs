using System.Diagnostics;
using Entities.ViewModels.Car;
using Microsoft.Extensions.Options;
using Repositories.IRepositories;
using WEB.CMS.Chatbot.Cache;
using WEB.CMS.Chatbot.Models;

namespace WEB.CMS.Chatbot.Services
{
    public class ChatbotVehicleQueryService
    {
        private readonly IVehicleInspectionRepository _vehicles;
        private readonly IAllCodeRepository _allCode;
        private readonly ChatbotApiOptions _options;
        private readonly ChatbotCacheHelper _cache;

        public ChatbotVehicleQueryService(
            IVehicleInspectionRepository vehicles,
            IAllCodeRepository allCode,
            IOptions<ChatbotApiOptions> options,
            ChatbotCacheHelper cache)
        {
            _vehicles = vehicles;
            _allCode = allCode;
            _options = options.Value ?? new ChatbotApiOptions();
            _cache = cache;
        }

        public Task<ChatbotPagedResult<ChatbotVehicleSummaryDto>> SearchAsync(ChatbotVehicleSearchRequest request)
        {
            var paramHash = ChatbotCacheKeys.HashParams(
                request.Stage, request.Plate, request.Phone,
                request.LoadType?.ToString(), request.VehicleStatus?.ToString(),
                request.Date?.ToString("o"), request.FromDate?.ToString("o"), request.ToDate?.ToString("o"),
                request.Page.ToString(), request.PageSize.ToString());
            var ttl = TimeSpan.FromSeconds(_cache.Options.TtlVehiclesSeconds);
            return _cache.GetOrLoadAsync("vehicles/search", paramHash, ttl, _ => SearchCoreAsync(request));
        }

        public Task<ChatbotVehicleDetailDto?> GetByIdAsync(int id)
        {
            if (id <= 0) return Task.FromResult<ChatbotVehicleDetailDto?>(null);
            var ttl = TimeSpan.FromSeconds(_cache.Options.TtlVehiclesSeconds);
            return _cache.GetOrLoadAsync(
                "vehicles/by-id",
                id.ToString(),
                ttl,
                async _ =>
                {
                    var detail = await _vehicles.GetDetailtVehicleInspection(id);
                    if (detail == null) return null;
                    var trough = await _vehicles.GetListTroughWeightByVehicleInspectionId(id);
                    return ChatbotVehicleMapper.ToDetail(detail, trough);
                });
        }

        public Task<ChatbotPagedResult<ChatbotVehicleSummaryDto>> GetByPlateAsync(string plate, int page, int pageSize)
        {
            var kw = ChatbotVehicleMapper.NormalizePlate(plate);
            var ttl = TimeSpan.FromSeconds(_cache.Options.TtlVehiclesSeconds);
            return _cache.GetOrLoadAsync(
                "vehicles/by-plate",
                ChatbotCacheKeys.HashParams(kw, page.ToString(), pageSize.ToString()),
                ttl,
                async _ =>
                {
                    var search = new ChatbotVehicleSearchRequest
                    {
                        Plate = kw,
                        Stage = "all",
                        Page = page,
                        PageSize = pageSize
                    };

                    var today = await SearchCoreAsync(search);
                    var pageResult = today.TotalCount > 0
                        ? today
                        : await SearchCoreAsync(new ChatbotVehicleSearchRequest
                        {
                            Plate = kw,
                            Stage = "all",
                            Page = page,
                            PageSize = pageSize,
                            FromDate = DateTime.Today.AddDays(-7),
                            ToDate = DateTime.Today
                        });

                    var enriched = new List<ChatbotVehicleSummaryDto>();
                    foreach (var item in pageResult.Items)
                    {
                        var detail = await GetByIdUncachedAsync(item.Id);
                        enriched.Add(detail ?? item);
                    }

                    return new ChatbotPagedResult<ChatbotVehicleSummaryDto>
                    {
                        Items = enriched,
                        Page = pageResult.Page,
                        PageSize = pageResult.PageSize,
                        TotalCount = pageResult.TotalCount
                    };
                });
        }

        public Task<List<ChatbotStageCountDto>> GetStageCountsAsync()
        {
            var ttl = TimeSpan.FromSeconds(_cache.Options.TtlStatsSeconds);
            return _cache.GetOrLoadAsync("stats/counts-by-stage", "live", ttl, async _ =>
            {
                var stages = new[]
                {
                    "registered", "factory", "processing", "call_scale", "weighed_in", "trough", "weighed_out"
                };

                var result = new List<ChatbotStageCountDto>();
                foreach (var stage in stages)
                {
                    var list = await LoadByStageAsync(stage, new ChatbotVehicleSearchRequest()) ?? new List<CartoFactoryModel>();
                    result.Add(new ChatbotStageCountDto
                    {
                        Stage = stage,
                        Label = ChatbotVehicleMapper.StageLabel(stage),
                        Count = list.Count
                    });
                }
                return result;
            });
        }

        public Task<ChatbotStatsSummaryDto> GetSummaryAsync(DateTime? date)
        {
            var d = (date ?? DateTime.Today).Date;
            var ttl = TimeSpan.FromSeconds(_cache.Options.TtlStatsSeconds);
            return _cache.GetOrLoadAsync(
                "stats/summary",
                ChatbotCacheKeys.HashParams(d.ToString("yyyy-MM-dd")),
                ttl,
                async _ =>
                {
                    var total = await _vehicles.CountTotalVehicleInspectionSynthetic(d, d);
                    var stages = await GetStageCountsAsync();
                    return new ChatbotStatsSummaryDto
                    {
                        FromDate = d,
                        ToDate = d,
                        TotalCar = total?.TotalCar ?? 0,
                        TotalCarCompleted = total?.TotalCarCompleted ?? 0,
                        TotalCarUnfinished = total?.TotalCarUnfinished ?? 0,
                        TotalCarArriving16h = total?.TotalCarArriving16h ?? 0,
                        TotalCarMultipleTrough = total?.TotalCarMultipleTrough ?? 0,
                        TotalWeightTroughType = total?.TotalWeightTroughType ?? 0,
                        TotalWeightNotCompleted = total?.TotalWeightNotCompleted ?? 0,
                        AvgTimePerCompletedCarHour = total?.AvgTimePerCompletedCar_Hour ?? 0,
                        CountsByStage = stages.ToDictionary(x => x.Stage, x => x.Count)
                    };
                });
        }

        public Task<List<ChatbotLookupItemDto>> GetLookupsAsync(string type)
        {
            var ttl = TimeSpan.FromSeconds(_cache.Options.TtlLookupsSeconds);
            return _cache.GetOrLoadAsync(
                "lookups",
                type.Trim().ToUpperInvariant(),
                ttl,
                async _ =>
                {
                    var list = await _allCode.GetListSortByName(type.Trim()) ?? new List<Entities.Models.AllCode>();
                    return list.Select(x => new ChatbotLookupItemDto
                    {
                        CodeValue = x.CodeValue,
                        Description = x.Description,
                        Type = type.Trim()
                    }).ToList();
                });
        }

        public Task<List<ChatbotTroughWeightDto>> GetTroughWeightsAsync(int vehicleId)
        {
            var ttl = TimeSpan.FromSeconds(_cache.Options.TtlVehiclesSeconds);
            return _cache.GetOrLoadAsync(
                "vehicles/trough-weights",
                vehicleId.ToString(),
                ttl,
                async _ =>
                {
                    var list = await _vehicles.GetListTroughWeightByVehicleInspectionId(vehicleId)
                               ?? new List<Entities.Models.TroughWeight>();
                    return list.Select(w => new ChatbotTroughWeightDto
                    {
                        Id = w.Id,
                        TroughType = w.TroughType,
                        Weight = w.VehicleTroughWeight,
                        CreatedDate = w.CreatedDate
                    }).ToList();
                });
        }

        private async Task<ChatbotPagedResult<ChatbotVehicleSummaryDto>> SearchCoreAsync(ChatbotVehicleSearchRequest request)
        {
            var sw = Stopwatch.StartNew();
            var stage = (request.Stage ?? "all").Trim().ToLowerInvariant();
            List<CartoFactoryModel> raw;

            if (request.FromDate.HasValue || request.ToDate.HasValue || request.Date.HasValue)
            {
                var from = request.FromDate ?? request.Date ?? request.ToDate;
                var to = request.ToDate ?? request.Date ?? request.FromDate;
                var loadType = request.LoadType ?? -1;
                raw = await _vehicles.GetListVehicleInspectionSynthetic(from, to, loadType, request.Plate)
                      ?? new List<CartoFactoryModel>();
            }
            else
            {
                raw = await LoadByStageAsync(stage, request) ?? new List<CartoFactoryModel>();
            }

            IEnumerable<CartoFactoryModel> filtered = raw;

            if (!string.IsNullOrWhiteSpace(request.Plate))
            {
                var kw = ChatbotVehicleMapper.NormalizePlate(request.Plate);
                filtered = filtered.Where(x =>
                    ChatbotVehicleMapper.NormalizePlate(x.VehicleNumber).Contains(kw));
            }

            if (!string.IsNullOrWhiteSpace(request.Phone))
            {
                var phone = request.Phone.Trim();
                filtered = filtered.Where(x =>
                    !string.IsNullOrEmpty(x.PhoneNumber) &&
                    x.PhoneNumber.Contains(phone, StringComparison.OrdinalIgnoreCase));
            }

            if (request.VehicleStatus.HasValue)
                filtered = filtered.Where(x => x.VehicleStatus == request.VehicleStatus);

            if (request.LoadType.HasValue && !(request.FromDate.HasValue || request.ToDate.HasValue || request.Date.HasValue))
                filtered = filtered.Where(x => x.LoadType == request.LoadType);

            if (!string.IsNullOrWhiteSpace(request.Stage) &&
                !string.Equals(request.Stage, "all", StringComparison.OrdinalIgnoreCase) &&
                (request.FromDate.HasValue || request.ToDate.HasValue || request.Date.HasValue))
            {
                var want = request.Stage.Trim().ToLowerInvariant();
                filtered = filtered.Where(x => ChatbotVehicleMapper.ResolveFlowStage(x) == want);
            }

            var ordered = filtered
                .OrderByDescending(x => x.RegisterDateOnline ?? DateTime.MinValue)
                .ThenByDescending(x => x.Id)
                .Select(ChatbotVehicleMapper.ToSummary);

            sw.Stop();
            return ChatbotVehicleMapper.Paginate(ordered, request.Page, request.PageSize, _options.MaxPageSize);
        }

        private async Task<ChatbotVehicleDetailDto?> GetByIdUncachedAsync(int id)
        {
            if (id <= 0) return null;
            var detail = await _vehicles.GetDetailtVehicleInspection(id);
            if (detail == null) return null;
            var trough = await _vehicles.GetListTroughWeightByVehicleInspectionId(id);
            return ChatbotVehicleMapper.ToDetail(detail, trough);
        }

        private async Task<List<CartoFactoryModel>?> LoadByStageAsync(string stage, ChatbotVehicleSearchRequest request)
        {
            var search = new CartoFactorySearchModel
            {
                VehicleNumber = string.IsNullOrWhiteSpace(request.Plate) ? null : request.Plate.Trim(),
                PhoneNumber = string.IsNullOrWhiteSpace(request.Phone) ? null : request.Phone.Trim(),
                LoadType = request.LoadType?.ToString(),
                VehicleStatus = request.VehicleStatus?.ToString()
            };

            return stage switch
            {
                "registered" => await _vehicles.GetListRegisteredVehicle(search),
                "factory" => await _vehicles.GetListCartoFactory(search),
                "processing" => await _vehicles.GetListVehicleProcessingIsLoading(search),
                "call_scale" => await _vehicles.GetListVehicleCallTheScale(search),
                "weighed_in" => await _vehicles.GetListVehicleWeighedInput(search),
                "trough" => await _vehicles.GetListVehicleCarCallList(search),
                "weighed_out" => await _vehicles.GetListVehicleListVehicles(search),
                "all" or "unknown" or _ => await LoadAllBoardsAsync(search)
            };
        }

        private async Task<List<CartoFactoryModel>> LoadAllBoardsAsync(CartoFactorySearchModel search)
        {
            var buckets = new[]
            {
                await _vehicles.GetListRegisteredVehicle(search),
                await _vehicles.GetListCartoFactory(search),
                await _vehicles.GetListVehicleProcessingIsLoading(search),
                await _vehicles.GetListVehicleCallTheScale(search),
                await _vehicles.GetListVehicleWeighedInput(search),
                await _vehicles.GetListVehicleCarCallList(search),
                await _vehicles.GetListVehicleListVehicles(search)
            };

            var map = new Dictionary<int, CartoFactoryModel>();
            foreach (var bucket in buckets)
            {
                if (bucket == null) continue;
                foreach (var item in bucket)
                {
                    if (!map.ContainsKey(item.Id))
                        map[item.Id] = item;
                }
            }
            return map.Values.ToList();
        }
    }
}
