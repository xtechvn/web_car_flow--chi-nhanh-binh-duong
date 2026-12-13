using System.Diagnostics;
using Entities.ViewModels.Car;
using Microsoft.Extensions.Options;
using Repositories.IRepositories;
using WEB.CMS.Chatbot.Cache;
using WEB.CMS.Chatbot.Data;
using WEB.CMS.Chatbot.Models;

namespace WEB.CMS.Chatbot.Services
{
    public class ChatbotVehicleQueryService
    {
        private readonly IVehicleInspectionRepository _vehicles;
        private readonly IAllCodeRepository _allCode;
        private readonly IChatbotReadRepository _chatbotRead;
        private readonly ChatbotApiOptions _options;
        private readonly ChatbotCacheHelper _cache;

        public ChatbotVehicleQueryService(
            IVehicleInspectionRepository vehicles,
            IAllCodeRepository allCode,
            IChatbotReadRepository chatbotRead,
            IOptions<ChatbotApiOptions> options,
            ChatbotCacheHelper cache)
        {
            _vehicles = vehicles;
            _allCode = allCode;
            _chatbotRead = chatbotRead;
            _options = options.Value ?? new ChatbotApiOptions();
            _cache = cache;
        }

        public Task<ChatbotPagedResult<ChatbotVehicleSummaryDto>> SearchAsync(ChatbotVehicleSearchRequest request)
        {
            var paramHash = ChatbotCacheKeys.HashParams(
                "v3", request.Stage, request.Plate, request.Phone,
                request.LoadType?.ToString(), request.VehicleStatus?.ToString(),
                request.Date?.ToString("o"), request.FromDate?.ToString("o"), request.ToDate?.ToString("o"),
                request.Page.ToString(), request.PageSize.ToString());
            var ttl = TimeSpan.FromSeconds(_cache.Options.TtlVehiclesSeconds);
            return _cache.GetOrLoadAsync("vehicles/search", paramHash, ttl, async _ =>
            {
                var page = await SearchCoreAsync(request);
                await EnrichNetWeightKgAsync(page.Items);
                await EnrichPhoneNumbersAsync(page.Items);
                return page;
            });
        }

        public Task<ChatbotVehicleDetailDto?> GetByIdAsync(int id)
        {
            if (id <= 0) return Task.FromResult<ChatbotVehicleDetailDto?>(null);
            var ttl = TimeSpan.FromSeconds(_cache.Options.TtlVehiclesSeconds);
            return _cache.GetOrLoadAsync(
                "vehicles/by-id",
                "v3:" + id,
                ttl,
                _ => GetByIdUncachedAsync(id));
        }

        public Task<ChatbotPagedResult<ChatbotVehicleDetailDto>> GetByPlateAsync(string plate, int page, int pageSize)
        {
            var kw = ChatbotVehicleMapper.NormalizePlate(plate);
            var ttl = TimeSpan.FromSeconds(_cache.Options.TtlVehiclesSeconds);
            return _cache.GetOrLoadAsync(
                "vehicles/by-plate",
                ChatbotCacheKeys.HashParams("v3", kw, page.ToString(), pageSize.ToString()),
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

                    var enriched = new List<ChatbotVehicleDetailDto>();
                    foreach (var item in pageResult.Items)
                    {
                        var detail = await GetByIdUncachedAsync(item.Id);
                        if (detail != null) enriched.Add(detail);
                    }

                    return new ChatbotPagedResult<ChatbotVehicleDetailDto>
                    {
                        Items = enriched,
                        Page = pageResult.Page,
                        PageSize = pageResult.PageSize,
                        TotalCount = pageResult.TotalCount
                    };
                });
        }

        public Task<ChatbotVehicleWeightsDto?> GetWeightsAsync(int id)
        {
            if (id <= 0) return Task.FromResult<ChatbotVehicleWeightsDto?>(null);
            var ttl = TimeSpan.FromSeconds(_cache.Options.TtlVehiclesSeconds);
            return _cache.GetOrLoadAsync(
                "vehicles/weights",
                "v3:" + id,
                ttl,
                async _ =>
                {
                    var (header, deliveries, troughs, multi) =
                        await _chatbotRead.GetVehicleWeightsAsync(id);
                    if (header == null) return null;
                    return new ChatbotVehicleWeightsDto
                    {
                        VehicleInspectionId = header.VehicleInspectionId,
                        VehicleNumber = header.VehicleNumber,
                        WeighInKg = header.WeighInKg,
                        WeighOutKg = header.WeighOutKg,
                        TroughWeightKg = header.TroughWeightKg,
                        NetRepeatKg = header.NetRepeatKg,
                        NetTruckKg = header.NetTruckKg,
                        NetWeightKg = header.NetWeightKg,
                        ObdTotalKg = header.ObdTotalKg,
                        TheoreticalTareKg = header.TheoreticalTareKg,
                        ActualTareKg = header.ActualTareKg,
                        TareDiffKg = header.TareDiffKg,
                        AllowedDiffKg = header.AllowedDiffKg,
                        InspectionMaxLoadKg = header.InspectionMaxLoadKg,
                        CheckLoadKg = header.CheckLoadKg,
                        WeightApproveStatus = header.WeightApproveStatus,
                        Deliveries = deliveries.Select(d => new ChatbotObdDeliveryWeightDto
                        {
                            Delivery = d.Delivery,
                            LoadingDate = d.LoadingDate,
                            Version = d.Version,
                            LineCount = d.LineCount,
                            NetKg = d.NetKg,
                            TotalKg = d.TotalKg,
                            ShipToParty = d.ShipToParty,
                            ShipToPartyName = d.ShipToPartyName
                        }).ToList(),
                        Troughs = troughs.Select(t => new ChatbotTroughWeightDto
                        {
                            Id = t.Id,
                            TroughType = t.TroughType,
                            Weight = t.WeightKg,
                            CreatedDate = t.CreatedDate
                        }).ToList(),
                        MultiWeights = multi.Select(m => new ChatbotMultiWeightLineDto
                        {
                            Id = m.Id,
                            WeightKind = m.WeightKind,
                            LineNo = m.LineNo,
                            NetWeightKg = m.NetWeightKg,
                            CreatedDate = m.CreatedDate,
                            UpdatedDate = m.UpdatedDate
                        }).ToList()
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

        private async Task EnrichNetWeightKgAsync(IReadOnlyList<ChatbotVehicleSummaryDto> items)
        {
            if (items == null || items.Count == 0) return;
            var ids = items.Select(i => i.Id).Where(id => id > 0).Distinct().ToList();
            if (ids.Count == 0) return;
            var rows = await _chatbotRead.GetVehicleObdNetBatchAsync(ids);
            var map = rows.ToDictionary(r => r.VehicleInspectionId, r => r.NetWeightKg);
            foreach (var item in items)
            {
                if (map.TryGetValue(item.Id, out var net))
                    item.NetWeightKg = net;
            }
        }

        private async Task EnrichPhoneNumbersAsync(IReadOnlyList<ChatbotVehicleSummaryDto> items)
        {
            if (items == null || items.Count == 0) return;
            var ids = items.Select(i => i.Id).Where(id => id > 0).Distinct().ToList();
            if (ids.Count == 0) return;
            var rows = await _chatbotRead.GetVehiclePhonesBatchAsync(ids);
            var map = rows
                .Where(r => r.VehicleInspectionId > 0)
                .GroupBy(r => r.VehicleInspectionId)
                .ToDictionary(g => g.Key, g => g.First().PhoneNumber);
            foreach (var item in items)
            {
                if (map.TryGetValue(item.Id, out var phone) && !string.IsNullOrWhiteSpace(phone))
                    item.PhoneNumber = phone;
            }
        }

        private async Task<ChatbotVehicleDetailDto?> GetByIdUncachedAsync(int id)
        {
            if (id <= 0) return null;
            var detail = await _vehicles.GetDetailtVehicleInspection(id);
            if (detail == null) return null;
            var trough = await _vehicles.GetListTroughWeightByVehicleInspectionId(id);
            var dto = ChatbotVehicleMapper.ToDetail(detail, trough);
            var (header, deliveries, _, _) = await _chatbotRead.GetVehicleWeightsAsync(id);
            ChatbotVehicleMapper.ApplyChatbotObdWeights(dto, header, deliveries);
            await EnrichPhoneNumbersAsync(new[] { dto });
            return dto;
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
