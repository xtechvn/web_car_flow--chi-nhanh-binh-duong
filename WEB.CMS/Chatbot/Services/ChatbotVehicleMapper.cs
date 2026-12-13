using Entities.Models;
using Entities.ViewModels.Car;
using Utilities.Contants;
using WEB.CMS.Chatbot.Data;
using WEB.CMS.Chatbot.Models;

namespace WEB.CMS.Chatbot.Services
{
    public static class ChatbotVehicleMapper
    {
        public static readonly IReadOnlyDictionary<string, string> StageLabels =
            new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                ["registered"] = "Đăng ký online (chờ đến NM)",
                ["factory"] = "B1 — Đến nhà máy / bảo vệ",
                ["processing"] = "B2 — CS phân loại / hoàn tất TC",
                ["call_scale"] = "B3 — Gọi vào cân",
                ["weighed_in"] = "B4 — Cân đầu vào",
                ["trough"] = "B5 — Máng xuất hàng",
                ["weighed_out"] = "B6 — Cân ra",
                ["all"] = "Tất cả",
                ["unknown"] = "Không xác định"
            };

        /// <summary>
        /// Ước lượng giai đoạn hiện tại theo cờ trạng thái (ưu tiên bước muộn hơn).
        /// </summary>
        public static string ResolveFlowStage(CartoFactoryModel? m)
        {
            if (m == null) return "unknown";

            if (m.VehicleWeighingStatus == (int)VehicleWeighingStatus.DA_Can_Ra
                || m.VehicleWeighingStatus == (int)VehicleWeighingStatus.Quay_Lai_KT)
                return "weighed_out";

            if (m.TroughType != null
                || (m.VehicleTroughStatus != null && m.VehicleTroughStatus != (int)VehicleTroughStatus.Blank)
                || m.VehicleTroughTimeComeIn != null)
                return "trough";

            if (m.VehicleWeighedstatus == (int)VehicleWeighedstatus.Da_Can_Xong_Dau_Cao)
                return "weighed_in";

            if (m.VehicleWeighingType == (int)VehicleWeighingType.DA_Vao_Can
                || m.VehicleWeighingTimeComeIn != null)
                return "call_scale";

            if (m.LoadingStatus == (int)LoadingStatus.Da_HTTC
                || m.LoadType != null
                || m.ProcessingIsLoadingDate != null)
                return "processing";

            if (m.VehicleStatus == (int)VehicleStatus.Da_Den_NM
                || m.VehicleStatus == (int)VehicleStatus.Rac
                || m.VehicleArrivalDate != null)
                return "factory";

            return "registered";
        }

        public static string StageLabel(string stage) =>
            StageLabels.TryGetValue(stage ?? "", out var label) ? label : stage;

        public static ChatbotVehicleSummaryDto ToSummary(CartoFactoryModel m)
        {
            var stage = ResolveFlowStage(m);
            return new ChatbotVehicleSummaryDto
            {
                Id = m.Id,
                RecordNumber = m.RecordNumber,
                LoadingOrder = m.LoadingOrder,
                DisplayStt = m.DisplayStt,
                VehicleNumber = m.VehicleNumber,
                CustomerName = m.CustomerName,
                DriverName = m.DriverName,
                PhoneNumber = m.PhoneNumber,
                VehicleLoad = m.VehicleLoad,
                RegisterDateOnline = m.RegisterDateOnline,
                VehicleArrivalDate = m.VehicleArrivalDate,
                VehicleStatus = m.VehicleStatus,
                VehicleStatusName = m.VehicleStatusName,
                LoadType = m.LoadType,
                LoadTypeName = m.LoadTypeName,
                LoadingStatus = m.LoadingStatus,
                LoadingStatusName = m.LoadingStatusName,
                VehicleWeighingType = m.VehicleWeighingType,
                VehicleWeighingTypeName = m.VehicleWeighingTypeName,
                VehicleWeighedstatus = m.VehicleWeighedstatus,
                VehicleWeighedstatusName = m.VehicleWeighedstatusName,
                TroughType = m.TroughType,
                TroughTypeName = m.TroughTypeName,
                VehicleTroughStatus = m.VehicleTroughStatus,
                VehicleTroughStatusName = m.VehicleTroughStatusName,
                VehicleWeighingStatus = m.VehicleWeighingStatus,
                VehicleWeighingStatusName = m.VehicleWeighingStatusName,
                GoodsType = m.GoodsType,
                GoodsTypeName = m.GoodsTypeName,
                Rank = m.Rank,
                RankName = m.RankName,
                FlowStage = stage,
                FlowStageLabel = StageLabel(stage)
            };
        }

        public static ChatbotVehicleDetailDto ToDetail(CartoFactoryModel m, IEnumerable<TroughWeight>? troughWeights = null)
        {
            var dto = new ChatbotVehicleDetailDto();
            var summary = ToSummary(m);
            CopySummary(summary, dto);

            dto.LicenseNumber = m.LicenseNumber;
            dto.ProtectNotes = m.ProtectNotes;
            dto.CSNotes = m.CSNotes;
            dto.CSInternalNotes = m.CSInternalNotes;
            dto.Note = m.Note;
            dto.CheckerName = m.CheckerName;
            dto.ForkliftName = m.ForkliftName;
            dto.VehicleLoadTaken = m.VehicleLoadTaken;
            dto.VehicleWeightIn = m.VehicleWeightIn;
            dto.VehicleWeightOut = m.VehicleWeightOut;
            dto.VehicleTroughWeight = m.VehicleTroughWeight;
            dto.VehicleWeightMax = m.VehicleWeightMax;
            dto.NetWeightRepeat = m.NetWeightRepeat;
            dto.NetWeightTruck = m.NetWeightTruck;
            dto.VehicleWeighingTimeComeIn = m.VehicleWeighingTimeComeIn;
            dto.VehicleWeighingTimeComeOut = m.VehicleWeighingTimeComeOut;
            dto.VehicleWeighingTimeComplete = m.VehicleWeighingTimeComplete;
            dto.ProcessingIsLoadingDate = m.ProcessingIsLoadingDate;
            dto.VehicleTroughTimeComeIn = m.VehicleTroughTimeComeIn;
            dto.VehicleTroughTimeComeOut = m.VehicleTroughTimeComeOut;

            var weights = troughWeights ?? m.ListTroughWeight;
            if (weights != null)
            {
                dto.TroughWeights = weights.Select(w => new ChatbotTroughWeightDto
                {
                    Id = w.Id,
                    TroughType = w.TroughType,
                    Weight = w.VehicleTroughWeight,
                    CreatedDate = w.CreatedDate
                }).ToList();
            }

            if (m.ObdList != null)
            {
                dto.ObdList = m.ObdList.Select(o => new ChatbotObdDto
                {
                    Id = o.Id,
                    Delivery = o.DeliveryText,
                    ShipToParty = o.ShipToParty,
                    ShipToPartyName = o.ShipToPartyName,
                    NetWeight = o.NetWeight,
                    TotalWeight = o.TotalWeight
                }).ToList();
            }

            dto.WeightApproveStatus = m.WeightApproveStatus;
            dto.CheckLoadWeight = m.CheckLoadWeight;
            dto.ObdNetWeightTotal = m.ObdNetWeightTotal;
            dto.NetWeightKg = m.ObdNetWeightTotal;

            return dto;
        }

        /// <summary>Overwrite OBD list/totals from chatbot SP (Delivery+LoadingDate+Version).</summary>
        public static void ApplyChatbotObdWeights(
            ChatbotVehicleDetailDto dto,
            ChatbotVehicleWeightHeaderRow? header,
            IReadOnlyList<ChatbotObdDeliveryWeightRow>? deliveries)
        {
            if (header == null) return;
            dto.NetWeightKg = header.NetWeightKg;
            dto.ObdNetWeightTotal = header.NetWeightKg;
            dto.VehicleWeightIn = header.WeighInKg;
            dto.VehicleWeightOut = header.WeighOutKg;
            dto.VehicleTroughWeight = header.TroughWeightKg;
            dto.NetWeightRepeat = header.NetRepeatKg;
            dto.NetWeightTruck = header.NetTruckKg;
            dto.VehicleWeightMax = header.InspectionMaxLoadKg;
            dto.CheckLoadWeight = header.CheckLoadKg;
            dto.WeightApproveStatus = header.WeightApproveStatus;

            if (deliveries == null || deliveries.Count == 0) return;
            dto.ObdList = deliveries.Select(d => new ChatbotObdDto
            {
                Id = d.Delivery,
                Delivery = d.Delivery.ToString(),
                ShipToParty = d.ShipToParty,
                ShipToPartyName = d.ShipToPartyName,
                NetWeight = d.NetKg,
                TotalWeight = d.TotalKg
            }).ToList();
        }

        public static VehicleInspectionUpdateModel ToUpdateModel(CartoFactoryModel detail, int updatedBy = 0)
        {
            return new VehicleInspectionUpdateModel
            {
                Id = detail.Id,
                RecordNumber = detail.RecordNumber,
                LoadingOrder = detail.LoadingOrder,
                CustomerName = detail.CustomerName,
                VehicleNumber = detail.VehicleNumber,
                RegisterDateOnline = detail.RegisterDateOnline,
                DriverName = detail.DriverName,
                LicenseNumber = detail.LicenseNumber,
                PhoneNumber = detail.PhoneNumber,
                VehicleLoad = detail.VehicleLoad,
                VehicleStatus = detail.VehicleStatus,
                LoadType = detail.LoadType,
                IssueCreateDate = detail.IssueCreateDate,
                IssueUpdatedDate = detail.IssueUpdatedDate,
                VehicleWeighingType = detail.VehicleWeighingType,
                VehicleWeighingTimeComeIn = detail.VehicleWeighingTimeComeIn,
                VehicleWeighingTimeComeOut = detail.VehicleWeighingTimeComeOut,
                VehicleWeighingTimeComplete = detail.VehicleWeighingTimeComplete,
                TroughType = detail.TroughType,
                VehicleTroughTimeComeIn = detail.VehicleTroughTimeComeIn,
                VehicleTroughTimeComeOut = detail.VehicleTroughTimeComeOut,
                VehicleTroughWeight = detail.VehicleTroughWeight,
                VehicleTroughStatus = detail.VehicleTroughStatus,
                LoadingStatus = detail.LoadingStatus,
                VehicleWeighedstatus = detail.VehicleWeighedstatus,
                TimeCallVehicleTroughTimeComeIn = detail.TimeCallVehicleTroughTimeComeIn,
                LoadingType = detail.LoadingType,
                VehicleArrivalDate = detail.VehicleArrivalDate,
                ProcessingIsLoadingDate = detail.ProcessingIsLoadingDate,
                VehicleWeightMax = detail.VehicleWeightMax,
                VehicleLoadTaken = detail.VehicleLoadTaken,
                CreatedBy = updatedBy,
                ProtectNotes = detail.ProtectNotes,
                TrangThai = detail.TrangThai,
                Rank = detail.Rank,
                RankName = detail.RankName,
                CSNotes = detail.CSNotes,
                CSInternalNotes = detail.CSInternalNotes,
                VehicleWeightIn = detail.VehicleWeightIn,
                VehicleWeightOut = detail.VehicleWeightOut,
                GoodsType = detail.GoodsType,
                VehicleWeighingStatus = detail.VehicleWeighingStatus,
                Note = detail.Note,
                CheckerName = detail.CheckerName,
                ForkliftName = detail.ForkliftName
            };
        }

        public static string NormalizePlate(string? plate) => ChatbotPlateNormalizer.Normalize(plate);

        public static ChatbotPagedResult<T> Paginate<T>(IEnumerable<T> source, int page, int pageSize, int maxPageSize)
        {
            page = page < 1 ? 1 : page;
            pageSize = pageSize < 1 ? 20 : Math.Min(pageSize, maxPageSize <= 0 ? 100 : maxPageSize);
            var list = source?.ToList() ?? new List<T>();
            var total = list.Count;
            var items = list.Skip((page - 1) * pageSize).Take(pageSize).ToList();
            return new ChatbotPagedResult<T>
            {
                Items = items,
                Page = page,
                PageSize = pageSize,
                TotalCount = total
            };
        }

        private static void CopySummary(ChatbotVehicleSummaryDto from, ChatbotVehicleSummaryDto to)
        {
            to.Id = from.Id;
            to.RecordNumber = from.RecordNumber;
            to.LoadingOrder = from.LoadingOrder;
            to.DisplayStt = from.DisplayStt;
            to.VehicleNumber = from.VehicleNumber;
            to.CustomerName = from.CustomerName;
            to.DriverName = from.DriverName;
            to.PhoneNumber = from.PhoneNumber;
            to.VehicleLoad = from.VehicleLoad;
            to.RegisterDateOnline = from.RegisterDateOnline;
            to.VehicleArrivalDate = from.VehicleArrivalDate;
            to.VehicleStatus = from.VehicleStatus;
            to.VehicleStatusName = from.VehicleStatusName;
            to.LoadType = from.LoadType;
            to.LoadTypeName = from.LoadTypeName;
            to.LoadingStatus = from.LoadingStatus;
            to.LoadingStatusName = from.LoadingStatusName;
            to.VehicleWeighingType = from.VehicleWeighingType;
            to.VehicleWeighingTypeName = from.VehicleWeighingTypeName;
            to.VehicleWeighedstatus = from.VehicleWeighedstatus;
            to.VehicleWeighedstatusName = from.VehicleWeighedstatusName;
            to.TroughType = from.TroughType;
            to.TroughTypeName = from.TroughTypeName;
            to.VehicleTroughStatus = from.VehicleTroughStatus;
            to.VehicleTroughStatusName = from.VehicleTroughStatusName;
            to.VehicleWeighingStatus = from.VehicleWeighingStatus;
            to.VehicleWeighingStatusName = from.VehicleWeighingStatusName;
            to.GoodsType = from.GoodsType;
            to.GoodsTypeName = from.GoodsTypeName;
            to.Rank = from.Rank;
            to.RankName = from.RankName;
            to.FlowStage = from.FlowStage;
            to.FlowStageLabel = from.FlowStageLabel;
        }
    }
}
