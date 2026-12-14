using System.ComponentModel.DataAnnotations;

namespace WEB.CMS.Chatbot.Models
{
    /// <summary>DTO tóm tắt xe cho chatbot — không lộ entity EF.</summary>
    public class ChatbotVehicleSummaryDto
    {
        public int Id { get; set; }
        public int? RecordNumber { get; set; }
        public int? LoadingOrder { get; set; }
        public int DisplayStt { get; set; }
        public string? VehicleNumber { get; set; }
        public string? CustomerName { get; set; }
        public string? DriverName { get; set; }
        public string? PhoneNumber { get; set; }
        public string? VehicleLoad { get; set; }
        public DateTime? RegisterDateOnline { get; set; }
        public DateTime? VehicleArrivalDate { get; set; }

        public int? VehicleStatus { get; set; }
        public string? VehicleStatusName { get; set; }
        public int? LoadType { get; set; }
        public string? LoadTypeName { get; set; }
        public int? LoadingStatus { get; set; }
        public string? LoadingStatusName { get; set; }
        public int? VehicleWeighingType { get; set; }
        public string? VehicleWeighingTypeName { get; set; }
        public int? VehicleWeighedstatus { get; set; }
        public string? VehicleWeighedstatusName { get; set; }
        public int? TroughType { get; set; }
        public string? TroughTypeName { get; set; }
        public int? VehicleTroughStatus { get; set; }
        public string? VehicleTroughStatusName { get; set; }
        public int? VehicleWeighingStatus { get; set; }
        public string? VehicleWeighingStatusName { get; set; }
        public int? GoodsType { get; set; }
        public string? GoodsTypeName { get; set; }
        public int? Rank { get; set; }
        public string? RankName { get; set; }

        /// <summary>Giai đoạn hiện tại ước lượng: registered|factory|processing|call_scale|weighed_in|trough|weighed_out|unknown</summary>
        public string FlowStage { get; set; } = "unknown";
        public string FlowStageLabel { get; set; } = "Không xác định";

        /// <summary>Σ OBD NetWeight (kg) — Delivery+LoadingDate+latest Version (SP_Chatbot_VehicleObdNetBatch).</summary>
        public decimal? NetWeightKg { get; set; }
    }

    public class ChatbotVehicleDetailDto : ChatbotVehicleSummaryDto
    {
        public string? LicenseNumber { get; set; }
        public string? ProtectNotes { get; set; }
        public string? CSNotes { get; set; }
        public string? CSInternalNotes { get; set; }
        public string? Note { get; set; }
        public string? CheckerName { get; set; }
        public string? ForkliftName { get; set; }
        public decimal? VehicleLoadTaken { get; set; }
        public decimal? VehicleWeightIn { get; set; }
        public decimal? VehicleWeightOut { get; set; }
        public decimal? VehicleTroughWeight { get; set; }
        public decimal? VehicleWeightMax { get; set; }
        public decimal? NetWeightRepeat { get; set; }
        public decimal? NetWeightTruck { get; set; }
        public DateTime? VehicleWeighingTimeComeIn { get; set; }
        public DateTime? VehicleWeighingTimeComeOut { get; set; }
        public DateTime? VehicleWeighingTimeComplete { get; set; }
        public DateTime? ProcessingIsLoadingDate { get; set; }
        public DateTime? VehicleTroughTimeComeIn { get; set; }
        public DateTime? VehicleTroughTimeComeOut { get; set; }
        public List<ChatbotTroughWeightDto> TroughWeights { get; set; } = new();
        public List<ChatbotObdDto> ObdList { get; set; } = new();
        /// <summary>Duyệt cân: OK | Thiếu hàng | PM REVIEWED (công thức CartoFactoryModel).</summary>
        public string? WeightApproveStatus { get; set; }
        public decimal? CheckLoadWeight { get; set; }
        /// <summary>Σ OBD net (kg) — same as NetWeightKg; kept for prior tool schemas.</summary>
        public decimal? ObdNetWeightTotal { get; set; }
    }

    /// <summary>GET vehicles/{id}/weights — full weigh / OBD / trough / multi-weight snapshot.</summary>
    public sealed class ChatbotVehicleWeightsDto
    {
        public int VehicleInspectionId { get; set; }
        public string? VehicleNumber { get; set; }
        public decimal WeighInKg { get; set; }
        public decimal WeighOutKg { get; set; }
        public decimal TroughWeightKg { get; set; }
        public decimal NetRepeatKg { get; set; }
        public decimal NetTruckKg { get; set; }
        public decimal NetWeightKg { get; set; }
        public decimal? ObdTotalKg { get; set; }
        public decimal? TheoreticalTareKg { get; set; }
        public decimal? ActualTareKg { get; set; }
        public decimal? TareDiffKg { get; set; }
        public decimal? AllowedDiffKg { get; set; }
        public decimal InspectionMaxLoadKg { get; set; }
        public decimal CheckLoadKg { get; set; }
        public string? WeightApproveStatus { get; set; }
        public List<ChatbotObdDeliveryWeightDto> Deliveries { get; set; } = new();
        public List<ChatbotTroughWeightDto> Troughs { get; set; } = new();
        public List<ChatbotMultiWeightLineDto> MultiWeights { get; set; } = new();
    }

    public sealed class ChatbotObdDeliveryWeightDto
    {
        public long Delivery { get; set; }
        public DateTime? LoadingDate { get; set; }
        public int? Version { get; set; }
        public int LineCount { get; set; }
        public decimal NetKg { get; set; }
        public decimal? TotalKg { get; set; }
        public string? ShipToParty { get; set; }
        public string? ShipToPartyName { get; set; }
    }

    public sealed class ChatbotMultiWeightLineDto
    {
        public long Id { get; set; }
        /// <summary>1=out, 2=repeat, 3=truck</summary>
        public byte WeightKind { get; set; }
        public int LineNo { get; set; }
        public decimal NetWeightKg { get; set; }
        public DateTime? CreatedDate { get; set; }
        public DateTime? UpdatedDate { get; set; }
    }

    public class ChatbotTroughWeightDto
    {
        public int Id { get; set; }
        public int? TroughType { get; set; }
        public decimal? Weight { get; set; }
        public DateTime? CreatedDate { get; set; }
    }

    public class ChatbotObdDto
    {
        public long Id { get; set; }
        public string? Delivery { get; set; }
        public string? ShipToParty { get; set; }
        public string? ShipToPartyName { get; set; }
        public decimal NetWeight { get; set; }
        public decimal? TotalWeight { get; set; }
    }

    public class ChatbotLookupItemDto
    {
        public short CodeValue { get; set; }
        public string? Description { get; set; }
        public string Type { get; set; } = string.Empty;
    }

    public class ChatbotStatsSummaryDto
    {
        public DateTime? FromDate { get; set; }
        public DateTime? ToDate { get; set; }
        public double TotalCar { get; set; }
        public double TotalCarCompleted { get; set; }
        public double TotalCarUnfinished { get; set; }
        public double TotalCarArriving16h { get; set; }
        public double TotalCarMultipleTrough { get; set; }
        public double TotalWeightTroughType { get; set; }
        public double TotalWeightNotCompleted { get; set; }
        public double AvgTimePerCompletedCarHour { get; set; }
        public Dictionary<string, int> CountsByStage { get; set; } = new();
    }

    public class ChatbotStageCountDto
    {
        public string Stage { get; set; } = string.Empty;
        public string Label { get; set; } = string.Empty;
        public int Count { get; set; }
    }

    public class ChatbotVehicleSearchRequest
    {
        /// <summary>Biển số (partial match sau khi normalize).</summary>
        public string? Plate { get; set; }
        public string? Phone { get; set; }
        /// <summary>registered|factory|processing|call_scale|weighed_in|trough|weighed_out|all</summary>
        public string? Stage { get; set; }
        public int? LoadType { get; set; }
        public int? VehicleStatus { get; set; }
        /// <summary>Ngày nghiệp vụ (yyyy-MM-dd). Mặc định hôm nay theo cut-off TIME_RESET.</summary>
        public DateTime? Date { get; set; }
        public DateTime? FromDate { get; set; }
        public DateTime? ToDate { get; set; }
        public int Page { get; set; } = 1;
        public int PageSize { get; set; } = 20;
    }

    public class ChatbotRegisterVehicleRequest
    {
        [Required(ErrorMessage = "Thiếu biển số (PlateNumber)")]
        [MaxLength(20, ErrorMessage = "PlateNumber tối đa 20 ký tự")]
        public string PlateNumber { get; set; } = string.Empty;

        [Range(1, int.MaxValue, ErrorMessage = "QueueNumber phải > 0")]
        public int QueueNumber { get; set; }

        public DateTime? RegistrationTime { get; set; }

        [MaxLength(50)]
        public string? PhoneNumber { get; set; }

        [MaxLength(200)]
        public string? CustomerName { get; set; }

        [MaxLength(200)]
        public string? DriverName { get; set; }

        /// <summary>Tải trọng đăng ký (chuỗi như form tài xế).</summary>
        [MaxLength(50)]
        public string? VehicleLoad { get; set; }

        /// <summary>Camp / ghi chú GPLX phụ.</summary>
        [MaxLength(200)]
        public string? Camp { get; set; }
    }

    public class ChatbotUpdateStatusRequest
    {
        /// <summary>
        /// Loại cập nhật (khớp CarController.UpdateStatus type):
        /// 1=B1 đến NM, 2=B2 phân loại LoadType, 8=B2 hoàn tất TC,
        /// 3=B3 gọi cân, 9=B4 cân vào, 7=B6 cân ra.
        /// </summary>
        [Required]
        [Range(1, 18, ErrorMessage = "Type phải trong khoảng 1–18")]
        public int Type { get; set; }

        [Required]
        public int Status { get; set; }

        /// <summary>Trọng lượng phụ (vd. tải lấy khi phân loại B2).</summary>
        public int Weight { get; set; }

        [MaxLength(500)]
        public string? Note { get; set; }
    }

    public class ChatbotUpdateNotesRequest
    {
        [MaxLength(500)]
        public string? ProtectNotes { get; set; }

        [MaxLength(500)]
        public string? CSNotes { get; set; }

        [MaxLength(500)]
        public string? CSInternalNotes { get; set; }

        [MaxLength(500)]
        public string? Note { get; set; }
    }

    public class ChatbotWriteResultDto
    {
        public int Id { get; set; }
        public bool AlreadyExists { get; set; }
        public string? FlowStage { get; set; }
    }

    /// <summary>GET vehicles/audio and vehicles/{id}/audio — scale/trough call recordings.</summary>
    public sealed class ChatbotVehicleAudioDto
    {
        public string? Plate { get; set; }
        public List<ChatbotVehicleAudioTripDto> Trips { get; set; } = new();
        public List<ChatbotVehicleAudioHistoryDto> History { get; set; } = new();
        public ChatbotVehicleAudioLatestDto Latest { get; set; } = new();
        public string? MessageVi { get; set; }
    }

    public sealed class ChatbotVehicleAudioTripDto
    {
        public int VehicleInspectionId { get; set; }
        public DateTime? RegisterDate { get; set; }
        public string? ScaleAudioUrl { get; set; }
        public string? TroughAudioUrl { get; set; }
        public int? TroughNo { get; set; }
        public string? TroughNumberAudioUrl { get; set; }
        public bool? ScaleAudioReachable { get; set; }
        public bool? TroughAudioReachable { get; set; }
        public bool? TroughNumberAudioReachable { get; set; }
    }

    public sealed class ChatbotVehicleAudioHistoryDto
    {
        public string? Url { get; set; }
        public string Kind { get; set; } = "scale";
        public int? SourceInspectionId { get; set; }
        public DateTime? CreatedAt { get; set; }
        public bool? Reachable { get; set; }
    }

    public sealed class ChatbotVehicleAudioLatestDto
    {
        public string? ScaleAudioUrl { get; set; }
        public string? TroughAudioUrl { get; set; }
        public bool? ScaleAudioReachable { get; set; }
        public bool? TroughAudioReachable { get; set; }
    }
}
