using System.ComponentModel.DataAnnotations;

namespace WEB.CMS.Chatbot.Models
{
    /// <summary>Query nhận diện xe tài xế: biển + 4 số cuối SĐT.</summary>
    public sealed class ChatbotDriverIdentityRequest
    {
        [Required]
        [MaxLength(20)]
        public string Plate { get; set; } = string.Empty;

        /// <summary>Đúng 4 chữ số cuối của số điện thoại đăng ký.</summary>
        [Required]
        [RegularExpression(@"^\d{4}$", ErrorMessage = "phoneLast4 phải đúng 4 chữ số")]
        public string PhoneLast4 { get; set; } = string.Empty;
    }

    /// <summary>GET driver/my-vehicle — không lộ SĐT đầy đủ / cân / KH khác.</summary>
    public sealed class ChatbotDriverMyVehicleDto
    {
        public int QueueNumber { get; set; }
        public DateTime? RegistrationTime { get; set; }
        public DateTime BusinessDate { get; set; }
        /// <summary>B1–B6 hoặc registered.</summary>
        public string CurrentStage { get; set; } = "unknown";
        public string CurrentStageLabelVi { get; set; } = "Không xác định";
        /// <summary>registered_online | at_factory</summary>
        public string ListKind { get; set; } = "at_factory";
        public string ListKindLabelVi { get; set; } = "Danh sách xe đến nhà máy";
        public string? VehicleNumber { get; set; }
    }

    public sealed class ChatbotDriverQueuePositionDto
    {
        public int QueueNumber { get; set; }
        public string CurrentStage { get; set; } = "unknown";
        public string CurrentStageLabelVi { get; set; } = "Không xác định";
        public string ListKind { get; set; } = "at_factory";
        /// <summary>Số xe cùng stage/list đang xếp trước (không gồm bản thân).</summary>
        public int VehiclesAhead { get; set; }
        /// <summary>
        /// Ước lượng phút chờ = VehiclesAhead × AvgMinutesPerVehicleToday.
        /// Null khi chưa đủ mẫu (&lt; MinSamples).
        /// </summary>
        public int? EstimatedWaitMinutes { get; set; }
        public double? AvgMinutesPerVehicleToday { get; set; }
        public int SampleCount { get; set; }
        public string EstimateFormula { get; set; } =
            "estimatedWaitMinutes = vehiclesAhead * avgMinutesPerVehicleToday; " +
            "avg = AVG(completed stage duration) for same stage on current business date; " +
            "null when sampleCount < 3";
    }

    public sealed class ChatbotDriverCallStatusDto
    {
        public bool CalledToScale { get; set; }
        public DateTime? CalledToScaleAt { get; set; }
        public bool CalledToTrough { get; set; }
        public DateTime? CalledToTroughAt { get; set; }
        public int? TroughNumber { get; set; }
        public int? TroughStatus { get; set; }
        public string? TroughStatusLabelVi { get; set; }
        public DateTime? TroughStatusSince { get; set; }
    }

    public sealed class ChatbotDriverInspectionDto
    {
        public DateTime? ExpirationDate { get; set; }
        /// <summary>1 none, 2 valid, 3 expiring ≤7d, 4 expired.</summary>
        public int Status { get; set; }
        public string StatusLabelVi { get; set; } = "Chưa có";
    }

    public sealed class ChatbotRegistrationRulesDto
    {
        public string TimeReset { get; set; } = "17:55";
        public int CounterResetOffsetMinutes { get; set; } = 5;
        public int SamePlateLockMinutes { get; set; } = 15;
        public DateTime Now { get; set; }
        public DateTime BusinessDateForRegistrationNow { get; set; }
        public DateTime PeriodStart { get; set; }
        public DateTime PeriodEnd { get; set; }
        public string ExplanationVi { get; set; } = string.Empty;
        public string ExplanationEn { get; set; } = string.Empty;
    }
}
