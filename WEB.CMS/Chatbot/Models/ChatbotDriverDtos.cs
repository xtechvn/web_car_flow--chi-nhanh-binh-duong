using System.ComponentModel.DataAnnotations;

namespace WEB.CMS.Chatbot.Models
{
    /// <summary>Query nhận diện xe tài xế: biển và/hoặc 4 số cuối SĐT (cần ít nhất một).</summary>
    public sealed class ChatbotDriverIdentityRequest
    {
        [MaxLength(20)]
        public string? Plate { get; set; }

        /// <summary>Đúng 4 chữ số cuối của số điện thoại đăng ký (optional nếu có plate).</summary>
        [RegularExpression(@"^\d{4}$", ErrorMessage = "phoneLast4 phải đúng 4 chữ số")]
        public string? PhoneLast4 { get; set; }
    }

    /// <summary>Phone-only trùng nhiều biển — chatbot hỏi lại biển số.</summary>
    public sealed class ChatbotDriverAmbiguousDto
    {
        /// <summary>Always "ambiguous".</summary>
        public string MatchStatus { get; set; } = "ambiguous";
        public int MatchCount { get; set; }
        /// <summary>Full plates (Admin demo). Same as Plates; kept for older tool schemas.</summary>
        public IReadOnlyList<string> MaskedPlates { get; set; } = Array.Empty<string>();
        /// <summary>Full plates (Admin demo).</summary>
        public IReadOnlyList<string> Plates { get; set; } = Array.Empty<string>();
        public string MessageVi { get; set; } =
            "Có nhiều xe trùng 4 số cuối SĐT. Vui lòng cung cấp biển số.";
    }

    /// <summary>Kết quả tra cứu tài xế: found | ambiguous | not_found.</summary>
    public sealed class ChatbotDriverLookupResult<T>
    {
        public const string StatusFound = "found";
        public const string StatusAmbiguous = "ambiguous";
        public const string StatusNotFound = "not_found";

        public string MatchStatus { get; init; } = StatusNotFound;
        public T? Data { get; init; }
        public ChatbotDriverAmbiguousDto? Ambiguous { get; init; }

        public static ChatbotDriverLookupResult<T> Found(T data) =>
            new() { MatchStatus = StatusFound, Data = data };

        public static ChatbotDriverLookupResult<T> AmbiguousMatch(ChatbotDriverAmbiguousDto dto) =>
            new() { MatchStatus = StatusAmbiguous, Ambiguous = dto };

        public static ChatbotDriverLookupResult<T> NotFound() =>
            new() { MatchStatus = StatusNotFound };
    }

    /// <summary>GET driver/my-vehicle — demo Admin: any plate/phone4; full PhoneNumber returned.</summary>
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
        /// <summary>Full registered phone (demo open mode).</summary>
        public string? PhoneNumber { get; set; }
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
