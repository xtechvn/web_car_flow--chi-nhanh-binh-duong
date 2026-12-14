namespace WEB.CMS.Chatbot.Data
{
    public sealed class ChatbotDriverVehicleRow
    {
        public string? MatchStatus { get; set; }
        public int MatchCount { get; set; }
        public string? MaskedPlate { get; set; }
        public int Id { get; set; }
        public int? RecordNumber { get; set; }
        public int? LoadingOrder { get; set; }
        public string? VehicleNumber { get; set; }
        public string? PhoneNumber { get; set; }
        public DateTime? RegisterDateOnline { get; set; }
        public DateTime BusinessDate { get; set; }
        public string? ListKind { get; set; }
        public int? VehicleStatus { get; set; }
        public int? LoadingStatus { get; set; }
        public int? VehicleWeighingType { get; set; }
        public int? VehicleWeighedstatus { get; set; }
        public int? TroughType { get; set; }
        public int? VehicleTroughStatus { get; set; }
        public int? VehicleWeighingStatus { get; set; }
        public DateTime? VehicleArrivalDate { get; set; }
        public DateTime? ProcessingIsLoadingDate { get; set; }
        public DateTime? VehicleWeighingTimeComeIn { get; set; }
        public DateTime? VehicleWeighingTimeComeOut { get; set; }
        public DateTime? TimeCallVehicleTroughTimeComeIn { get; set; }
        public DateTime? VehicleTroughTimeComeIn { get; set; }
        public DateTime? VehicleTroughTimeComeOut { get; set; }
        public DateTime? VehicleWeighingTimeComplete { get; set; }
        public int? LoadType { get; set; }
    }

    public sealed class ChatbotQueuePositionRow
    {
        public string? MatchStatus { get; set; }
        public int MatchCount { get; set; }
        public string? MaskedPlate { get; set; }
        public int Id { get; set; }
        public int VehiclesAhead { get; set; }
        public double? AvgMinutesPerVehicle { get; set; }
        public int SampleCount { get; set; }
        public int? EstimatedWaitMinutes { get; set; }
        public string? CurrentStage { get; set; }
        public string? ListKind { get; set; }
        public int? RecordNumber { get; set; }
    }

    public sealed class ChatbotCallStatusRow
    {
        public string? MatchStatus { get; set; }
        public int MatchCount { get; set; }
        public string? MaskedPlate { get; set; }
        public int Id { get; set; }
        public int CalledToScale { get; set; }
        public DateTime? CalledToScaleAt { get; set; }
        public int CalledToTrough { get; set; }
        public DateTime? CalledToTroughAt { get; set; }
        public int? TroughNumber { get; set; }
        public int? TroughStatus { get; set; }
        public string? TroughStatusLabelVi { get; set; }
        public DateTime? TroughStatusSince { get; set; }
    }

    public sealed class ChatbotInspectionRow
    {
        public string? MatchStatus { get; set; }
        public int MatchCount { get; set; }
        public string? MaskedPlate { get; set; }
        public int Id { get; set; }
        public DateTime? ExpirationDate { get; set; }
        public int Status { get; set; }
    }

    public sealed class ChatbotRegistrationRulesRow
    {
        public string? TimeReset { get; set; }
        public int CounterResetOffsetMinutes { get; set; }
        public int SamePlateLockMinutes { get; set; }
        public DateTime NowLocal { get; set; }
        public DateTime BusinessDateForRegistrationNow { get; set; }
        public DateTime PeriodStart { get; set; }
        public DateTime PeriodEnd { get; set; }
    }

    public sealed class ChatbotTroughBoardRow
    {
        public int TroughNumber { get; set; }
        public string? VehicleNumber { get; set; }
        public int? QueueNumber { get; set; }
        public int? TroughStatus { get; set; }
        public string? TroughStatusLabelVi { get; set; }
        public DateTime? StatusSince { get; set; }
        public int IsOccupied { get; set; }
    }

    public sealed class ChatbotWeighingExceptionRow
    {
        public int Id { get; set; }
        public string? VehicleNumber { get; set; }
        public int? RecordNumber { get; set; }
        public int? LoadingOrder { get; set; }
        public string? CustomerName { get; set; }
        public string? ExceptionKind { get; set; }
        public string? WeightApproveStatus { get; set; }
        public decimal? CheckLoadWeight { get; set; }
        public decimal? VehicleWeightMax { get; set; }
        public decimal? ObdNetWeightTotal { get; set; }
        public int? GoodsType { get; set; }
        public decimal? TareDiffKg { get; set; }
        public decimal? NetWeightRepeat { get; set; }
        public decimal? NetWeightTruck { get; set; }
        public decimal? VehicleWeightOut { get; set; }
        public decimal? ObdTotalWeightSum { get; set; }
    }

    public sealed class ChatbotInspectionExpiringRow
    {
        public int VehicleId { get; set; }
        public string? VehicleNumber { get; set; }
        public int? RecordNumber { get; set; }
        public DateTime? ExpirationDate { get; set; }
        public int Status { get; set; }
    }

    public sealed class ChatbotObdDailySummaryRow
    {
        public int Count { get; set; }
        public decimal TotalNetWeight { get; set; }
    }

    public sealed class ChatbotObdShipToRow
    {
        public string? ShipToParty { get; set; }
        public string? ShipToPartyName { get; set; }
        public int Count { get; set; }
        public decimal TotalNetWeight { get; set; }
    }

    public sealed class ChatbotVehicleObdNetRow
    {
        public int VehicleInspectionId { get; set; }
        public decimal NetWeightKg { get; set; }
        public decimal? ObdTotalKg { get; set; }
    }

    public sealed class ChatbotVehiclePhoneRow
    {
        public int VehicleInspectionId { get; set; }
        public string? PhoneNumber { get; set; }
    }

    public sealed class ChatbotVehicleWeightHeaderRow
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
    }

    public sealed class ChatbotObdDeliveryWeightRow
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

    public sealed class ChatbotTroughWeightRow
    {
        public int Id { get; set; }
        public int? TroughType { get; set; }
        public decimal? WeightKg { get; set; }
        public DateTime? CreatedDate { get; set; }
        public DateTime? StartDate { get; set; }
        public DateTime? EndDate { get; set; }
    }

    public sealed class ChatbotMultiWeightRow
    {
        public long Id { get; set; }
        public byte WeightKind { get; set; }
        public int LineNo { get; set; }
        public decimal NetWeightKg { get; set; }
        public DateTime? CreatedDate { get; set; }
        public DateTime? UpdatedDate { get; set; }
    }

    public sealed class ChatbotVehicleAudioTripRow
    {
        public int VehicleInspectionId { get; set; }
        public string? Plate { get; set; }
        public DateTime? RegisterDateOnline { get; set; }
        public string? ScaleAudioUrl { get; set; }
        public string? TroughAudioUrl { get; set; }
        public int? TroughNo { get; set; }
        public string? TroughNumberAudioUrl { get; set; }
    }

    public sealed class ChatbotVehicleAudioHistoryRow
    {
        public long Id { get; set; }
        public string? Plate { get; set; }
        public string? Url { get; set; }
        public string? Kind { get; set; }
        public int? SourceInspectionId { get; set; }
        public DateTime? CreatedAt { get; set; }
    }

    public sealed class ChatbotTroughAudioClipRow
    {
        public int TroughNo { get; set; }
        public string? AudioUrl { get; set; }
    }
}
