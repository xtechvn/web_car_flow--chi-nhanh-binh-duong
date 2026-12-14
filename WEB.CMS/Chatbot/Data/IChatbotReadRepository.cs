namespace WEB.CMS.Chatbot.Data
{
    /// <summary>DAL đọc dành riêng chatbot — fake được trong unit test.</summary>
    public interface IChatbotReadRepository
    {
        Task<TimeSpan> GetTimeResetAsync(CancellationToken ct = default);

        /// <summary>0 rows = not found; MatchStatus=ambiguous → many MaskedPlate rows; else 1 found row.</summary>
        Task<IReadOnlyList<ChatbotDriverVehicleRow>> FindDriverVehicleAsync(
            string? normalizedPlate,
            string? phoneLast4,
            DateTime cutoffToday,
            DateTime businessDate,
            int top,
            CancellationToken ct = default);

        Task<IReadOnlyList<ChatbotQueuePositionRow>> GetDriverQueuePositionAsync(
            string? normalizedPlate,
            string? phoneLast4,
            DateTime cutoffToday,
            DateTime businessDate,
            int top,
            CancellationToken ct = default);

        Task<IReadOnlyList<ChatbotCallStatusRow>> GetDriverCallStatusAsync(
            string? normalizedPlate,
            string? phoneLast4,
            DateTime cutoffToday,
            DateTime businessDate,
            int top,
            CancellationToken ct = default);

        Task<IReadOnlyList<ChatbotInspectionRow>> GetDriverInspectionAsync(
            string? normalizedPlate,
            string? phoneLast4,
            DateTime cutoffToday,
            DateTime businessDate,
            int top,
            CancellationToken ct = default);

        Task<ChatbotRegistrationRulesRow?> GetRegistrationRulesAsync(
            int counterResetOffsetMinutes,
            int samePlateLockMinutes,
            CancellationToken ct = default);

        Task<IReadOnlyList<ChatbotTroughBoardRow>> GetTroughsBoardAsync(
            DateTime cutoffToday,
            int top,
            CancellationToken ct = default);

        Task<IReadOnlyList<ChatbotWeighingExceptionRow>> GetWeighingExceptionsAsync(
            DateTime businessDate,
            DateTime cutoff,
            int top,
            CancellationToken ct = default);

        Task<IReadOnlyList<ChatbotInspectionExpiringRow>> GetInspectionsExpiringAsync(
            DateTime cutoffToday,
            int days,
            int top,
            CancellationToken ct = default);

        Task<(ChatbotObdDailySummaryRow Summary, IReadOnlyList<ChatbotObdShipToRow> ByShipTo)> GetObdDailyAsync(
            DateTime businessDate,
            int top,
            CancellationToken ct = default);

        Task<IReadOnlyList<ChatbotVehicleObdNetRow>> GetVehicleObdNetBatchAsync(
            IReadOnlyList<int> vehicleInspectionIds,
            CancellationToken ct = default);

        Task<IReadOnlyList<ChatbotVehiclePhoneRow>> GetVehiclePhonesBatchAsync(
            IReadOnlyList<int> vehicleInspectionIds,
            CancellationToken ct = default);

        Task<(
            ChatbotVehicleWeightHeaderRow? Header,
            IReadOnlyList<ChatbotObdDeliveryWeightRow> Deliveries,
            IReadOnlyList<ChatbotTroughWeightRow> Troughs,
            IReadOnlyList<ChatbotMultiWeightRow> MultiWeights
        )> GetVehicleWeightsAsync(int vehicleInspectionId, CancellationToken ct = default);

        Task<(
            IReadOnlyList<ChatbotVehicleAudioTripRow> Trips,
            IReadOnlyList<ChatbotVehicleAudioHistoryRow> History,
            IReadOnlyList<ChatbotTroughAudioClipRow> TroughClips
        )> GetVehicleAudioAsync(
            string? plate,
            int? vehicleInspectionId,
            DateTime? date,
            int top,
            CancellationToken ct = default);
    }
}
