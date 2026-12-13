namespace WEB.CMS.Chatbot.Data
{
    /// <summary>DAL đọc dành riêng chatbot — fake được trong unit test.</summary>
    public interface IChatbotReadRepository
    {
        Task<TimeSpan> GetTimeResetAsync(CancellationToken ct = default);

        Task<ChatbotDriverVehicleRow?> FindDriverVehicleAsync(
            string normalizedPlate,
            string phoneLast4,
            DateTime cutoffToday,
            DateTime businessDate,
            int top,
            CancellationToken ct = default);

        Task<ChatbotQueuePositionRow?> GetDriverQueuePositionAsync(
            string normalizedPlate,
            string phoneLast4,
            DateTime cutoffToday,
            DateTime businessDate,
            int top,
            CancellationToken ct = default);

        Task<ChatbotCallStatusRow?> GetDriverCallStatusAsync(
            string normalizedPlate,
            string phoneLast4,
            DateTime cutoffToday,
            DateTime businessDate,
            int top,
            CancellationToken ct = default);

        Task<ChatbotInspectionRow?> GetDriverInspectionAsync(
            string normalizedPlate,
            string phoneLast4,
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
    }
}
