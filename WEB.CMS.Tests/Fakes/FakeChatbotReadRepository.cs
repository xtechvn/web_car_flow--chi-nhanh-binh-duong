using WEB.CMS.Chatbot.Data;
using WEB.CMS.Chatbot.Services;

namespace WEB.CMS.Tests.Fakes;

public sealed class FakeChatbotReadRepository : IChatbotReadRepository
{
    public TimeSpan TimeReset { get; set; } = new(17, 55, 0);
    public ChatbotDriverVehicleRow? DriverVehicle { get; set; }
    public ChatbotQueuePositionRow? QueuePosition { get; set; }
    public ChatbotCallStatusRow? CallStatus { get; set; }
    public ChatbotInspectionRow? Inspection { get; set; }
    public ChatbotRegistrationRulesRow? RegistrationRules { get; set; }
    public List<ChatbotTroughBoardRow> Troughs { get; set; } = new();
    public List<ChatbotWeighingExceptionRow> WeighingExceptions { get; set; } = new();
    public List<ChatbotInspectionExpiringRow> InspectionsExpiring { get; set; } = new();
    public ChatbotObdDailySummaryRow ObdSummary { get; set; } = new();
    public List<ChatbotObdShipToRow> ObdByShipTo { get; set; } = new();

    public string? LastNormalizedPlate { get; private set; }
    public string? LastPhoneLast4 { get; private set; }

    public Task<TimeSpan> GetTimeResetAsync(CancellationToken ct = default) =>
        Task.FromResult(TimeReset);

    public Task<ChatbotDriverVehicleRow?> FindDriverVehicleAsync(
        string normalizedPlate, string phoneLast4, DateTime cutoffToday, DateTime businessDate, int top,
        CancellationToken ct = default)
    {
        LastNormalizedPlate = normalizedPlate;
        LastPhoneLast4 = phoneLast4;
        return Task.FromResult(DriverVehicle);
    }

    public Task<ChatbotQueuePositionRow?> GetDriverQueuePositionAsync(
        string normalizedPlate, string phoneLast4, DateTime cutoffToday, DateTime businessDate, int top,
        CancellationToken ct = default)
    {
        LastNormalizedPlate = normalizedPlate;
        LastPhoneLast4 = phoneLast4;
        return Task.FromResult(QueuePosition);
    }

    public Task<ChatbotCallStatusRow?> GetDriverCallStatusAsync(
        string normalizedPlate, string phoneLast4, DateTime cutoffToday, DateTime businessDate, int top,
        CancellationToken ct = default)
    {
        LastNormalizedPlate = normalizedPlate;
        LastPhoneLast4 = phoneLast4;
        return Task.FromResult(CallStatus);
    }

    public Task<ChatbotInspectionRow?> GetDriverInspectionAsync(
        string normalizedPlate, string phoneLast4, DateTime cutoffToday, DateTime businessDate, int top,
        CancellationToken ct = default)
    {
        LastNormalizedPlate = normalizedPlate;
        LastPhoneLast4 = phoneLast4;
        return Task.FromResult(Inspection);
    }

    public Task<ChatbotRegistrationRulesRow?> GetRegistrationRulesAsync(
        int counterResetOffsetMinutes, int samePlateLockMinutes, CancellationToken ct = default)
    {
        if (RegistrationRules != null) return Task.FromResult<ChatbotRegistrationRulesRow?>(RegistrationRules);
        var window = ChatbotBusinessDate.Resolve(DateTime.Now, TimeReset, counterResetOffsetMinutes);
        return Task.FromResult<ChatbotRegistrationRulesRow?>(new ChatbotRegistrationRulesRow
        {
            TimeReset = ChatbotBusinessDate.FormatTimeReset(TimeReset),
            CounterResetOffsetMinutes = counterResetOffsetMinutes,
            SamePlateLockMinutes = samePlateLockMinutes,
            NowLocal = DateTime.Now,
            BusinessDateForRegistrationNow = window.BusinessDate,
            PeriodStart = window.PeriodStart,
            PeriodEnd = window.PeriodEnd
        });
    }

    public Task<IReadOnlyList<ChatbotTroughBoardRow>> GetTroughsBoardAsync(
        DateTime cutoffToday, int top, CancellationToken ct = default) =>
        Task.FromResult((IReadOnlyList<ChatbotTroughBoardRow>)Troughs);

    public Task<IReadOnlyList<ChatbotWeighingExceptionRow>> GetWeighingExceptionsAsync(
        DateTime businessDate, DateTime cutoff, int top, CancellationToken ct = default) =>
        Task.FromResult((IReadOnlyList<ChatbotWeighingExceptionRow>)WeighingExceptions);

    public Task<IReadOnlyList<ChatbotInspectionExpiringRow>> GetInspectionsExpiringAsync(
        DateTime cutoffToday, int days, int top, CancellationToken ct = default) =>
        Task.FromResult((IReadOnlyList<ChatbotInspectionExpiringRow>)InspectionsExpiring);

    public Task<(ChatbotObdDailySummaryRow Summary, IReadOnlyList<ChatbotObdShipToRow> ByShipTo)> GetObdDailyAsync(
        DateTime businessDate, int top, CancellationToken ct = default) =>
        Task.FromResult((ObdSummary, (IReadOnlyList<ChatbotObdShipToRow>)ObdByShipTo));
}
