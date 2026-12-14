using WEB.CMS.Chatbot.Data;
using WEB.CMS.Chatbot.Services;

namespace WEB.CMS.Tests.Fakes;

public sealed class FakeChatbotReadRepository : IChatbotReadRepository
{
    public TimeSpan TimeReset { get; set; } = new(17, 55, 0);
    public List<ChatbotDriverVehicleRow> DriverVehicles { get; set; } = new();
    public List<ChatbotQueuePositionRow> QueuePositions { get; set; } = new();
    public List<ChatbotCallStatusRow> CallStatuses { get; set; } = new();
    public List<ChatbotInspectionRow> Inspections { get; set; } = new();

    /// <summary>Convenience setter for single found row (tests).</summary>
    public ChatbotDriverVehicleRow? DriverVehicle
    {
        get => DriverVehicles.FirstOrDefault();
        set
        {
            DriverVehicles.Clear();
            if (value != null)
            {
                value.MatchStatus ??= "found";
                if (value.MatchCount <= 0) value.MatchCount = 1;
                DriverVehicles.Add(value);
            }
        }
    }

    public ChatbotQueuePositionRow? QueuePosition
    {
        get => QueuePositions.FirstOrDefault();
        set
        {
            QueuePositions.Clear();
            if (value != null)
            {
                value.MatchStatus ??= "found";
                if (value.MatchCount <= 0) value.MatchCount = 1;
                QueuePositions.Add(value);
            }
        }
    }

    public ChatbotCallStatusRow? CallStatus
    {
        get => CallStatuses.FirstOrDefault();
        set
        {
            CallStatuses.Clear();
            if (value != null)
            {
                value.MatchStatus ??= "found";
                if (value.MatchCount <= 0) value.MatchCount = 1;
                CallStatuses.Add(value);
            }
        }
    }

    public ChatbotInspectionRow? Inspection
    {
        get => Inspections.FirstOrDefault();
        set
        {
            Inspections.Clear();
            if (value != null)
            {
                value.MatchStatus ??= "found";
                if (value.MatchCount <= 0) value.MatchCount = 1;
                Inspections.Add(value);
            }
        }
    }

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

    public Task<IReadOnlyList<ChatbotDriverVehicleRow>> FindDriverVehicleAsync(
        string? normalizedPlate, string? phoneLast4, DateTime cutoffToday, DateTime businessDate, int top,
        CancellationToken ct = default)
    {
        LastNormalizedPlate = normalizedPlate;
        LastPhoneLast4 = phoneLast4;
        return Task.FromResult((IReadOnlyList<ChatbotDriverVehicleRow>)DriverVehicles);
    }

    public Task<IReadOnlyList<ChatbotQueuePositionRow>> GetDriverQueuePositionAsync(
        string? normalizedPlate, string? phoneLast4, DateTime cutoffToday, DateTime businessDate, int top,
        CancellationToken ct = default)
    {
        LastNormalizedPlate = normalizedPlate;
        LastPhoneLast4 = phoneLast4;
        return Task.FromResult((IReadOnlyList<ChatbotQueuePositionRow>)QueuePositions);
    }

    public Task<IReadOnlyList<ChatbotCallStatusRow>> GetDriverCallStatusAsync(
        string? normalizedPlate, string? phoneLast4, DateTime cutoffToday, DateTime businessDate, int top,
        CancellationToken ct = default)
    {
        LastNormalizedPlate = normalizedPlate;
        LastPhoneLast4 = phoneLast4;
        return Task.FromResult((IReadOnlyList<ChatbotCallStatusRow>)CallStatuses);
    }

    public Task<IReadOnlyList<ChatbotInspectionRow>> GetDriverInspectionAsync(
        string? normalizedPlate, string? phoneLast4, DateTime cutoffToday, DateTime businessDate, int top,
        CancellationToken ct = default)
    {
        LastNormalizedPlate = normalizedPlate;
        LastPhoneLast4 = phoneLast4;
        return Task.FromResult((IReadOnlyList<ChatbotInspectionRow>)Inspections);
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

    public Dictionary<int, decimal> ObdNetByVehicleId { get; set; } = new();
    public Dictionary<int, string?> PhoneByVehicleId { get; set; } = new();
    public ChatbotVehicleWeightHeaderRow? WeightHeader { get; set; }
    public List<ChatbotObdDeliveryWeightRow> WeightDeliveries { get; set; } = new();
    public List<ChatbotTroughWeightRow> WeightTroughs { get; set; } = new();
    public List<ChatbotMultiWeightRow> WeightMulti { get; set; } = new();

    public List<ChatbotVehicleAudioTripRow> AudioTrips { get; set; } = new();
    public List<ChatbotVehicleAudioHistoryRow> AudioHistory { get; set; } = new();
    public List<ChatbotTroughAudioClipRow> TroughAudioClips { get; set; } = new();
    public string? LastAudioPlate { get; private set; }
    public int? LastAudioVehicleInspectionId { get; private set; }
    public DateTime? LastAudioDate { get; private set; }
    public int LastAudioTop { get; private set; }

    public Task<IReadOnlyList<ChatbotVehicleObdNetRow>> GetVehicleObdNetBatchAsync(
        IReadOnlyList<int> vehicleInspectionIds, CancellationToken ct = default)
    {
        var list = vehicleInspectionIds
            .Select(id => new ChatbotVehicleObdNetRow
            {
                VehicleInspectionId = id,
                NetWeightKg = ObdNetByVehicleId.TryGetValue(id, out var n) ? n : 0m
            })
            .ToList();
        return Task.FromResult((IReadOnlyList<ChatbotVehicleObdNetRow>)list);
    }

    public Task<IReadOnlyList<ChatbotVehiclePhoneRow>> GetVehiclePhonesBatchAsync(
        IReadOnlyList<int> vehicleInspectionIds, CancellationToken ct = default)
    {
        var list = vehicleInspectionIds
            .Select(id => new ChatbotVehiclePhoneRow
            {
                VehicleInspectionId = id,
                PhoneNumber = PhoneByVehicleId.TryGetValue(id, out var p) ? p : null
            })
            .ToList();
        return Task.FromResult((IReadOnlyList<ChatbotVehiclePhoneRow>)list);
    }

    public Task<(
        ChatbotVehicleWeightHeaderRow? Header,
        IReadOnlyList<ChatbotObdDeliveryWeightRow> Deliveries,
        IReadOnlyList<ChatbotTroughWeightRow> Troughs,
        IReadOnlyList<ChatbotMultiWeightRow> MultiWeights
    )> GetVehicleWeightsAsync(int vehicleInspectionId, CancellationToken ct = default)
    {
        if (WeightHeader != null && WeightHeader.VehicleInspectionId == vehicleInspectionId)
            return Task.FromResult<(ChatbotVehicleWeightHeaderRow?, IReadOnlyList<ChatbotObdDeliveryWeightRow>, IReadOnlyList<ChatbotTroughWeightRow>, IReadOnlyList<ChatbotMultiWeightRow>)>(
                (WeightHeader, WeightDeliveries, WeightTroughs, WeightMulti));

        if (ObdNetByVehicleId.TryGetValue(vehicleInspectionId, out var net))
        {
            return Task.FromResult<(ChatbotVehicleWeightHeaderRow?, IReadOnlyList<ChatbotObdDeliveryWeightRow>, IReadOnlyList<ChatbotTroughWeightRow>, IReadOnlyList<ChatbotMultiWeightRow>)>((
                new ChatbotVehicleWeightHeaderRow
                {
                    VehicleInspectionId = vehicleInspectionId,
                    NetWeightKg = net
                },
                Array.Empty<ChatbotObdDeliveryWeightRow>(),
                Array.Empty<ChatbotTroughWeightRow>(),
                Array.Empty<ChatbotMultiWeightRow>()));
        }

        return Task.FromResult<(ChatbotVehicleWeightHeaderRow?, IReadOnlyList<ChatbotObdDeliveryWeightRow>, IReadOnlyList<ChatbotTroughWeightRow>, IReadOnlyList<ChatbotMultiWeightRow>)>((
            null,
            Array.Empty<ChatbotObdDeliveryWeightRow>(),
            Array.Empty<ChatbotTroughWeightRow>(),
            Array.Empty<ChatbotMultiWeightRow>()));
    }

    public Task<(
        IReadOnlyList<ChatbotVehicleAudioTripRow> Trips,
        IReadOnlyList<ChatbotVehicleAudioHistoryRow> History,
        IReadOnlyList<ChatbotTroughAudioClipRow> TroughClips
    )> GetVehicleAudioAsync(
        string? plate,
        int? vehicleInspectionId,
        DateTime? date,
        int top,
        CancellationToken ct = default)
    {
        LastAudioPlate = plate;
        LastAudioVehicleInspectionId = vehicleInspectionId;
        LastAudioDate = date;
        LastAudioTop = top;

        IEnumerable<ChatbotVehicleAudioTripRow> trips = AudioTrips;
        if (vehicleInspectionId is > 0)
            trips = trips.Where(t => t.VehicleInspectionId == vehicleInspectionId.Value);
        if (!string.IsNullOrWhiteSpace(plate))
        {
            var n = ChatbotPlateNormalizer.Normalize(plate);
            trips = trips.Where(t => ChatbotPlateNormalizer.Normalize(t.Plate) == n);
        }
        if (date.HasValue)
        {
            var d = date.Value.Date;
            trips = trips.Where(t => t.RegisterDateOnline.HasValue && t.RegisterDateOnline.Value.Date == d);
        }

        IEnumerable<ChatbotVehicleAudioHistoryRow> history = AudioHistory;
        if (!string.IsNullOrWhiteSpace(plate))
        {
            var n = ChatbotPlateNormalizer.Normalize(plate);
            history = history.Where(h => ChatbotPlateNormalizer.Normalize(h.Plate) == n);
        }
        else if (vehicleInspectionId is > 0)
        {
            var tripPlate = AudioTrips.FirstOrDefault(t => t.VehicleInspectionId == vehicleInspectionId)?.Plate;
            if (!string.IsNullOrWhiteSpace(tripPlate))
            {
                var n = ChatbotPlateNormalizer.Normalize(tripPlate);
                history = history.Where(h => ChatbotPlateNormalizer.Normalize(h.Plate) == n);
            }
        }

        return Task.FromResult<(IReadOnlyList<ChatbotVehicleAudioTripRow>, IReadOnlyList<ChatbotVehicleAudioHistoryRow>, IReadOnlyList<ChatbotTroughAudioClipRow>)>((
            trips.Take(top <= 0 ? 20 : top).ToList(),
            history.Take(top <= 0 ? 20 : top).ToList(),
            TroughAudioClips));
    }
}
