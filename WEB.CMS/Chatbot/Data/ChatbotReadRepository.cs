using System.Data;
using Entities.ConfigModels;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Options;
using Utilities;
using WEB.CMS.Chatbot.Models;
using WEB.CMS.Chatbot.Services;

namespace WEB.CMS.Chatbot.Data
{
    /// <summary>
    /// Gọi SP chatbot qua ADO với CommandTimeout. Không dùng dynamic SQL.
    /// Isolation: SP dùng WITH (NOLOCK) — xem Database/Chatbot/README.md.
    /// </summary>
    public sealed class ChatbotReadRepository : IChatbotReadRepository
    {
        private readonly string _connectionString;
        private readonly int _commandTimeoutSeconds;

        public ChatbotReadRepository(
            IOptions<DataBaseConfig> dataBaseConfig,
            IOptions<ChatbotApiOptions> apiOptions)
        {
            _connectionString = dataBaseConfig.Value.SqlServer.ConnectionString;
            var timeout = apiOptions.Value?.Cache?.SqlCommandTimeoutSeconds ?? 2;
            _commandTimeoutSeconds = timeout <= 0 ? 2 : timeout;
        }

        public Task<TimeSpan> GetTimeResetAsync(CancellationToken ct = default)
        {
            return Task.Run(() =>
            {
                var dt = ExecuteTable(
                    ChatbotProcedureNames.InfoRegistrationRules,
                    new[]
                    {
                        new SqlParameter("@CounterResetOffsetMinutes", 5),
                        new SqlParameter("@SamePlateLockMinutes", 15)
                    });
                var row = FirstOrDefault<ChatbotRegistrationRulesRow>(dt);
                if (row?.TimeReset != null && TimeSpan.TryParse(row.TimeReset, out var ts))
                    return ts;
                return ChatbotBusinessDate.DefaultTimeReset;
            }, ct);
        }

        public Task<IReadOnlyList<ChatbotDriverVehicleRow>> FindDriverVehicleAsync(
            string? normalizedPlate, string? phoneLast4, DateTime cutoffToday, DateTime businessDate, int top,
            CancellationToken ct = default) =>
            Task.Run(() => ToList<ChatbotDriverVehicleRow>(
                ExecuteTable(ChatbotProcedureNames.DriverMyVehicle,
                    DriverParams(normalizedPlate, phoneLast4, cutoffToday, businessDate, top))), ct);

        public Task<IReadOnlyList<ChatbotQueuePositionRow>> GetDriverQueuePositionAsync(
            string? normalizedPlate, string? phoneLast4, DateTime cutoffToday, DateTime businessDate, int top,
            CancellationToken ct = default) =>
            Task.Run(() => ToList<ChatbotQueuePositionRow>(
                ExecuteTable(ChatbotProcedureNames.DriverQueuePosition,
                    DriverParams(normalizedPlate, phoneLast4, cutoffToday, businessDate, top))), ct);

        public Task<IReadOnlyList<ChatbotCallStatusRow>> GetDriverCallStatusAsync(
            string? normalizedPlate, string? phoneLast4, DateTime cutoffToday, DateTime businessDate, int top,
            CancellationToken ct = default) =>
            Task.Run(() => ToList<ChatbotCallStatusRow>(
                ExecuteTable(ChatbotProcedureNames.DriverCallStatus,
                    DriverParams(normalizedPlate, phoneLast4, cutoffToday, businessDate, top))), ct);

        public Task<IReadOnlyList<ChatbotInspectionRow>> GetDriverInspectionAsync(
            string? normalizedPlate, string? phoneLast4, DateTime cutoffToday, DateTime businessDate, int top,
            CancellationToken ct = default) =>
            Task.Run(() => ToList<ChatbotInspectionRow>(
                ExecuteTable(ChatbotProcedureNames.DriverInspection,
                    DriverParams(normalizedPlate, phoneLast4, cutoffToday, businessDate, top))), ct);

        public Task<ChatbotRegistrationRulesRow?> GetRegistrationRulesAsync(
            int counterResetOffsetMinutes, int samePlateLockMinutes, CancellationToken ct = default) =>
            Task.Run(() => FirstOrDefault<ChatbotRegistrationRulesRow>(
                ExecuteTable(ChatbotProcedureNames.InfoRegistrationRules,
                    new[]
                    {
                        new SqlParameter("@CounterResetOffsetMinutes", counterResetOffsetMinutes),
                        new SqlParameter("@SamePlateLockMinutes", samePlateLockMinutes)
                    })), ct);

        public Task<IReadOnlyList<ChatbotTroughBoardRow>> GetTroughsBoardAsync(
            DateTime cutoffToday, int top, CancellationToken ct = default) =>
            Task.Run(() =>
            {
                var dt = ExecuteTable(ChatbotProcedureNames.TroughsBoard,
                    new[]
                    {
                        new SqlParameter("@Cutoff", cutoffToday),
                        new SqlParameter("@Top", top)
                    });
                return (IReadOnlyList<ChatbotTroughBoardRow>)(dt?.ToList<ChatbotTroughBoardRow>() ?? new List<ChatbotTroughBoardRow>());
            }, ct);

        public Task<IReadOnlyList<ChatbotWeighingExceptionRow>> GetWeighingExceptionsAsync(
            DateTime businessDate, DateTime cutoff, int top, CancellationToken ct = default) =>
            Task.Run(() =>
            {
                var dt = ExecuteTable(ChatbotProcedureNames.WeighingExceptions,
                    new[]
                    {
                        new SqlParameter("@BusinessDate", businessDate.Date),
                        new SqlParameter("@Cutoff", cutoff),
                        new SqlParameter("@Top", top)
                    });
                return (IReadOnlyList<ChatbotWeighingExceptionRow>)(dt?.ToList<ChatbotWeighingExceptionRow>() ?? new List<ChatbotWeighingExceptionRow>());
            }, ct);

        public Task<IReadOnlyList<ChatbotInspectionExpiringRow>> GetInspectionsExpiringAsync(
            DateTime cutoffToday, int days, int top, CancellationToken ct = default) =>
            Task.Run(() =>
            {
                var dt = ExecuteTable(ChatbotProcedureNames.InspectionsExpiring,
                    new[]
                    {
                        new SqlParameter("@Cutoff", cutoffToday),
                        new SqlParameter("@Days", days),
                        new SqlParameter("@Top", top)
                    });
                return (IReadOnlyList<ChatbotInspectionExpiringRow>)(dt?.ToList<ChatbotInspectionExpiringRow>() ?? new List<ChatbotInspectionExpiringRow>());
            }, ct);

        public Task<(ChatbotObdDailySummaryRow Summary, IReadOnlyList<ChatbotObdShipToRow> ByShipTo)> GetObdDailyAsync(
            DateTime businessDate, int top, CancellationToken ct = default) =>
            Task.Run(() =>
            {
                var ds = ExecuteSet(ChatbotProcedureNames.ObdDaily,
                    new[]
                    {
                        new SqlParameter("@BusinessDate", businessDate.Date),
                        new SqlParameter("@Top", top)
                    });

                var summary = ds?.Tables.Count > 0
                    ? FirstOrDefault<ChatbotObdDailySummaryRow>(ds.Tables[0]) ?? new ChatbotObdDailySummaryRow()
                    : new ChatbotObdDailySummaryRow();

                IReadOnlyList<ChatbotObdShipToRow> byShipTo = ds?.Tables.Count > 1
                    ? ds.Tables[1].ToList<ChatbotObdShipToRow>()
                    : Array.Empty<ChatbotObdShipToRow>();

                return (summary, byShipTo);
            }, ct);

        public Task<IReadOnlyList<ChatbotVehicleObdNetRow>> GetVehicleObdNetBatchAsync(
            IReadOnlyList<int> vehicleInspectionIds,
            CancellationToken ct = default) =>
            Task.Run(() =>
            {
                if (vehicleInspectionIds == null || vehicleInspectionIds.Count == 0)
                    return (IReadOnlyList<ChatbotVehicleObdNetRow>)Array.Empty<ChatbotVehicleObdNetRow>();

                var ids = string.Join(",", vehicleInspectionIds.Where(id => id > 0).Distinct());
                if (string.IsNullOrEmpty(ids))
                    return (IReadOnlyList<ChatbotVehicleObdNetRow>)Array.Empty<ChatbotVehicleObdNetRow>();

                return ToList<ChatbotVehicleObdNetRow>(
                    ExecuteTable(ChatbotProcedureNames.VehicleObdNetBatch,
                        new[] { new SqlParameter("@Ids", ids) }));
            }, ct);

        public Task<IReadOnlyList<ChatbotVehiclePhoneRow>> GetVehiclePhonesBatchAsync(
            IReadOnlyList<int> vehicleInspectionIds,
            CancellationToken ct = default) =>
            Task.Run(() =>
            {
                if (vehicleInspectionIds == null || vehicleInspectionIds.Count == 0)
                    return (IReadOnlyList<ChatbotVehiclePhoneRow>)Array.Empty<ChatbotVehiclePhoneRow>();

                var ids = string.Join(",", vehicleInspectionIds.Where(id => id > 0).Distinct());
                if (string.IsNullOrEmpty(ids))
                    return (IReadOnlyList<ChatbotVehiclePhoneRow>)Array.Empty<ChatbotVehiclePhoneRow>();

                return ToList<ChatbotVehiclePhoneRow>(
                    ExecuteTable(ChatbotProcedureNames.VehiclePhonesBatch,
                        new[] { new SqlParameter("@Ids", ids) }));
            }, ct);

        public Task<(
            ChatbotVehicleWeightHeaderRow? Header,
            IReadOnlyList<ChatbotObdDeliveryWeightRow> Deliveries,
            IReadOnlyList<ChatbotTroughWeightRow> Troughs,
            IReadOnlyList<ChatbotMultiWeightRow> MultiWeights
        )> GetVehicleWeightsAsync(int vehicleInspectionId, CancellationToken ct = default) =>
            Task.Run(() =>
            {
                var ds = ExecuteSet(ChatbotProcedureNames.VehicleWeights,
                    new[] { new SqlParameter("@VehicleInspectionId", vehicleInspectionId) });

                var header = ds?.Tables.Count > 0
                    ? FirstOrDefault<ChatbotVehicleWeightHeaderRow>(ds.Tables[0])
                    : null;
                IReadOnlyList<ChatbotObdDeliveryWeightRow> deliveries = ds?.Tables.Count > 1
                    ? ToList<ChatbotObdDeliveryWeightRow>(ds.Tables[1])
                    : Array.Empty<ChatbotObdDeliveryWeightRow>();
                IReadOnlyList<ChatbotTroughWeightRow> troughs = ds?.Tables.Count > 2
                    ? ToList<ChatbotTroughWeightRow>(ds.Tables[2])
                    : Array.Empty<ChatbotTroughWeightRow>();
                IReadOnlyList<ChatbotMultiWeightRow> multi = ds?.Tables.Count > 3
                    ? ToList<ChatbotMultiWeightRow>(ds.Tables[3])
                    : Array.Empty<ChatbotMultiWeightRow>();

                return (header, deliveries, troughs, multi);
            }, ct);

        public Task<(
            IReadOnlyList<ChatbotVehicleAudioTripRow> Trips,
            IReadOnlyList<ChatbotVehicleAudioHistoryRow> History,
            IReadOnlyList<ChatbotTroughAudioClipRow> TroughClips
        )> GetVehicleAudioAsync(
            string? plate,
            int? vehicleInspectionId,
            DateTime? date,
            int top,
            CancellationToken ct = default) =>
            Task.Run(() =>
            {
                var ds = ExecuteSet(ChatbotProcedureNames.VehicleAudio,
                    new[]
                    {
                        new SqlParameter("@Plate", string.IsNullOrWhiteSpace(plate) ? (object)DBNull.Value : plate),
                        new SqlParameter("@VehicleInspectionId",
                            vehicleInspectionId is > 0 ? vehicleInspectionId.Value : (object)DBNull.Value),
                        new SqlParameter("@Date", date.HasValue ? date.Value.Date : (object)DBNull.Value),
                        new SqlParameter("@Top", top <= 0 ? 20 : top)
                    });

                IReadOnlyList<ChatbotVehicleAudioTripRow> trips = ds?.Tables.Count > 0
                    ? ToList<ChatbotVehicleAudioTripRow>(ds.Tables[0])
                    : Array.Empty<ChatbotVehicleAudioTripRow>();
                IReadOnlyList<ChatbotVehicleAudioHistoryRow> history = ds?.Tables.Count > 1
                    ? ToList<ChatbotVehicleAudioHistoryRow>(ds.Tables[1])
                    : Array.Empty<ChatbotVehicleAudioHistoryRow>();
                IReadOnlyList<ChatbotTroughAudioClipRow> clips = ds?.Tables.Count > 2
                    ? ToList<ChatbotTroughAudioClipRow>(ds.Tables[2])
                    : Array.Empty<ChatbotTroughAudioClipRow>();

                return (trips, history, clips);
            }, ct);

        private DataTable ExecuteTable(string procedureName, SqlParameter[] parameters)
        {
            var dataTable = new DataTable();
            try
            {
                using var connection = new SqlConnection(_connectionString);
                using var command = new SqlCommand(procedureName, connection)
                {
                    CommandType = CommandType.StoredProcedure,
                    CommandTimeout = _commandTimeoutSeconds
                };
                if (parameters != null) command.Parameters.AddRange(parameters);
                using var adapter = new SqlDataAdapter(command);
                connection.Open();
                adapter.Fill(dataTable);
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram($"Chatbot SP {procedureName}: {ex.Message}");
            }
            return dataTable;
        }

        private DataSet ExecuteSet(string procedureName, SqlParameter[] parameters)
        {
            var dataSet = new DataSet();
            try
            {
                using var connection = new SqlConnection(_connectionString);
                using var command = new SqlCommand(procedureName, connection)
                {
                    CommandType = CommandType.StoredProcedure,
                    CommandTimeout = _commandTimeoutSeconds
                };
                if (parameters != null) command.Parameters.AddRange(parameters);
                using var adapter = new SqlDataAdapter(command);
                connection.Open();
                adapter.Fill(dataSet);
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram($"Chatbot SP {procedureName}: {ex.Message}");
            }
            return dataSet;
        }

        private static SqlParameter[] DriverParams(
            string? normalizedPlate, string? phoneLast4, DateTime cutoffToday, DateTime businessDate, int top) =>
            new[]
            {
                new SqlParameter("@NormalizedPlate", string.IsNullOrEmpty(normalizedPlate) ? (object)DBNull.Value : normalizedPlate),
                new SqlParameter("@PhoneLast4", string.IsNullOrEmpty(phoneLast4) ? (object)DBNull.Value : phoneLast4),
                new SqlParameter("@Cutoff", cutoffToday),
                new SqlParameter("@BusinessDate", businessDate.Date),
                new SqlParameter("@Top", top)
            };

        private static T? FirstOrDefault<T>(DataTable? dt) where T : class, new()
        {
            if (dt == null || dt.Rows.Count == 0) return null;
            return dt.ToList<T>().FirstOrDefault();
        }

        private static IReadOnlyList<T> ToList<T>(DataTable? dt) where T : class, new()
        {
            if (dt == null || dt.Rows.Count == 0) return Array.Empty<T>();
            return dt.ToList<T>();
        }
    }
}
