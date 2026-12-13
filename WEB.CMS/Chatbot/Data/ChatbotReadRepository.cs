using System.Data;
using DAL.StoreProcedure;
using Entities.ConfigModels;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Options;
using Utilities;
using WEB.CMS.Chatbot.Services;

namespace WEB.CMS.Chatbot.Data
{
    /// <summary>
    /// Gọi SP chatbot qua DbWorker (ADO). Không dùng dynamic SQL.
    /// Isolation: SP dùng WITH (NOLOCK) — xem Database/Chatbot/README.md.
    /// </summary>
    public sealed class ChatbotReadRepository : IChatbotReadRepository
    {
        private readonly DbWorker _db;
        private readonly string _connectionString;

        public ChatbotReadRepository(IOptions<DataBaseConfig> dataBaseConfig)
        {
            _connectionString = dataBaseConfig.Value.SqlServer.ConnectionString;
            _db = new DbWorker(_connectionString);
        }

        public Task<TimeSpan> GetTimeResetAsync(CancellationToken ct = default)
        {
            return Task.Run(() =>
            {
                var dt = _db.GetDataTable(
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

        public Task<ChatbotDriverVehicleRow?> FindDriverVehicleAsync(
            string normalizedPlate,
            string phoneLast4,
            DateTime cutoffToday,
            DateTime businessDate,
            int top,
            CancellationToken ct = default)
        {
            return Task.Run(() =>
            {
                var dt = _db.GetDataTable(ChatbotProcedureNames.DriverMyVehicle, DriverParams(
                    normalizedPlate, phoneLast4, cutoffToday, businessDate, top));
                return FirstOrDefault<ChatbotDriverVehicleRow>(dt);
            }, ct);
        }

        public Task<ChatbotQueuePositionRow?> GetDriverQueuePositionAsync(
            string normalizedPlate,
            string phoneLast4,
            DateTime cutoffToday,
            DateTime businessDate,
            int top,
            CancellationToken ct = default)
        {
            return Task.Run(() =>
            {
                var dt = _db.GetDataTable(ChatbotProcedureNames.DriverQueuePosition, DriverParams(
                    normalizedPlate, phoneLast4, cutoffToday, businessDate, top));
                return FirstOrDefault<ChatbotQueuePositionRow>(dt);
            }, ct);
        }

        public Task<ChatbotCallStatusRow?> GetDriverCallStatusAsync(
            string normalizedPlate,
            string phoneLast4,
            DateTime cutoffToday,
            DateTime businessDate,
            int top,
            CancellationToken ct = default)
        {
            return Task.Run(() =>
            {
                var dt = _db.GetDataTable(ChatbotProcedureNames.DriverCallStatus, DriverParams(
                    normalizedPlate, phoneLast4, cutoffToday, businessDate, top));
                return FirstOrDefault<ChatbotCallStatusRow>(dt);
            }, ct);
        }

        public Task<ChatbotInspectionRow?> GetDriverInspectionAsync(
            string normalizedPlate,
            string phoneLast4,
            DateTime cutoffToday,
            DateTime businessDate,
            int top,
            CancellationToken ct = default)
        {
            return Task.Run(() =>
            {
                var dt = _db.GetDataTable(ChatbotProcedureNames.DriverInspection, DriverParams(
                    normalizedPlate, phoneLast4, cutoffToday, businessDate, top));
                return FirstOrDefault<ChatbotInspectionRow>(dt);
            }, ct);
        }

        public Task<ChatbotRegistrationRulesRow?> GetRegistrationRulesAsync(
            int counterResetOffsetMinutes,
            int samePlateLockMinutes,
            CancellationToken ct = default)
        {
            return Task.Run(() =>
            {
                var dt = _db.GetDataTable(
                    ChatbotProcedureNames.InfoRegistrationRules,
                    new[]
                    {
                        new SqlParameter("@CounterResetOffsetMinutes", counterResetOffsetMinutes),
                        new SqlParameter("@SamePlateLockMinutes", samePlateLockMinutes)
                    });
                return FirstOrDefault<ChatbotRegistrationRulesRow>(dt);
            }, ct);
        }

        public Task<IReadOnlyList<ChatbotTroughBoardRow>> GetTroughsBoardAsync(
            DateTime cutoffToday,
            int top,
            CancellationToken ct = default)
        {
            return Task.Run(() =>
            {
                var dt = _db.GetDataTable(
                    ChatbotProcedureNames.TroughsBoard,
                    new[]
                    {
                        new SqlParameter("@Cutoff", cutoffToday),
                        new SqlParameter("@Top", top)
                    });
                return (IReadOnlyList<ChatbotTroughBoardRow>)(dt?.ToList<ChatbotTroughBoardRow>() ?? new List<ChatbotTroughBoardRow>());
            }, ct);
        }

        public Task<IReadOnlyList<ChatbotWeighingExceptionRow>> GetWeighingExceptionsAsync(
            DateTime businessDate,
            DateTime cutoff,
            int top,
            CancellationToken ct = default)
        {
            return Task.Run(() =>
            {
                var dt = _db.GetDataTable(
                    ChatbotProcedureNames.WeighingExceptions,
                    new[]
                    {
                        new SqlParameter("@BusinessDate", businessDate.Date),
                        new SqlParameter("@Cutoff", cutoff),
                        new SqlParameter("@Top", top)
                    });
                return (IReadOnlyList<ChatbotWeighingExceptionRow>)(dt?.ToList<ChatbotWeighingExceptionRow>() ?? new List<ChatbotWeighingExceptionRow>());
            }, ct);
        }

        public Task<IReadOnlyList<ChatbotInspectionExpiringRow>> GetInspectionsExpiringAsync(
            DateTime cutoffToday,
            int days,
            int top,
            CancellationToken ct = default)
        {
            return Task.Run(() =>
            {
                var dt = _db.GetDataTable(
                    ChatbotProcedureNames.InspectionsExpiring,
                    new[]
                    {
                        new SqlParameter("@Cutoff", cutoffToday),
                        new SqlParameter("@Days", days),
                        new SqlParameter("@Top", top)
                    });
                return (IReadOnlyList<ChatbotInspectionExpiringRow>)(dt?.ToList<ChatbotInspectionExpiringRow>() ?? new List<ChatbotInspectionExpiringRow>());
            }, ct);
        }

        public Task<(ChatbotObdDailySummaryRow Summary, IReadOnlyList<ChatbotObdShipToRow> ByShipTo)> GetObdDailyAsync(
            DateTime businessDate,
            int top,
            CancellationToken ct = default)
        {
            return Task.Run(() =>
            {
                var ds = _db.GetDataSet(
                    ChatbotProcedureNames.ObdDaily,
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
        }

        private static SqlParameter[] DriverParams(
            string normalizedPlate,
            string phoneLast4,
            DateTime cutoffToday,
            DateTime businessDate,
            int top) =>
            new[]
            {
                new SqlParameter("@NormalizedPlate", normalizedPlate),
                new SqlParameter("@PhoneLast4", phoneLast4),
                new SqlParameter("@Cutoff", cutoffToday),
                new SqlParameter("@BusinessDate", businessDate.Date),
                new SqlParameter("@Top", top)
            };

        private static T? FirstOrDefault<T>(DataTable? dt) where T : class, new()
        {
            if (dt == null || dt.Rows.Count == 0) return null;
            return dt.ToList<T>().FirstOrDefault();
        }
    }
}
