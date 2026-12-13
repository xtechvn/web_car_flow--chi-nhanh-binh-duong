using Entities.ViewModels.Car;
using Microsoft.Data.SqlClient;
using Repositories.IRepositories;
using System.Security.Claims;
using System.Text;
using Utilities;
using Utilities.Contants;

namespace WEB.CMS.Services
{
    public class PlateAudioActor
    {
        public int? UserId { get; set; }
        public string UserName { get; set; }
        public string UserDisplayName { get; set; }
        public string ClientIp { get; set; }
        public string UserAgent { get; set; }
    }

    public class PlateAudioEnsureResult
    {
        public bool Ok { get; set; }
        public bool ScaleOk { get; set; }
        public bool TroughOk { get; set; }
        public bool ScaleMismatch { get; set; }
        public bool TroughMismatch { get; set; }
        public bool RegeneratingScale { get; set; }
        public bool RegeneratingTrough { get; set; }
        public string Plate { get; set; }
        public string AudioPath { get; set; }
        public string AudioPathMang { get; set; }
        public string PreviousAudioPath { get; set; }
        public string PreviousAudioPathMang { get; set; }
        public string Message { get; set; }
    }

    /// <summary>
    /// Hàng rào biển số ↔ file TTS: validate reuse, clear + gen lại khi lệch, audit log.
    /// </summary>
    public class PlateAudioGuardService
    {
        public const string SourceUpdateName = "UpdateName";
        public const string SourceRecheckScale = "RecheckScalePlay";
        public const string SourceRecheckTrough = "RecheckTroughPlay";
        public const string SourceRegenerateScale = "RegenerateScaleAudio";
        public const string SourceRegenerateTrough = "RegenerateTroughAudio";
        public const string SourceReuseRejected = "ReuseRejectedMismatch";

        private readonly IConfiguration _configuration;
        private readonly IVehicleInspectionRepository _vehicleInspectionRepository;
        private readonly WorkQueueClient _workQueueClient;
        private readonly string _connectionString;

        public PlateAudioGuardService(
            IConfiguration configuration,
            IVehicleInspectionRepository vehicleInspectionRepository)
        {
            _configuration = configuration;
            _vehicleInspectionRepository = vehicleInspectionRepository;
            _workQueueClient = new WorkQueueClient(configuration);
            _connectionString = configuration["DataBaseConfig:SqlServer:ConnectionString"] ?? "";
        }

        public static string NormalizePlate(string plate)
        {
            if (string.IsNullOrWhiteSpace(plate)) return string.Empty;
            var sb = new StringBuilder(plate.Length);
            foreach (var ch in plate)
            {
                if (char.IsLetterOrDigit(ch)) sb.Append(char.ToUpperInvariant(ch));
            }
            return sb.ToString();
        }

        /// <summary>URL/tên file TTS phải chứa biển chuẩn hóa (vd. audio8071_70h06082_6.mp3).</summary>
        public static bool AudioUrlMatchesPlate(string audioUrl, string plate)
        {
            var norm = NormalizePlate(plate);
            if (string.IsNullOrEmpty(norm)) return false;
            if (string.IsNullOrWhiteSpace(audioUrl)) return false;

            string fileName;
            try
            {
                var path = audioUrl.Split('?', '#')[0];
                fileName = Path.GetFileName(path) ?? path;
            }
            catch
            {
                fileName = audioUrl;
            }

            return fileName.IndexOf(norm, StringComparison.OrdinalIgnoreCase) >= 0;
        }

        public static bool IsUsableAudio(string audioUrl, string plate)
            => !string.IsNullOrWhiteSpace(audioUrl) && AudioUrlMatchesPlate(audioUrl, plate);

        /// <summary>Lọc URL reuse — không khớp biển thì bỏ (tránh lan truyền audio sai).</summary>
        public async Task<(string AudioPath, string AudioPathMang)> FilterReuseAsync(
            string plate,
            string audioPath,
            string audioPathMang,
            PlateAudioActor actor = null)
        {
            var scale = IsUsableAudio(audioPath, plate) ? audioPath : null;
            var trough = IsUsableAudio(audioPathMang, plate) ? audioPathMang : null;

            if ((!string.IsNullOrWhiteSpace(audioPath) && scale == null)
                || (!string.IsNullOrWhiteSpace(audioPathMang) && trough == null))
            {
                await WriteLogAsync(new PlateChangeLogRow
                {
                    VehicleInspectionId = 0,
                    OldPlate = plate,
                    NewPlate = plate,
                    Source = SourceReuseRejected,
                    OldAudioPath = audioPath,
                    OldAudioPathMang = audioPathMang,
                    ScaleMismatch = !string.IsNullOrWhiteSpace(audioPath) && scale == null,
                    TroughMismatch = !string.IsNullOrWhiteSpace(audioPathMang) && trough == null,
                    Note = "Từ chối reuse audio vì URL không chứa biển hiện tại",
                    Actor = actor
                });
            }

            return (scale, trough);
        }

        public async Task<PlateAudioEnsureResult> EnsureForPlayAsync(
            int vehicleInspectionId,
            bool checkScale,
            bool checkTrough,
            string source,
            PlateAudioActor actor)
        {
            var result = new PlateAudioEnsureResult { Ok = false };
            if (vehicleInspectionId <= 0)
            {
                result.Message = "Id không hợp lệ";
                return result;
            }

            var detail = await _vehicleInspectionRepository.GetDetailtVehicleInspection(vehicleInspectionId);
            if (detail == null)
            {
                result.Message = "Không tìm thấy xe";
                return result;
            }

            var plate = (detail.VehicleNumber ?? "").Trim();
            result.Plate = plate;
            result.PreviousAudioPath = detail.AudioPath;
            result.PreviousAudioPathMang = detail.AudioPathMang;
            result.AudioPath = detail.AudioPath;
            result.AudioPathMang = detail.AudioPathMang;

            if (string.IsNullOrEmpty(plate))
            {
                result.Message = "Thiếu biển số xe";
                return result;
            }

            bool scaleMismatch = checkScale && !string.IsNullOrWhiteSpace(detail.AudioPath)
                && !AudioUrlMatchesPlate(detail.AudioPath, plate);
            bool troughMismatch = checkTrough && !string.IsNullOrWhiteSpace(detail.AudioPathMang)
                && !AudioUrlMatchesPlate(detail.AudioPathMang, plate);
            bool needScale = checkScale && (string.IsNullOrWhiteSpace(detail.AudioPath) || scaleMismatch);
            bool needTrough = checkTrough && (string.IsNullOrWhiteSpace(detail.AudioPathMang) || troughMismatch);

            result.ScaleMismatch = scaleMismatch;
            result.TroughMismatch = troughMismatch;
            result.ScaleOk = checkScale && !needScale;
            result.TroughOk = checkTrough && !needTrough;

            if (!needScale && !needTrough)
            {
                result.Ok = true;
                result.Message = "Audio khớp biển số";
                return result;
            }

            bool clearedScale = false, clearedTrough = false;
            if (needScale)
            {
                await ClearAudioPathAsync(vehicleInspectionId);
                clearedScale = true;
                result.AudioPath = null;
                result.RegeneratingScale = true;
            }
            if (needTrough)
            {
                await ClearAudioPathMangAsync(vehicleInspectionId);
                clearedTrough = true;
                result.AudioPathMang = null;
                result.RegeneratingTrough = true;
            }

            bool? queueScaleOk = null, queueTroughOk = null;
            var queued = await QueueRegenAsync(vehicleInspectionId, plate, needScale, needTrough);
            if (needScale) queueScaleOk = queued;
            if (needTrough) queueTroughOk = queued;

            await WriteLogAsync(new PlateChangeLogRow
            {
                VehicleInspectionId = vehicleInspectionId,
                OldPlate = plate,
                NewPlate = plate,
                Source = source ?? SourceRecheckScale,
                OldAudioPath = result.PreviousAudioPath,
                OldAudioPathMang = result.PreviousAudioPathMang,
                ScaleMismatch = scaleMismatch,
                TroughMismatch = troughMismatch,
                ClearedScale = clearedScale,
                ClearedTrough = clearedTrough,
                QueueScaleOk = queueScaleOk,
                QueueTroughOk = queueTroughOk,
                Note = BuildMismatchNote(scaleMismatch, troughMismatch, needScale, needTrough, queued),
                Actor = actor
            });

            result.Ok = false;
            result.Message = queued
                ? "Phát hiện audio không khớp biển — đã clear và gửi gen lại. Vui lòng chờ vài giây rồi gọi loa lại."
                : "Phát hiện audio không khớp biển — đã clear nhưng chưa đẩy được queue TTS. Thử gen lại thủ công.";
            return result;
        }

        public async Task<PlateAudioEnsureResult> OnPlateChangedAsync(
            int vehicleInspectionId,
            string oldPlate,
            string newPlate,
            string oldAudioPath,
            string oldAudioPathMang,
            PlateAudioActor actor)
        {
            var result = new PlateAudioEnsureResult
            {
                Plate = newPlate,
                PreviousAudioPath = oldAudioPath,
                PreviousAudioPathMang = oldAudioPathMang,
                RegeneratingScale = true,
                RegeneratingTrough = true
            };

            await ClearAudioPathAsync(vehicleInspectionId);
            await ClearAudioPathMangAsync(vehicleInspectionId);

            var queued = await QueueRegenAsync(vehicleInspectionId, newPlate, needScale: true, needTrough: true);
            result.Ok = queued;
            result.Message = queued
                ? "Cập nhật thành công — đang gen lại audio gọi cân + gọi máng"
                : "Cập nhật thành công — chưa đẩy được queue audio, thử gen lại sau";

            await WriteLogAsync(new PlateChangeLogRow
            {
                VehicleInspectionId = vehicleInspectionId,
                OldPlate = oldPlate,
                NewPlate = newPlate,
                Source = SourceUpdateName,
                OldAudioPath = oldAudioPath,
                OldAudioPathMang = oldAudioPathMang,
                ScaleMismatch = true,
                TroughMismatch = true,
                ClearedScale = true,
                ClearedTrough = true,
                QueueScaleOk = queued,
                QueueTroughOk = queued,
                Note = $"Đổi biển số: '{oldPlate}' → '{newPlate}'",
                Actor = actor
            });

            return result;
        }

        public async Task LogManualRegenAsync(
            int vehicleInspectionId,
            string plate,
            string source,
            string oldAudioPath,
            string oldAudioPathMang,
            bool clearedScale,
            bool clearedTrough,
            bool queueOk,
            PlateAudioActor actor)
        {
            await WriteLogAsync(new PlateChangeLogRow
            {
                VehicleInspectionId = vehicleInspectionId,
                OldPlate = plate,
                NewPlate = plate,
                Source = source,
                OldAudioPath = oldAudioPath,
                OldAudioPathMang = oldAudioPathMang,
                ClearedScale = clearedScale,
                ClearedTrough = clearedTrough,
                QueueScaleOk = clearedScale ? queueOk : (bool?)null,
                QueueTroughOk = clearedTrough ? queueOk : (bool?)null,
                Note = "Gen lại audio thủ công",
                Actor = actor
            });
        }

        public static PlateAudioActor FromHttp(HttpContext http)
        {
            if (http?.User == null) return new PlateAudioActor();
            int? userId = null;
            var idClaim = http.User.FindFirst(ClaimTypes.NameIdentifier)?.Value;
            if (int.TryParse(idClaim, out var uid)) userId = uid;

            return new PlateAudioActor
            {
                UserId = userId,
                UserName = http.User.FindFirst(ClaimTypes.Name)?.Value
                           ?? http.User.Identity?.Name,
                UserDisplayName = http.User.FindFirst(ClaimTypes.GivenName)?.Value
                                  ?? http.User.FindFirst("FullName")?.Value
                                  ?? http.User.FindFirst(ClaimTypes.Name)?.Value,
                ClientIp = http.Connection?.RemoteIpAddress?.ToString(),
                UserAgent = http.Request?.Headers["User-Agent"].ToString()
            };
        }

        private async Task<bool> QueueRegenAsync(int id, string plate, bool needScale, bool needTrough)
        {
            if (!needScale && !needTrough) return true;
            try
            {
                // n8n TTS luôn cần text_voice (kể cả khi chỉ gen máng) — null → workflow bỏ message
                var request = new RegistrationRecord
                {
                    Id = id,
                    Bookingid = id,
                    PlateNumber = plate,
                    location_type = 4,
                    text_voice = "Mời biển số xe " + plate + " vào cân",
                    audio_more = needTrough
                        ? new List<AudioMoreItem>
                        {
                            new AudioMoreItem
                            {
                                text_voice_mode = "Xin mời xe biển số " + plate + " di chuyển vào máng",
                                audio_type = VehicleAudioTypes.Trough
                            }
                        }
                        : null
                };

                var ok = _workQueueClient.SyncQueue(request);
                if (!ok) ok = _workQueueClient.SyncQueue(request);
                LogHelper.InsertLogTelegram(
                    $"PlateAudioGuard - QueueRegen {(ok ? "OK" : "FAIL")}: {plate} id={id} needScale={needScale} needTrough={needTrough} queue={_configuration["Queue:QueueSyncES"]}");
                return ok;
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("PlateAudioGuard - QueueRegen: " + plate + " - " + ex.Message);
                return false;
            }
        }

        private async Task ClearAudioPathAsync(int id)
        {
            if (string.IsNullOrWhiteSpace(_connectionString) || id <= 0) return;
            await using var conn = new SqlConnection(_connectionString);
            await conn.OpenAsync();
            await using var cmd = new SqlCommand(
                "UPDATE dbo.VehicleInspection SET AudioPath = NULL WHERE Id = @Id", conn);
            cmd.Parameters.AddWithValue("@Id", id);
            await cmd.ExecuteNonQueryAsync();
        }

        private async Task ClearAudioPathMangAsync(int id)
        {
            if (string.IsNullOrWhiteSpace(_connectionString) || id <= 0) return;
            await using var conn = new SqlConnection(_connectionString);
            await conn.OpenAsync();
            await using var cmd = new SqlCommand(
                "UPDATE dbo.VehicleInspection SET AudioPathMang = NULL WHERE Id = @Id", conn);
            cmd.Parameters.AddWithValue("@Id", id);
            await cmd.ExecuteNonQueryAsync();
        }

        private static string BuildMismatchNote(bool scaleMis, bool troughMis, bool needScale, bool needTrough, bool queued)
        {
            var parts = new List<string>();
            if (scaleMis) parts.Add("AudioPath lệch biển");
            if (troughMis) parts.Add("AudioPathMang lệch biển");
            if (needScale && !scaleMis) parts.Add("thiếu AudioPath");
            if (needTrough && !troughMis) parts.Add("thiếu AudioPathMang");
            parts.Add(queued ? "đã queue gen lại" : "queue FAIL");
            return string.Join("; ", parts);
        }

        private sealed class PlateChangeLogRow
        {
            public int VehicleInspectionId { get; set; }
            public string OldPlate { get; set; }
            public string NewPlate { get; set; }
            public string Source { get; set; }
            public string OldAudioPath { get; set; }
            public string OldAudioPathMang { get; set; }
            public bool ScaleMismatch { get; set; }
            public bool TroughMismatch { get; set; }
            public bool ClearedScale { get; set; }
            public bool ClearedTrough { get; set; }
            public bool? QueueScaleOk { get; set; }
            public bool? QueueTroughOk { get; set; }
            public string Note { get; set; }
            public PlateAudioActor Actor { get; set; }
        }

        private async Task WriteLogAsync(PlateChangeLogRow row)
        {
            try
            {
                var actor = row.Actor ?? new PlateAudioActor();
                var telegram =
                    $"AUDIO/BIỂN — {row.Source}\n" +
                    $"Phiếu Id: {row.VehicleInspectionId}\n" +
                    $"Biển: '{row.OldPlate}' → '{row.NewPlate}'\n" +
                    $"UserId: {actor.UserId?.ToString() ?? "-"}\n" +
                    $"User: {actor.UserDisplayName ?? actor.UserName ?? "-"}\n" +
                    $"IP: {actor.ClientIp ?? "-"}\n" +
                    $"ScaleMismatch: {row.ScaleMismatch}, TroughMismatch: {row.TroughMismatch}\n" +
                    $"ClearedScale: {row.ClearedScale}, ClearedTrough: {row.ClearedTrough}\n" +
                    $"QueueScale: {FmtBool(row.QueueScaleOk)}, QueueTrough: {FmtBool(row.QueueTroughOk)}\n" +
                    $"OldAudioPath: {TrimUrl(row.OldAudioPath)}\n" +
                    $"OldAudioPathMang: {TrimUrl(row.OldAudioPathMang)}\n" +
                    $"Note: {row.Note}";
                _ = Task.Run(() => LogHelper.InsertLogTelegram(telegram));

                if (string.IsNullOrWhiteSpace(_connectionString)) return;

                await using var conn = new SqlConnection(_connectionString);
                await conn.OpenAsync();
                await using var cmd = new SqlCommand(@"
INSERT INTO dbo.VehiclePlateChangeLog
(VehicleInspectionId, OldPlate, NewPlate, ChangedAt, UserId, UserName, UserDisplayName, Source,
 OldAudioPath, OldAudioPathMang, ScaleMismatch, TroughMismatch, ClearedScale, ClearedTrough,
 QueueScaleOk, QueueTroughOk, ClientIp, UserAgent, Note)
VALUES
(@VehicleInspectionId, @OldPlate, @NewPlate, SYSUTCDATETIME(), @UserId, @UserName, @UserDisplayName, @Source,
 @OldAudioPath, @OldAudioPathMang, @ScaleMismatch, @TroughMismatch, @ClearedScale, @ClearedTrough,
 @QueueScaleOk, @QueueTroughOk, @ClientIp, @UserAgent, @Note);", conn);

                cmd.Parameters.AddWithValue("@VehicleInspectionId", row.VehicleInspectionId);
                cmd.Parameters.AddWithValue("@OldPlate", (object?)row.OldPlate ?? DBNull.Value);
                cmd.Parameters.AddWithValue("@NewPlate", (object?)row.NewPlate ?? DBNull.Value);
                cmd.Parameters.AddWithValue("@UserId", (object?)actor.UserId ?? DBNull.Value);
                cmd.Parameters.AddWithValue("@UserName", (object?)Truncate(actor.UserName, 200) ?? DBNull.Value);
                cmd.Parameters.AddWithValue("@UserDisplayName", (object?)Truncate(actor.UserDisplayName, 200) ?? DBNull.Value);
                cmd.Parameters.AddWithValue("@Source", row.Source ?? "");
                cmd.Parameters.AddWithValue("@OldAudioPath", (object?)Truncate(row.OldAudioPath, 500) ?? DBNull.Value);
                cmd.Parameters.AddWithValue("@OldAudioPathMang", (object?)Truncate(row.OldAudioPathMang, 500) ?? DBNull.Value);
                cmd.Parameters.AddWithValue("@ScaleMismatch", row.ScaleMismatch);
                cmd.Parameters.AddWithValue("@TroughMismatch", row.TroughMismatch);
                cmd.Parameters.AddWithValue("@ClearedScale", row.ClearedScale);
                cmd.Parameters.AddWithValue("@ClearedTrough", row.ClearedTrough);
                cmd.Parameters.AddWithValue("@QueueScaleOk", (object?)row.QueueScaleOk ?? DBNull.Value);
                cmd.Parameters.AddWithValue("@QueueTroughOk", (object?)row.QueueTroughOk ?? DBNull.Value);
                cmd.Parameters.AddWithValue("@ClientIp", (object?)Truncate(actor.ClientIp, 64) ?? DBNull.Value);
                cmd.Parameters.AddWithValue("@UserAgent", (object?)Truncate(actor.UserAgent, 500) ?? DBNull.Value);
                cmd.Parameters.AddWithValue("@Note", (object?)Truncate(row.Note, 1000) ?? DBNull.Value);
                await cmd.ExecuteNonQueryAsync();
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("PlateAudioGuard - WriteLog: " + ex.Message);
            }
        }

        private static string FmtBool(bool? v) => v == null ? "-" : (v.Value ? "OK" : "FAIL");
        private static string TrimUrl(string u) => string.IsNullOrEmpty(u) ? "-" : (u.Length <= 120 ? u : u.Substring(0, 117) + "...");
        private static string Truncate(string s, int max)
        {
            if (string.IsNullOrEmpty(s)) return s;
            return s.Length <= max ? s : s.Substring(0, max);
        }
    }
}
