using Entities.Models;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;
using Utilities;
using Utilities.Contants;
using WEB.CMS.Common;

namespace WEB.CMS.Controllers.API
{
    /// <summary>
    /// Endpoint nhận file audio từ n8n (sau TTS) — lưu local CMS.
    /// n8n gọi URL trong field link_receiver_audio của message queue.
    /// audio_type: 1 = gọi cân (AudioPath), 2 = gọi máng (AudioPathMang).
    /// </summary>
    [ApiController]
    [AllowAnonymous]
    [Route("api/vehicleaudio")]
    public class VehicleAudioController : ControllerBase
    {
        private readonly IWebHostEnvironment _env;
        private readonly IConfiguration _configuration;

        public VehicleAudioController(
            IWebHostEnvironment env,
            IConfiguration configuration)
        {
            _env = env;
            _configuration = configuration;
        }

        /// <summary>
        /// form-data: booking_id, file, audio_type (1 scale / 2 trough; mặc định 1),
        /// location_type (0/1 Hà Nam, 2 Long An, 3 Bình Định, 4 Bình Dương; mặc định 3).
        /// </summary>
        [HttpPost("upload-audio")]
        public async Task<IActionResult> UploadAudio(
            [FromForm] int booking_id,
            [FromForm] IFormFile file,
            [FromForm] int? audio_type = null)
        {
            if (file == null || file.Length == 0)
                return BadRequest(new { status = 1, msg = "File không hợp lệ." });

            int resolvedType = audio_type is 2 ? VehicleAudioTypes.Trough : VehicleAudioTypes.Scale;
            string typeName = resolvedType == VehicleAudioTypes.Trough ? "trough" : "scale";

            try
            {
                // CMS Bình Dương: mặc định location_type=4. n8n nên gửi kèm location_type=4.
                int locationType = ResolveLocationType(defaultValue: 4);
                var connectionString = BranchConnectionResolver.GetConnectionString(_configuration, locationType);
                await using var db = new EntityDataContext(connectionString);

                var booking = await db.VehicleInspections
                    .AsNoTracking()
                    .Where(x => x.Id == booking_id)
                    .Select(x => new { x.Id, x.VehicleNumber, x.RecordNumber })
                    .FirstOrDefaultAsync();

                if (booking == null)
                {
                    var foundIn = await FindBookingOnOtherLocations(booking_id, locationType);
                    var hint = foundIn.Count == 0
                        ? "Không tìm thấy booking."
                        : $"Booking {booking_id} không có trên {LocationName(locationType)}. Có trên: {string.Join(", ", foundIn)}.";
                    return NotFound(new
                    {
                        status = 1,
                        msg = hint,
                        booking_id,
                        audio_type = resolvedType,
                        audio_type_name = typeName,
                        location_type = locationType,
                        found_in = foundIn
                    });
                }

                var vehicleNumber = new string(
                    (booking.VehicleNumber ?? "unknown")
                    .Where(char.IsLetterOrDigit)
                    .ToArray())
                    .ToLowerInvariant();

                int recordNumber = booking.RecordNumber ?? 1;
                string suffix = resolvedType == VehicleAudioTypes.Trough ? "_mang" : "";
                string customFileName = $"audio{booking_id}_{vehicleNumber}_{recordNumber}{suffix}";

                var webRoot = _env.WebRootPath
                    ?? Path.Combine(_env.ContentRootPath, "wwwroot");
                var publicBase = ResolvePublicBaseUrl();

                string? audioUrl = await UpLoadHelper.SaveAudioLocalAsync(
                    file,
                    webRoot,
                    publicBase,
                    customFileName);

                if (string.IsNullOrEmpty(audioUrl))
                    return StatusCode(500, new { status = 1, msg = "Upload audio thất bại.", audio_type = resolvedType, audio_type_name = typeName });

                if (resolvedType == VehicleAudioTypes.Trough)
                {
                    await db.Database.ExecuteSqlInterpolatedAsync(
                        $"UPDATE dbo.VehicleInspection SET AudioPathMang = {audioUrl} WHERE Id = {booking_id}");
                }
                else
                {
                    await db.Database.ExecuteSqlInterpolatedAsync(
                        $"UPDATE dbo.VehicleInspection SET AudioPath = {audioUrl} WHERE Id = {booking_id}");
                }

                db.VehicleAudios.Add(new VehicleAudio
                {
                    PlateNumber = booking.VehicleNumber ?? vehicleNumber,
                    AudioPath = audioUrl,
                    CreatedAt = DateTime.Now
                });

                await db.SaveChangesAsync();

                return Ok(new
                {
                    status = 0,
                    url = audioUrl,
                    booking_id,
                    audio_type = resolvedType,
                    audio_type_name = typeName,
                    location_type = locationType,
                    location_name = LocationCode(locationType)
                });
            }
            catch (Exception ex)
            {
                _ = Task.Run(() =>
                    LogHelper.InsertLogTelegram(
                        $"UploadAudio ❌ booking={booking_id}, audio_type={resolvedType}, err={ex.Message}")
                );

                return StatusCode(500, new
                {
                    status = 1,
                    msg = "Server error.",
                    detail = ex.Message,
                    audio_type = resolvedType,
                    audio_type_name = typeName
                });
            }
        }

        /// <summary>
        /// Danh sách booking chưa có audio gọi cân — n8n gọi khi chuyển URL sang be.cargillbinhduong.vn.
        /// </summary>
        [HttpGet("GetListNoAudio")]
        public async Task<IActionResult> GetListNoAudio()
        {
            try
            {
                int locationType = ResolveLocationType(defaultValue: 4);
                var connectionString = BranchConnectionResolver.GetConnectionString(_configuration, locationType);
                await using var db = new EntityDataContext(connectionString);

                var now = DateTime.Now;
                var todayCutoff = new DateTime(now.Year, now.Month, now.Day, 17, 55, 0);

                DateTime fromDate, toDate;
                if (now >= todayCutoff)
                {
                    fromDate = todayCutoff.AddDays(-1);
                    toDate = todayCutoff;
                }
                else
                {
                    fromDate = todayCutoff.AddDays(-2);
                    toDate = todayCutoff.AddDays(-1);
                }

                var list = await db.VehicleInspections
                    .AsNoTracking()
                    .Where(v =>
                        string.IsNullOrEmpty(v.AudioPath) &&
                        v.RegisterDateOnline >= fromDate &&
                        v.RegisterDateOnline < toDate)
                    .OrderByDescending(v => v.RegisterDateOnline)
                    .Select(v => new
                    {
                        v.Id,
                        v.RecordNumber,
                        v.CustomerName,
                        v.VehicleNumber,
                        v.RegisterDateOnline,
                        v.DriverName,
                        v.PhoneNumber,
                        v.VehicleStatus,
                        v.CreatedDate,
                        v.UpdatedDate
                    })
                    .ToListAsync();

                return Ok(new
                {
                    status = 0,
                    location_type = locationType,
                    location_name = LocationCode(locationType),
                    from = fromDate.ToString("yyyy-MM-dd HH:mm"),
                    to = toDate.ToString("yyyy-MM-dd HH:mm"),
                    count = list.Count,
                    data = list
                });
            }
            catch (Exception ex)
            {
                return StatusCode(500, new { status = 1, msg = "Lỗi hệ thống: " + ex.Message });
            }
        }

        private static string LocationCode(int locationType) => locationType switch
        {
            2 => "Long_An",
            3 => "Binh_Dinh",
            4 => "Binh_Duong",
            _ => "Ha_Nam"
        };

        private static string LocationName(int locationType) => locationType switch
        {
            2 => "Long An (location_type=2)",
            3 => "Bình Định (location_type=3)",
            4 => "Bình Dương (location_type=4)",
            _ => "Hà Nam (location_type=1)"
        };

        private async Task<List<string>> FindBookingOnOtherLocations(int bookingId, int currentLocationType)
        {
            var found = new List<string>();
            foreach (var loc in new[] { 1, 2, 3, 4 })
            {
                if (loc == currentLocationType) continue;
                try
                {
                    var conn = BranchConnectionResolver.GetConnectionString(_configuration, loc);
                    await using var other = new EntityDataContext(conn);
                    var exists = await other.VehicleInspections.AsNoTracking()
                        .AnyAsync(x => x.Id == bookingId);
                    if (exists) found.Add(LocationName(loc));
                }
                catch { }
            }
            return found;
        }

        /// <summary>
        /// Ưu tiên form/query location_type; không có thì config RegistrationConsumer:LocationType;
        /// CMS Bình Dương mặc định 4.
        /// </summary>
        private int ResolveLocationType(int defaultValue = 4)
        {
            foreach (var key in new[] { "LocationType", "locationType", "location_type" })
            {
                if (Request.HasFormContentType
                    && Request.Form.TryGetValue(key, out var formVal)
                    && int.TryParse(formVal, out var fromForm))
                    return fromForm;

                if (Request.Query.TryGetValue(key, out var queryVal)
                    && int.TryParse(queryVal, out var fromQuery))
                    return fromQuery;
            }

            if (int.TryParse(_configuration["RegistrationConsumer:LocationType"], out var fromConfig))
                return fromConfig;

            return defaultValue;
        }

        private string ResolvePublicBaseUrl()
        {
            var configured = _configuration["RegistrationConsumer:PublicBaseUrl"]
                ?? _configuration["AudioUpload:PublicBaseUrl"];
            if (!string.IsNullOrWhiteSpace(configured))
                return configured.TrimEnd('/');

            var receiver = _configuration["RegistrationConsumer:LinkReceiverAudio"];
            if (!string.IsNullOrWhiteSpace(receiver) && Uri.TryCreate(receiver, UriKind.Absolute, out var uri))
                return uri.GetLeftPart(UriPartial.Authority);

            var request = HttpContext?.Request;
            if (request != null)
                return $"{request.Scheme}://{request.Host}";

            return string.Empty;
        }
    }
}
