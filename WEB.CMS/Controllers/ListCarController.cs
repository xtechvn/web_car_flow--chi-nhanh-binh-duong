using Entities.Models;
using Entities.ViewModels.Car;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Configuration;

using Repositories.IRepositories;
using Repositories.Repositories;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Utilities;
using Utilities.Contants;
using WEB.CMS.Customize;
using WEB.CMS.Services;

namespace WEB.CMS.Controllers
{
    [CustomAuthorize]
    public class ListCarController : Controller
    {
        private readonly IVehicleInspectionRepository _vehicleInspectionRepository;
        private readonly IAllCodeRepository _allCodeRepository;
        private readonly IConfiguration _configuration;
        private readonly WorkQueueClient _workQueueClient;
        private readonly PlateAudioGuardService _plateAudioGuard;

        public ListCarController(
            IVehicleInspectionRepository vehicleInspectionRepository,
            IAllCodeRepository allCodeRepository,
            IConfiguration configuration,
            PlateAudioGuardService plateAudioGuard)
        {
            _vehicleInspectionRepository = vehicleInspectionRepository;
            _allCodeRepository = allCodeRepository;
            _configuration = configuration;
            _workQueueClient = new WorkQueueClient(configuration);
            _plateAudioGuard = plateAudioGuard;
        }
        public async Task<IActionResult> CarCallList()
        {
            try
            {
                // Bug 22: map URL audio cố định "số 1"…"số 8" cho loa gọi máng
                var troughAudio = await _allCodeRepository.GetListSortByName(AllCodeType.TROUGH_AUDIO);
                ViewBag.TroughAudioMap = (troughAudio ?? new List<AllCode>())
                    .Where(x => !string.IsNullOrWhiteSpace(x.Description))
                    .GroupBy(x => x.CodeValue.ToString())
                    .ToDictionary(g => g.Key, g => g.First().Description.Trim());
                return View();
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("CartoFactory - CarController: " + ex);
            }
            return View();
        }

        /// <summary>
        /// Board theo dõi xe Đã gọi theo nhóm máng (1-2 / 3-4 / 5-6) — trang riêng, chỉ đọc.
        /// </summary>
        public IActionResult TroughGroupBoard()
        {
            try
            {
                return View();
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("TroughGroupBoard - ListCarController: " + ex);
            }
            return View();
        }

        /// <summary>JSON: xe VehicleTroughStatus = Đã gọi (1) cho board nhóm máng.</summary>
        [HttpPost]
        public async Task<IActionResult> GetTroughGroupBoardData(string vehicleNumber = null)
        {
            try
            {
                var search = new CartoFactorySearchModel
                {
                    VehicleNumber = string.IsNullOrWhiteSpace(vehicleNumber) ? null : vehicleNumber.Trim(),
                    PhoneNumber = string.IsNullOrWhiteSpace(vehicleNumber) ? null : vehicleNumber.Trim(),
                    VehicleStatus = "0",
                    VehicleWeighingType = "0",
                    VehicleTroughStatus = ((int)VehicleTroughStatus.Da_goi).ToString(),
                    LoadingStatus = 0,
                    VehicleWeighedstatus = 0,
                    type = 0
                };
                var data = await _vehicleInspectionRepository.GetListVehicleCarCallList(search)
                    ?? new List<CartoFactoryModel>();
                // Chỉ giữ máng 1–6 (board nhóm); bỏ hàng xá / chưa chọn
                var rows = data
                    .Where(x => x.TroughType.HasValue && x.TroughType.Value >= 1 && x.TroughType.Value <= 6)
                    .OrderBy(x => x.TroughType)
                    .ThenBy(x => x.LoadingOrder ?? x.RecordNumber ?? 0)
                    .Select(x => new
                    {
                        id = x.Id,
                        stt = x.DisplayStt,
                        vehicleNumber = x.VehicleNumber,
                        driverName = x.DriverName,
                        phoneNumber = x.PhoneNumber,
                        customerName = x.FirstObdShipToName,
                        loadTypeName = x.LoadTypeName,
                        loadType = x.LoadType,
                        goodsTypeName = x.GoodsTypeName,
                        goodsType = x.GoodsType,
                        troughType = x.TroughType,
                        note = x.Note,
                        vehicleTroughStatus = x.VehicleTroughStatus,
                        vehicleTroughStatusName = x.VehicleTroughStatusName,
                        obdList = (x.ObdList ?? new List<VehicleInspectionObdModel>())
                            .Select(o => new { delivery = o.Delivery, shipToPartyName = o.ShipToPartyName, shipToParty = o.ShipToParty })
                            .ToList()
                    })
                    .ToList();
                return Ok(new { status = (int)ResponseType.SUCCESS, data = rows });
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("GetTroughGroupBoardData - ListCarController: " + ex);
                return Ok(new { status = (int)ResponseType.ERROR, msg = "Không tải được danh sách", data = Array.Empty<object>() });
            }
        }
        public IActionResult ListVehicles()
        {
            try
            {
                return View();
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("CartoFactory - CarController: " + ex);
            }
            return View();
        }
        public async Task<IActionResult> ListCarCallView(CartoFactorySearchModel SearchModel)
        {
            try
            {
                ViewBag.type = SearchModel.type;
                var AllCode = await _allCodeRepository.GetListSortByName(AllCodeType.VEHICLETROUGH_STATUS);
                ViewBag.AllCode = AllCode;
                var AllCode2 = await _allCodeRepository.GetListSortByName(AllCodeType.TROUGH_TYPE);
                ViewBag.AllCode2 = AllCode2;
                var data = await _vehicleInspectionRepository.GetListVehicleCarCallList(SearchModel);

                // Lịch sử máng đã ngắt/hoàn thành; máng đang chọn lấy từ item.TroughType (view render row current).
                if (data != null && data.Count > 0)
                {
                    foreach (var item in data)
                    {
                        // TroughType=0 không hợp lệ (dropdown 1–9) → coi như chưa chọn
                        if (item.TroughType.HasValue && (item.TroughType.Value < 1 || item.TroughType.Value > 9))
                            item.TroughType = null;
                        item.ListTroughWeight = await _vehicleInspectionRepository.GetListTroughWeightByVehicleInspectionId(item.Id)
                            ?? new List<TroughWeight>();
                    }
                }
                // Dropdown máng: loại CodeValue 0 nếu AllCode có nhầm
                if (AllCode2 != null)
                {
                    AllCode2 = AllCode2.Where(x => x.CodeValue >= 1 && x.CodeValue <= 9).ToList();
                    ViewBag.AllCode2 = AllCode2;
                }

                return PartialView(data);
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("ListCartoFactory - CarController: " + ex);
            }
            return PartialView();
        }
        public async Task<IActionResult> ListVehiclesisLoading(CartoFactorySearchModel SearchModel)
        {
            try
            {
                ViewBag.type = SearchModel.type;
                var AllCode = await _allCodeRepository.GetListSortByName(AllCodeType.VEHICLEWEIGHINGSTATUS);
                ViewBag.AllCode = AllCode;
                var diffCodes = await _allCodeRepository.GetListSortByName(AllCodeType.DIFF_CLASSIFY);
                ViewBag.DiffClassifyCodes = diffCodes == null
                    ? new List<AllCode>()
                    : diffCodes.OrderBy(x => x.OrderNo).ToList();
                var data = await _vehicleInspectionRepository.GetListVehicleListVehicles(SearchModel);
                if (data != null && data.Count > 0)
                {
                    foreach (var item in data)
                    {
                        item.ListTroughWeight = await _vehicleInspectionRepository.GetListTroughWeightByVehicleInspectionId(item.Id);
                       
                    }
                }
                return PartialView(data);
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("ListProcessingIsLoading - CarController: " + ex);
            }
            return PartialView();
        }

        /// <summary>
        /// Bug 22: đẩy lại queue TTS gọi máng (audio_type=2). Xóa AudioPathMang cũ để poll biết khi file mới về.
        /// </summary>
        [HttpPost]
        public async Task<IActionResult> RegenerateTroughAudio(int id)
        {
            try
            {
                if (id <= 0)
                    return Ok(new { status = (int)ResponseType.FAILED, msg = "Id không hợp lệ" });

                var detail = await _vehicleInspectionRepository.GetDetailtVehicleInspection(id);
                if (detail == null)
                    return Ok(new { status = (int)ResponseType.FAILED, msg = "Không tìm thấy xe" });

                var plate = (detail.VehicleNumber ?? "").Trim();
                if (string.IsNullOrEmpty(plate))
                    return Ok(new { status = (int)ResponseType.FAILED, msg = "Thiếu biển số xe" });

                var previousUrl = detail.AudioPathMang ?? "";
                var previousScale = detail.AudioPath ?? "";
                Console.WriteLine($"[RegenerateTroughAudio] id={id} plate={plate} clear mang…");
                await ClearAudioPathMangAsync(id);
                Console.WriteLine($"[RegenerateTroughAudio] id={id} cleared, SyncQueue…");

                // n8n cần text_voice (không null) để nhận job; audio_more = TTS máng
                var request = new RegistrationRecord
                {
                    Id = id,
                    Bookingid = id,
                    PlateNumber = plate,
                    text_voice = "Mời biển số xe " + plate + " vào cân",
                    location_type = 4,
                    audio_more = new List<AudioMoreItem>
                    {
                        new AudioMoreItem
                        {
                            text_voice_mode = "Xin mời xe biển số " + plate + " di chuyển vào máng",
                            audio_type = VehicleAudioTypes.Trough
                        }
                    }
                };

                var ok = _workQueueClient.SyncQueue(request);
                if (!ok) ok = _workQueueClient.SyncQueue(request);
                Console.WriteLine($"[RegenerateTroughAudio] id={id} SyncQueue ok={ok}");
                if (!ok)
                    return Ok(new { status = (int)ResponseType.FAILED, msg = "Không đẩy được queue audio, thử lại" });

                // Log audit không chặn response (SQL/Telegram chậm → FE/n8n tưởng fail)
                var actor = PlateAudioGuardService.FromHttp(HttpContext);
                _ = Task.Run(async () =>
                {
                    try
                    {
                        await _plateAudioGuard.LogManualRegenAsync(
                            id, plate, PlateAudioGuardService.SourceRegenerateTrough,
                            previousScale, previousUrl, clearedScale: false, clearedTrough: true, queueOk: true,
                            actor);
                    }
                    catch (Exception logEx)
                    {
                        Console.WriteLine($"[RegenerateTroughAudio] audit log err: {logEx.Message}");
                    }
                });

                return Ok(new
                {
                    status = (int)ResponseType.SUCCESS,
                    msg = "Đã gửi gen lại audio máng",
                    id,
                    previousUrl
                });
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[RegenerateTroughAudio] EX: {ex.Message}");
                _ = Task.Run(() => LogHelper.InsertLogTelegram("RegenerateTroughAudio - ListCarController: " + ex.Message));
                return Ok(new { status = (int)ResponseType.ERROR, msg = "Lỗi hệ thống" });
            }
        }

        /// <summary>
        /// Poll sau RegenerateTroughAudio / EnsurePlateAudio.
        /// Đã CLEAR AudioPathMang=NULL trước khi gen → ready khi có URL bất kỳ.
        /// Không so sánh khác previousUrl: TTS dùng tên file cố định (audio{id}_{biển}_{stt}_mang)
        /// nên URL ghi đè thường trùng path cũ → so sánh prev khiến spinner treo mãi.
        /// </summary>
        [HttpGet]
        public async Task<IActionResult> GetAudioMangStatus(int id, string previousUrl = null)
        {
            try
            {
                if (id <= 0)
                    return Ok(new { status = (int)ResponseType.FAILED, ready = false });

                var detail = await _vehicleInspectionRepository.GetDetailtVehicleInspection(id);
                if (detail == null)
                    return Ok(new { status = (int)ResponseType.FAILED, ready = false });

                var url = (detail.AudioPathMang ?? "").Trim();
                var ready = !string.IsNullOrEmpty(url);

                return Ok(new
                {
                    status = (int)ResponseType.SUCCESS,
                    ready,
                    audioPathMang = url,
                    plate = detail.VehicleNumber
                });
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("GetAudioMangStatus - ListCarController: " + ex.Message);
                return Ok(new { status = (int)ResponseType.ERROR, ready = false });
            }
        }

        private async Task ClearAudioPathMangAsync(int id)
        {
            var connStr = _configuration["DataBaseConfig:SqlServer:ConnectionString"];
            if (string.IsNullOrWhiteSpace(connStr)) return;
            var csb = new SqlConnectionStringBuilder(connStr) { ConnectTimeout = 8 };
            await using var conn = new SqlConnection(csb.ConnectionString);
            await conn.OpenAsync();
            await using var cmd = new SqlCommand(
                "UPDATE dbo.VehicleInspection SET AudioPathMang = NULL WHERE Id = @Id", conn);
            cmd.CommandTimeout = 8;
            cmd.Parameters.AddWithValue("@Id", id);
            await cmd.ExecuteNonQueryAsync();
        }
    }
}
