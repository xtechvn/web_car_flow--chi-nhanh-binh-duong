using Entities.Models;
using Entities.ViewModels.Car;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.SignalR;
using Microsoft.Data.SqlClient;
using Nest;
using OfficeOpenXml.FormulaParsing.Excel.Functions.Math;
using PuppeteerSharp;
using Repositories.IRepositories;
using System.Collections.Generic;
using System.Linq;
using System.Security.Claims;
using System.Threading.Tasks;
using Telegram.Bot.Requests.Abstractions;
using Utilities;
using Utilities.Contants;
using WEB.CMS.Customize;
using WEB.CMS.Services;

namespace WEB.CMS.Controllers
{
    [CustomAuthorize]
    public class CarController : Controller
    {
        private readonly IVehicleInspectionRepository _vehicleInspectionRepository;
        private readonly IAllCodeRepository _allCodeRepository;
        private readonly IObdConfigRepository _obdConfigRepository;
        private readonly IHubContext<CarHub> _hubContext;
        private readonly WorkQueueClient _workQueueClient;
        private readonly PlateAudioGuardService _plateAudioGuard;
        private readonly IWebHostEnvironment _WebHostEnvironment;
        private readonly IConfiguration _configuration;
        public CarController(
            IVehicleInspectionRepository vehicleInspectionRepository,
            IAllCodeRepository allCodeRepository,
            IObdConfigRepository obdConfigRepository,
            IHubContext<CarHub> hubContext,
            IConfiguration configuration,
            IWebHostEnvironment WebHostEnvironment,
            PlateAudioGuardService plateAudioGuard)
        {
            _vehicleInspectionRepository = vehicleInspectionRepository;
            _allCodeRepository = allCodeRepository;
            _obdConfigRepository = obdConfigRepository;
            _hubContext = hubContext;
            _workQueueClient = new WorkQueueClient(configuration);
            _WebHostEnvironment = WebHostEnvironment;
            _configuration = configuration;
            _plateAudioGuard = plateAudioGuard;
        }
        public async Task<IActionResult> CartoFactory()
        {
            try
            {
                // Cut-off động từ AllCode — JS dùng để bỏ qua SignalR xe đăng ký sau cut-off
                var timeReset = await _allCodeRepository.GetListSortByName(AllCodeType.TIME_RESET);
                var hours = timeReset != null && timeReset.Count > 0 && timeReset[0].UpdateTime.HasValue
                    ? timeReset[0].UpdateTime.Value.Hour : 17;
                var minutes = timeReset != null && timeReset.Count > 0 && timeReset[0].UpdateTime.HasValue
                    ? timeReset[0].UpdateTime.Value.Minute : 55;
                ViewBag.CutoffTime = $"{hours:D2}:{minutes:D2}";
                return View();
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("CartoFactory - CarController: " + ex);
            }
            ViewBag.CutoffTime = "17:55";
            return View();
        }
        public async Task<IActionResult> Detail(int id)
        {
            try
            {
                var detail = await _vehicleInspectionRepository.GetDetailtVehicleInspection(id);
                return PartialView(detail);
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("ProcessingIsLoading - CarController: " + ex);
            }
            return View();
        }

        public async Task<IActionResult> ListCartoFactory(CartoFactorySearchModel SearchModel)
        {
            try
            {
                ViewBag.type = SearchModel.type;//1 đã SL
                var AllCode = await _allCodeRepository.GetListSortByName(AllCodeType.VEHICLE_STATUS);
                var LoadingType = await _allCodeRepository.GetListSortByName(AllCodeType.Loading_Type);
                var GoodsTypeCodes = await _allCodeRepository.GetListSortByName(AllCodeType.GOODS_TYPE);
                ViewBag.AllCode = AllCode;
                ViewBag.LoadingType = LoadingType;
                ViewBag.GoodsTypeCodes = GoodsTypeCodes;
                var data = await _vehicleInspectionRepository.GetListCartoFactory(SearchModel);
                if (data != null && data.Count > 0)
                {
                    // Đã xử lý: theo giờ xe đến.
                    // Chờ xử lý: STT (RecordNumber) tăng dần — đăng ký mới xuống dưới cùng.
                    data = SearchModel.type == 1
                        ? data.OrderBy(s => s.VehicleArrivalDate).ThenBy(s => s.RecordNumber).ToList()
                        : data.OrderBy(s => s.RecordNumber ?? int.MaxValue).ThenBy(s => s.RegisterDateOnline).ToList();
                }
                ViewBag.count = data != null ? data.Count : 0;
                ViewBag.sum = data != null ? data.Sum(x => Convert.ToInt32(x.VehicleLoad)).ToString("N0") : "0";
                return PartialView(data);
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("ListCartoFactory - CarController: " + ex);
            }
            return PartialView();
        }
        public async Task<IActionResult> OpenPopup(int id, int type)
        {
            try
            {
                ViewBag.Id = id;
                ViewBag.StatusCar = 0;
                var data = new List<AllCode>();
                var detail = await _vehicleInspectionRepository.GetDetailtVehicleInspection(id);
                switch (type)
                {
                    case 1:
                        data = await _allCodeRepository.GetListSortByName(AllCodeType.VEHICLE_STATUS);
                        ViewBag.StatusCar = detail.VehicleStatus;
                        break;
                    case 2:
                        data = await _allCodeRepository.GetListSortByName(AllCodeType.LOAD_TYPE);
                        ViewBag.StatusCar = detail.LoadType;
                        break;
                    case 3:
                        data = await _allCodeRepository.GetListSortByName(AllCodeType.VEHICLEWEIGHING_TYPE);
                        ViewBag.StatusCar = detail.VehicleWeighingType;
                        break;
                    case 4:
                        data = await _allCodeRepository.GetListSortByName(AllCodeType.TROUGH_TYPE);
                        ViewBag.StatusCar = detail.TroughType;
                        break;
                    case 5:
                        data = await _allCodeRepository.GetListSortByName(AllCodeType.VEHICLETROUG_HWEIGHT);
                        ViewBag.StatusCar = detail.VehicleTroughWeight;
                        break;
                    case 6:
                        data = await _allCodeRepository.GetListSortByName(AllCodeType.VEHICLETROUGH_STATUS);
                        ViewBag.StatusCar = detail.VehicleTroughStatus;
                        break;
                    case 7:
                        data = await _allCodeRepository.GetListSortByName(AllCodeType.VEHICLEWEIGHINGSTATUS);
                        ViewBag.StatusCar = detail.VehicleWeighingStatus;
                        break;
                }
                ViewBag.Status = data;

            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("OpenPopup - CarController: " + ex);
            }
            return PartialView();
        }
        public IActionResult ProcessingIsLoading()
        {
            try
            {
                return View();
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("ProcessingIsLoading - CarController: " + ex);
            }
            return View();
        }
        public async Task<IActionResult> ListProcessingIsLoading(CartoFactorySearchModel SearchModel)
        {
            try
            {
                ViewBag.type = SearchModel.type;
                var AllCode = await _allCodeRepository.GetListSortByName(AllCodeType.LOADINGSTATUS);
                ViewBag.AllCode = AllCode;
                var AllCode2 = await _allCodeRepository.GetListSortByName(AllCodeType.LOAD_TYPE);
                ViewBag.AllCode2 = AllCode2;
                var AllCode3 = await _allCodeRepository.GetListSortByName(AllCodeType.Loading_Type);
                ViewBag.AllCode3 = AllCode3;
                var AllCode4 = await _allCodeRepository.GetListSortByName(AllCodeType.Rank_Type);
                ViewBag.AllCode4 = AllCode4;
                var data = await _vehicleInspectionRepository.GetListVehicleProcessingIsLoading(SearchModel);
                if (data != null && data.Count > 0)
                {
                    // Chờ xử lý: giờ xe đến (hoàn thành B1) tăng dần.
                    // Đã xử lý: giờ hoàn thành B2 (ProcessingIsLoadingDate) tăng dần — không sort theo TT đăng tài.
                    data = SearchModel.type == 1
                        ? data
                            .OrderBy(x => x.ProcessingIsLoadingDate ?? DateTime.MaxValue)
                            .ThenBy(x => x.Id)
                            .ToList()
                        : data
                            .OrderBy(x => x.VehicleArrivalDate ?? DateTime.MaxValue)
                            .ThenBy(x => x.Id)
                            .ToList();
                }
                return PartialView(data);
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("ListProcessingIsLoading - CarController: " + ex);
            }
            return PartialView();
        }
        public async Task<IActionResult> CallTheScale()
        {
            try
            {
                var model = new CartoFactorySearchModel()
                {
                    VehicleNumber = "",
                    PhoneNumber = "",
                    VehicleStatus = "0",
                    LoadType = null,
                    VehicleWeighingType = "0",
                    VehicleTroughStatus = null,
                    TroughType = null,
                    VehicleWeighingStatus = null,
                    LoadingStatus = 0,
                    VehicleWeighedstatus = 0,
                    type = 0,
                };
                var data = await _vehicleInspectionRepository.GetListVehicleCarCallList(model);
                ViewBag.input1 = data != null && data.Count > 0 ? (data.Where(s => s.TroughType == 1).ToList().Count <= 0 ? 0 : 1) : 0;
                ViewBag.input2 = data != null && data.Count > 0 ? (data.Where(s => s.TroughType == 2).ToList().Count <= 0 ? 0 : 1) : 0;
                ViewBag.input3 = data != null && data.Count > 0 ? (data.Where(s => s.TroughType == 3).ToList().Count <= 0 ? 0 : 1) : 0;
                ViewBag.input4 = data != null && data.Count > 0 ? (data.Where(s => s.TroughType == 4).ToList().Count <= 0 ? 0 : 1) : 0;
                ViewBag.input5 = data != null && data.Count > 0 ? (data.Where(s => s.TroughType == 5).ToList().Count <= 0 ? 0 : 1) : 0;
                ViewBag.input6 = data != null && data.Count > 0 ? (data.Where(s => s.TroughType == 6).ToList().Count <= 0 ? 0 : 1) : 0;
                ViewBag.input7 = data != null && data.Count > 0 ? (data.Where(s => s.TroughType == 7).ToList().Count <= 0 ? 0 : 1) : 0;
                ViewBag.input8 = data != null && data.Count > 0 ? (data.Where(s => s.TroughType == 8).ToList().Count <= 0 ? 0 : 1) : 0;
                ViewBag.input9 = data != null && data.Count > 0 ? (data.Where(s => s.TroughType == 9).ToList().Count <= 0 ? 0 : 1) : 0;
                return View();
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("CallTheScale - CarController: " + ex);
            }
            return View();
        }
        public async Task<IActionResult> ListCallTheScale(CartoFactorySearchModel SearchModel)
        {
            try
            {
                var AllCode = await _allCodeRepository.GetListSortByName(AllCodeType.VEHICLEWEIGHING_TYPE);
                ViewBag.AllCode = AllCode;
                ViewBag.type = SearchModel.type;
                ViewBag.LoadType = SearchModel.LoadType == null ? "" : SearchModel.LoadType;
                var data = await _vehicleInspectionRepository.GetListVehicleCallTheScale(SearchModel);
                return PartialView(data);
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("ListCallTheScale - CarController: " + ex);
            }
            return PartialView();
        }

        /// <summary>
        /// Gen lại audio gọi cân (+ máng). Clear cả 2 URL cũ trước khi queue.
        /// </summary>
        [HttpPost]
        public async Task<IActionResult> RegenerateScaleAudio(int id)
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

                var previousUrl = detail.AudioPath ?? "";
                var previousMang = detail.AudioPathMang ?? "";
                await ClearAudioPathAsync(id);
                await ClearAudioPathMangAsync(id);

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
                if (!ok)
                    return Ok(new { status = (int)ResponseType.FAILED, msg = "Không đẩy được queue audio, thử lại" });

                await _plateAudioGuard.LogManualRegenAsync(
                    id, plate, PlateAudioGuardService.SourceRegenerateScale,
                    previousUrl, previousMang, clearedScale: true, clearedTrough: true, queueOk: true,
                    PlateAudioGuardService.FromHttp(HttpContext));

                return Ok(new
                {
                    status = (int)ResponseType.SUCCESS,
                    msg = "Đã gửi gen lại audio gọi cân + máng",
                    id,
                    previousUrl
                });
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("RegenerateScaleAudio - CarController: " + ex.Message);
                return Ok(new { status = (int)ResponseType.ERROR, msg = "Lỗi hệ thống" });
            }
        }

        /// <summary>
        /// Hàng rào trước khi phát loa: nếu AudioPath/AudioPathMang không khớp biển → clear + gen lại, chặn phát sai.
        /// kind: scale | trough | both
        /// </summary>
        [HttpPost]
        public async Task<IActionResult> EnsurePlateAudio(int id, string kind = "scale")
        {
            try
            {
                var k = (kind ?? "scale").Trim().ToLowerInvariant();
                bool checkScale = k == "scale" || k == "both";
                bool checkTrough = k == "trough" || k == "both";
                if (!checkScale && !checkTrough) checkScale = true;

                var source = checkTrough && !checkScale
                    ? PlateAudioGuardService.SourceRecheckTrough
                    : PlateAudioGuardService.SourceRecheckScale;

                var result = await _plateAudioGuard.EnsureForPlayAsync(
                    id, checkScale, checkTrough, source, PlateAudioGuardService.FromHttp(HttpContext));

                if (result.Ok)
                {
                    return Ok(new
                    {
                        status = (int)ResponseType.SUCCESS,
                        ok = true,
                        regenerating = false,
                        msg = result.Message,
                        plate = result.Plate,
                        audioPath = result.AudioPath,
                        audioPathMang = result.AudioPathMang
                    });
                }

                return Ok(new
                {
                    status = (int)ResponseType.SUCCESS,
                    ok = false,
                    regenerating = result.RegeneratingScale || result.RegeneratingTrough,
                    scaleMismatch = result.ScaleMismatch,
                    troughMismatch = result.TroughMismatch,
                    msg = result.Message,
                    plate = result.Plate,
                    audioPath = result.AudioPath,
                    audioPathMang = result.AudioPathMang,
                    previousUrl = result.PreviousAudioPath,
                    previousUrlMang = result.PreviousAudioPathMang
                });
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("EnsurePlateAudio - CarController: " + ex.Message);
                return Ok(new { status = (int)ResponseType.ERROR, ok = false, msg = "Lỗi hệ thống" });
            }
        }

        /// <summary>
        /// Poll sau RegenerateScaleAudio / EnsurePlateAudio.
        /// Đã CLEAR AudioPath=NULL trước khi gen → ready khi có URL.
        /// Không so sánh previousUrl (tên file TTS cố định → URL thường trùng path cũ).
        /// </summary>
        [HttpGet]
        public async Task<IActionResult> GetAudioPathStatus(int id, string previousUrl = null)
        {
            try
            {
                if (id <= 0)
                    return Ok(new { status = (int)ResponseType.FAILED, ready = false });

                var detail = await _vehicleInspectionRepository.GetDetailtVehicleInspection(id);
                if (detail == null)
                    return Ok(new { status = (int)ResponseType.FAILED, ready = false });

                var url = (detail.AudioPath ?? "").Trim();
                var ready = !string.IsNullOrEmpty(url);

                return Ok(new
                {
                    status = (int)ResponseType.SUCCESS,
                    ready,
                    audioPath = url,
                    plate = detail.VehicleNumber
                });
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("GetAudioPathStatus - CarController: " + ex.Message);
                return Ok(new { status = (int)ResponseType.ERROR, ready = false });
            }
        }

        private int? GetCurrentUserId()
        {
            var claim = HttpContext?.User?.FindFirst(ClaimTypes.NameIdentifier)?.Value;
            if (int.TryParse(claim, out var uid)) return uid;
            return null;
        }

        private async Task ClearAudioPathAsync(int id)
        {
            var connStr = _configuration["DataBaseConfig:SqlServer:ConnectionString"];
            if (string.IsNullOrWhiteSpace(connStr)) return;
            await using var conn = new SqlConnection(connStr);
            await conn.OpenAsync();
            await using var cmd = new SqlCommand(
                "UPDATE dbo.VehicleInspection SET AudioPath = NULL WHERE Id = @Id", conn);
            cmd.Parameters.AddWithValue("@Id", id);
            await cmd.ExecuteNonQueryAsync();
        }

        private async Task ClearAudioPathMangAsync(int id)
        {
            var connStr = _configuration["DataBaseConfig:SqlServer:ConnectionString"];
            if (string.IsNullOrWhiteSpace(connStr)) return;
            await using var conn = new SqlConnection(connStr);
            await conn.OpenAsync();
            await using var cmd = new SqlCommand(
                "UPDATE dbo.VehicleInspection SET AudioPathMang = NULL WHERE Id = @Id", conn);
            cmd.Parameters.AddWithValue("@Id", id);
            await cmd.ExecuteNonQueryAsync();
        }

        public IActionResult WeighedInput()
        {
            try
            {
                return View();
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("WeighedInput - CarController: " + ex);
            }
            return View();
        }
        public async Task<IActionResult> ListWeighedInput(CartoFactorySearchModel SearchModel)
        {
            try
            {
                ViewBag.type = SearchModel.type;
                var AllCode = await _allCodeRepository.GetListSortByName(AllCodeType.VEHICLEWEIGHEDSTATUS);
                ViewBag.AllCode = AllCode;
                var GoodsTypeCodes = await _allCodeRepository.GetListSortByName(AllCodeType.GOODS_TYPE);
                ViewBag.GoodsTypeCodes = GoodsTypeCodes;
                var data = await _vehicleInspectionRepository.GetListVehicleWeighedInput(SearchModel);
                return PartialView(data);
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("ListWeighedInput - CarController: " + ex);
            }
            return PartialView();
        }
        public async Task<IActionResult> UpdateStatus(int id, int status, int type, int weight = 0, string Note = null)
        {
            try
            {
                var _UserId = 0;
                if (HttpContext.User.FindFirst(ClaimTypes.NameIdentifier) != null)
                {
                    _UserId = Convert.ToInt32(HttpContext.User.FindFirst(ClaimTypes.NameIdentifier).Value);
                }
                var UpdateCar = 0;
                ViewBag.Id = id;
                ViewBag.StatusCar = 0;
                var model = new VehicleInspectionUpdateModel();
                var detail = await _vehicleInspectionRepository.GetDetailtVehicleInspection(id);
                model.Id = detail.Id;
                model.RecordNumber = detail.RecordNumber;
                model.LoadingOrder = detail.LoadingOrder;
                model.CustomerName = detail.CustomerName;
                model.VehicleNumber = detail.VehicleNumber;
                model.RegisterDateOnline = detail.RegisterDateOnline;
                model.DriverName = detail.DriverName;
                model.LicenseNumber = detail.LicenseNumber;
                model.PhoneNumber = detail.PhoneNumber;
                model.VehicleLoad = detail.VehicleLoad;
                model.VehicleStatus = detail.VehicleStatus;
                model.LoadType = detail.LoadType;
                model.IssueCreateDate = detail.IssueCreateDate;
                model.IssueUpdatedDate = detail.IssueUpdatedDate;
                model.VehicleWeighingType = detail.VehicleWeighingType;
                model.VehicleWeighingTimeComeIn = detail.VehicleWeighingTimeComeIn;
                model.VehicleWeighingTimeComeOut = detail.VehicleWeighingTimeComeOut;
                model.VehicleWeighingTimeComplete = detail.VehicleWeighingTimeComplete;
                model.TroughType = detail.TroughType;
                model.VehicleTroughTimeComeIn = detail.VehicleTroughTimeComeIn;
                model.VehicleTroughTimeComeOut = detail.VehicleTroughTimeComeOut;
                model.VehicleTroughWeight = detail.VehicleTroughWeight;
                model.VehicleTroughStatus = detail.VehicleTroughStatus;
                model.LoadingStatus = detail.LoadingStatus;
                model.VehicleWeighedstatus = detail.VehicleWeighedstatus;
                model.TimeCallVehicleTroughTimeComeIn = detail.TimeCallVehicleTroughTimeComeIn;
                model.LoadingType = detail.LoadingType;
                model.VehicleArrivalDate = detail.VehicleArrivalDate;
                model.ProcessingIsLoadingDate = detail.ProcessingIsLoadingDate;
                model.VehicleWeightMax = detail.VehicleWeightMax;
                model.VehicleLoadTaken = detail.VehicleLoadTaken;
                model.CreatedBy = _UserId;
                model.ProtectNotes = detail.ProtectNotes;
                model.TrangThai = detail.TrangThai;
                model.Rank = detail.Rank;
                model.RankName = detail.RankName;
                model.CSNotes = detail.CSNotes;
                model.CSInternalNotes = detail.CSInternalNotes;
                model.VehicleWeightIn = detail.VehicleWeightIn;
                model.VehicleWeightOut = detail.VehicleWeightOut;
                model.GoodsType = detail.GoodsType;
                switch (type)
                {
                    case 1:
                        {
                            if (detail.LoadingStatus == (int)LoadingStatus.Da_HTTC)
                            {
                                return Ok(new
                                {
                                    status = (int)ResponseType.ERROR,
                                    msg = "Cập nhật không thành công.Xe Đã hoàn thành thử tục"
                                });
                            }
                            if (detail.VehicleStatus == status)
                            {
                                return Ok(new
                                {
                                    status = (int)ResponseType.ERROR,
                                    msg = "Cập nhật không thành công.Tình trạng xe không thay đổi"
                                });
                            }
                            model.VehicleStatus = status;
                            model.VehicleArrivalDate = DateTime.Now;
                            detail.VehicleArrivalDate = DateTime.Now;
                            model.ProtectNotes = Note;
                            detail.ProtectNotes = Note;
                            UpdateCar = await _vehicleInspectionRepository.UpdateCar(model);
                            if (UpdateCar > 0)
                            {
                                // #19: đánh lại TT Đăng tài theo giờ đến NM trong đợt (1..n)
                                if (status == (int)VehicleStatus.Da_Den_NM)
                                {
                                    var order = await _vehicleInspectionRepository.AssignLoadingOrder(detail.Id);
                                    if (order.HasValue)
                                    {
                                        detail.LoadingOrder = order;
                                        model.LoadingOrder = order;
                                    }
                                }
                                var allcode = await _allCodeRepository.GetListSortByName(AllCodeType.VEHICLE_STATUS);
                                var allcode_detail = allcode.FirstOrDefault(s => s.CodeValue == model.VehicleStatus);
                                detail.VehicleStatusName = allcode_detail.Description;
                                if (status == (int)VehicleStatus.Da_Den_NM)
                                {
                                    await _hubContext.Clients.All.SendAsync("ListCartoFactory_Da_SL", detail);
                                }
                                else
                                {
                                    await _hubContext.Clients.All.SendAsync(status == (int)VehicleStatus.Rac ? "ListCartoFactory_rac" : "ListCartoFactory", detail);

                                }
                            }
                        }
                        break;
                    case 2:
                        {
                            switch (status)
                            {
                                case 1:
                                    {
                                        model.Rank = (int)RankType.Bac;
                                        break;
                                    }
                                case 0:
                                    {
                                        model.Rank = (int)RankType.Vang;
                                        break;
                                    }
                                case 2:
                                    {
                                        model.Rank = (int)RankType.Kim_Cuong;
                                        break;
                                    }
                            }
                            if (weight > 0)
                            {
                                var update = await _vehicleInspectionRepository.UpdateVehicleLoadTaken(id, weight);
                            }
                            model.LoadType = status;
                            UpdateCar = await _vehicleInspectionRepository.UpdateCar(model);
                            var allcode = await _allCodeRepository.GetListSortByName(AllCodeType.LOAD_TYPE);
                            var allcode_detail = allcode.FirstOrDefault(s => s.CodeValue == status);
                            detail.LoadTypeName = allcode_detail.Description;
                            detail.VehicleLoadTaken = weight;
                            var allcode_Rank = await _allCodeRepository.GetListSortByName(AllCodeType.Rank_Type);
                            var allcode_Rank_detail = allcode_Rank.FirstOrDefault(s => s.CodeValue == model.Rank);
                            detail.RankName = allcode_Rank_detail == null ? "" : allcode_Rank_detail.Description;

                            await _hubContext.Clients.All.SendAsync("ListProcessingIsLoading", detail);

                        }
                        break;
                    case 3:
                        {
                            if (detail.VehicleWeighedstatus == (int)VehicleWeighedstatus.Da_Can_Xong_Dau_Cao)
                            {
                                return Ok(new
                                {
                                    status = (int)ResponseType.ERROR,
                                    msg = "Cập nhật không thành công.Xe Đã cân xong"
                                });
                            }
                            if (status == (int)VehicleWeighingType.DA_Vao_Can)
                            {
                                model.VehicleWeighingTimeComeIn = DateTime.Now;
                            }
                            if (detail.VehicleWeighingType == status)
                            {
                                return Ok(new
                                {
                                    status = (int)ResponseType.ERROR,
                                    msg = "Cập nhật không thành công.Tình trạng xe không thay đổi"
                                });
                            }
                            model.VehicleWeighingType = status;
                            UpdateCar = await _vehicleInspectionRepository.UpdateCar(model);
                            if (UpdateCar > 0)
                            {
                                var allcode = await _allCodeRepository.GetListSortByName(AllCodeType.VEHICLEWEIGHING_TYPE);
                                var allcode_detail = allcode.FirstOrDefault(s => s.CodeValue == model.VehicleWeighingType);
                                detail.VehicleWeighingType = status;
                                detail.VehicleWeighingTypeName = allcode_detail?.Description
                                    ?? (status == (int)VehicleWeighingType.DA_Vao_Can ? "Đã vào cân" : "Blank");
                                if (status == (int)VehicleWeighingType.DA_Vao_Can)
                                {
                                    detail.VehicleWeighingTimeComeIn = DateTime.Now;
                                    // #17/#30: loa / chọn Đã vào cân → bảng đã xử lý gọi cân;
                                    // WeighedInput cũng listen ListCallTheScale_Da_SL để reload danh sách cân đầu vào
                                    await _hubContext.Clients.All.SendAsync("ListCallTheScale_Da_SL", detail);
                                }
                                else
                                {
                                    if (detail.LoadType == (int)LoadType.Xanh || detail.LoadType == (int)LoadType.Do)
                                    {
                                        await _hubContext.Clients.All.SendAsync("ListCallTheScale_0", detail);
                                    }
                                    else
                                    {
                                        await _hubContext.Clients.All.SendAsync("ListCallTheScale_1", detail);

                                    }

                                }
                            }



                        }
                        break;
                    case 4:
                        {
                            var VehicleTroughStatusOld = model.VehicleTroughStatus;
                            // Chọn máng ở item chính → luôn active trạng thái Blank (Đã gọi chỉ sau khi gọi loa xong)
                            model.VehicleTroughStatus = (int)VehicleTroughStatus.Blank;
                            if (VehicleTroughStatusOld == null
                                || VehicleTroughStatusOld == (int)VehicleTroughStatus.Blank
                                || VehicleTroughStatusOld == (int)VehicleTroughStatus.Ngat_mang
                                || model.VehicleTroughTimeComeIn == null)
                            {
                                model.VehicleTroughTimeComeIn = DateTime.Now;
                            }

                            // status=0: "Chọn máng" → nhả máng (clear S1, không ghi S2)
                            // Ví dụ: xe B bỏ Máng 1 → xe A / xe khác chọn được Máng 1 ngay
                            if (status == 0)
                            {
                                var oldTroughClear = detail.TroughType;
                                if (oldTroughClear == null)
                                {
                                    return Ok(new
                                    {
                                        status = (int)ResponseType.SUCCESS,
                                        msg = "Xe chưa chọn máng"
                                    });
                                }
                                model.TroughType = null;
                                model.VehicleTroughStatus = (int)VehicleTroughStatus.Blank;
                                UpdateCar = await _vehicleInspectionRepository.UpdateCar(model);
                                if (UpdateCar <= 0)
                                {
                                    return Ok(new
                                    {
                                        status = (int)ResponseType.ERROR,
                                        msg = "Nhả máng không thành công"
                                    });
                                }
                                detail.TroughType = null;
                                detail.TroughTypeName = "";
                                detail.VehicleTroughStatus = (int)VehicleTroughStatus.Blank;
                                var allcodeBlank = await _allCodeRepository.GetListSortByName(AllCodeType.VEHICLETROUGH_STATUS);
                                detail.VehicleTroughStatusName = allcodeBlank.FirstOrDefault(s => s.CodeValue == (int)VehicleTroughStatus.Blank)?.Description ?? "Blank";
                                detail.ListTroughWeight = await _vehicleInspectionRepository.GetListTroughWeightByVehicleInspectionId(detail.Id);
                                await _hubContext.Clients.All.SendAsync("UpdateMangStatus", oldTroughClear, null, detail.Id);
                                await _hubContext.Clients.All.SendAsync("ListCarCall", detail);
                                return Ok(new
                                {
                                    status = (int)ResponseType.SUCCESS,
                                    msg = "Đã nhả máng"
                                });
                            }

                            // Máng hợp lệ: 1–8 hoặc 9 (Hàng xá)
                            if (status < 1 || status > 9)
                            {
                                return Ok(new
                                {
                                    status = (int)ResponseType.ERROR,
                                    msg = "Máng không hợp lệ. Vui lòng chọn Máng 1–8 hoặc Hàng xá."
                                });
                            }
                            // 1 máng chỉ 1 xe trên bảng chờ (kể cả Blank đã chọn máng)
                            if (detail.TroughType != status)
                            {
                                var occupying = await _vehicleInspectionRepository.GetListVehicleCarCallList(new CartoFactorySearchModel
                                {
                                    VehicleStatus = "0",
                                    VehicleWeighingType = "0",
                                    VehicleWeighedstatus = 0,
                                    LoadingStatus = 0
                                });
                                var busyCar = occupying?.FirstOrDefault(x =>
                                    x.Id != id
                                    && x.TroughType == status
                                    && x.TroughType >= 1 && x.TroughType <= 9
                                    && x.VehicleTroughStatus != (int)VehicleTroughStatus.Hoan_thanh
                                    && x.VehicleTroughStatus != (int)VehicleTroughStatus.Bo_Luot);
                                if (busyCar != null)
                                {
                                    var troughLabel = status == 9 ? "Hàng xá" : ("Máng số " + status);
                                    return Ok(new
                                    {
                                        status = (int)ResponseType.ERROR,
                                        msg = troughLabel + " đang có xe " + (busyCar.VehicleNumber ?? "").Trim()
                                            + ". Một máng chỉ cho phép chỉ định 1 xe."
                                    });
                                }
                            }

                            // S2 giữ nguyên lịch sử: chọn lại máng đã từng dùng = xe quay lại máng đó (đếm lần tăng khi ngắt lại)
                            detail.ListTroughWeight = await _vehicleInspectionRepository.GetListTroughWeightByVehicleInspectionId(detail.Id);
                            model.TimeCallVehicleTroughTimeComeIn = DateTime.Now;
                            var oldTroughType = detail.TroughType;
                            model.TroughType = status;
                            UpdateCar = await _vehicleInspectionRepository.UpdateCar(model);

                            if (UpdateCar > 0)
                            {
                                var allcode_VehicleTrough = await _allCodeRepository.GetListSortByName(AllCodeType.VEHICLETROUGH_STATUS);
                                var allcode_detail_VehicleTrough = allcode_VehicleTrough.FirstOrDefault(s => s.CodeValue == model.VehicleTroughStatus);
                                detail.VehicleTroughStatus = model.VehicleTroughStatus;
                                detail.VehicleTroughStatusName = allcode_detail_VehicleTrough.Description;
                                var allcode = await _allCodeRepository.GetListSortByName(AllCodeType.TROUGH_TYPE);
                                var allcode_detail = allcode.FirstOrDefault(s => s.CodeValue == model.TroughType);
                                detail.TroughType = model.TroughType;
                                detail.TroughTypeName = allcode_detail?.Description ?? "";
                                // ✅ bắn máng cũ + máng mới (chỉ chiếm máng mới nhất)
                                await _hubContext.Clients.All.SendAsync("UpdateMangStatus", oldTroughType, model.TroughType, detail.Id);
                                // Reload lịch sử đã ngắt + broadcast để UI giữ TroughType hiện tại sau F5/realtime
                                detail.ListTroughWeight = await _vehicleInspectionRepository.GetListTroughWeightByVehicleInspectionId(detail.Id);
                                await _hubContext.Clients.All.SendAsync("ListCarCall", detail);
                                LogHelper.InsertLogTelegram("Xin mời xe biển số " + detail.VehicleNumber + " của tài xế " + detail.DriverName + " di chuyển vào máng số " + status + ". Trân trọng!");

                            }

                        }
                        break;
                    case 5:
                        {

                            model.VehicleTroughWeight = status;
                            UpdateCar = await _vehicleInspectionRepository.UpdateCar(model);
                            await _hubContext.Clients.All.SendAsync("ListCartoFactory", detail);
                        }
                        break;
                    case 6:
                        {
                            // Gọi loa lại khi đã Đã gọi: idempotent — không báo lỗi đỏ
                            if (detail.VehicleTroughStatus == status && detail.VehicleTroughWeight == weight)
                            {
                                if (status == (int)VehicleTroughStatus.Da_goi)
                                {
                                    return Ok(new
                                    {
                                        status = (int)ResponseType.SUCCESS,
                                        msg = "Xe đã ở trạng thái Đã gọi"
                                    });
                                }
                                return Ok(new
                                {
                                    status = (int)ResponseType.ERROR,
                                    msg = "Cập nhật không thành công.Tình trạng xe không thay đổi"
                                });
                            }
                            if (status == (int)VehicleTroughStatus.Boc_Hang)
                            {
                                model.VehicleTroughTimeComeIn = DateTime.Now;

                            }

                            if (status == (int)VehicleTroughStatus.Hoan_thanh)
                            {
                                model.VehicleTroughTimeComeOut = DateTime.Now;
                                detail.VehicleTroughTimeComeOut = DateTime.Now;
                                if (detail.VehicleTroughStatus != (int)VehicleTroughStatus.Blank && detail.TroughType != null)
                                {
                                    var model_TroughWeight = new TroughWeight();
                                    model_TroughWeight.VehicleInspectionId = id;
                                    model_TroughWeight.TroughType = detail.TroughType;
                                    model_TroughWeight.VehicleTroughWeight = weight;
                                    model_TroughWeight.CreatedBy = _UserId;
                                    model_TroughWeight.StartDate = model.VehicleTroughTimeComeIn;
                                    model_TroughWeight.EndDate = DateTime.Now;
                                    _vehicleInspectionRepository.InsertTroughWeight(model_TroughWeight);
                                }



                            }

                            if (status == (int)VehicleTroughStatus.Ngat_mang)
                            {
                                model.VehicleTroughTimeComeOut = DateTime.Now;

                                if (detail.TroughType != null)
                                {
                                    var model_TroughWeight = new TroughWeight();
                                    model_TroughWeight.VehicleInspectionId = id;
                                    model_TroughWeight.TroughType = detail.TroughType;
                                    model_TroughWeight.VehicleTroughWeight = weight;
                                    model_TroughWeight.CreatedBy = _UserId;
                                    model_TroughWeight.StartDate = model.VehicleTroughTimeComeIn;
                                    model_TroughWeight.EndDate = DateTime.Now;
                                    _vehicleInspectionRepository.InsertTroughWeight(model_TroughWeight);
                                }
                                // Máng mới sau ngắt: chưa chọn (NULL, không ghi 0 → tránh hiện "Máng 0")
                                model.TroughType = null;
                                detail.TroughType = null;
                                detail.TroughTypeName = "";
                            }
                            model.VehicleTroughStatus = status;
                            model.VehicleTroughWeight = weight; // ✅ lấy từ input
                            model.Note = Note;

                            UpdateCar = await _vehicleInspectionRepository.UpdateCar(model);
                            if (UpdateCar > 0)
                            {
                                detail.ListTroughWeight = await _vehicleInspectionRepository.GetListTroughWeightByVehicleInspectionId(detail.Id);
                                if (status == (int)VehicleTroughStatus.Ngat_mang)
                                {
                                    if (detail.ListTroughWeight == null) detail.ListTroughWeight = new List<TroughWeight>();
                                    detail.ListTroughWeight.Add(new TroughWeight());
                                }
                                if (status == (int)VehicleTroughStatus.Boc_Hang)
                                {
                                    if (detail.ListTroughWeight == null) detail.ListTroughWeight = new List<TroughWeight>();
                                    var detai_TroughWeight = new TroughWeight();
                                    detai_TroughWeight.TroughType = detail.TroughType;

                                    detail.ListTroughWeight.Add(detai_TroughWeight);
                                }
                                detail.VehicleTroughWeight = weight;
                                detail.VehicleTroughStatus = model.VehicleTroughStatus;
                                var allcode = await _allCodeRepository.GetListSortByName(AllCodeType.VEHICLETROUGH_STATUS);
                                var allcode_detail = allcode.FirstOrDefault(s => s.CodeValue == model.VehicleTroughStatus);
                                detail.VehicleTroughStatusName = allcode_detail?.Description ?? "";
                                if (status == (int)VehicleTroughStatus.Bo_Luot)
                                {
                                    await _hubContext.Clients.All.SendAsync("ListCarCall_Bo_LUOT", detail);
                                    return Ok(new
                                    {
                                        status = (int)ResponseType.SUCCESS,
                                        msg = "cập nhật thành công"
                                    });
                                }
                                if (status == (int)VehicleTroughStatus.Hoan_thanh)
                                {
                                    await _hubContext.Clients.All.SendAsync("ListCarCall_Da_SL", detail);
                                }
                                else
                                {
                                    await _hubContext.Clients.All.SendAsync("ListCarCall", detail);
                                }
                            }
                        }
                        break;
                    case 7:
                        {
                            if (detail.VehicleWeighingStatus == status)
                            {
                                return Ok(new
                                {
                                    status = (int)ResponseType.ERROR,
                                    msg = "Cập nhật không thành công.Tình trạng xe không thay đổi"
                                });
                            }
                            if (status == (int)VehicleWeighingStatus.DA_Can_Ra)
                            {
                                model.VehicleWeighingTimeComplete = DateTime.Now;
                                detail.VehicleWeighingTimeComplete = DateTime.Now;
                            }
                            model.VehicleWeighingStatus = status;
                            UpdateCar = await _vehicleInspectionRepository.UpdateCar(model);
                            var allcode = await _allCodeRepository.GetListSortByName(AllCodeType.VEHICLEWEIGHINGSTATUS);
                            var allcode_detail = allcode.FirstOrDefault(s => s.CodeValue == model.VehicleWeighingStatus);
                            detail.VehicleWeighingStatusName = allcode_detail.Description;
                            detail.ListTroughWeight = await _vehicleInspectionRepository.GetListTroughWeightByVehicleInspectionId(detail.Id);
                            if (status == (int)VehicleWeighingStatus.DA_Can_Ra)
                            {
                                await _hubContext.Clients.All.SendAsync("ListVehicles_Da_SL", detail);
                            }
                            else
                            {
                                await _hubContext.Clients.All.SendAsync("ListVehicles", detail);
                            }


                        }
                        break;
                    case 8:
                        {
                            if (model.VehicleWeighingType == (int)VehicleWeighingType.DA_Vao_Can)
                            {
                                return Ok(new
                                {
                                    status = (int)ResponseType.ERROR,
                                    msg = "Cập nhật không thành công.Xe Đã vào cân"
                                });
                            }
                            if (detail.LoadingStatus == status)
                            {
                                return Ok(new
                                {
                                    status = (int)ResponseType.ERROR,
                                    msg = "Cập nhật không thành công.Tình trạng xe không thay đổi"
                                });
                            }
                            if (weight > 0)
                            {
                                var update = await _vehicleInspectionRepository.UpdateVehicleLoadTaken(id, weight);
                            }
                            model.LoadingStatus = status;
                            model.UpdatedBy = _UserId;
                            model.ProcessingIsLoadingDate = DateTime.Now;
                            detail.ProcessingIsLoadingDate = DateTime.Now;
                            UpdateCar = await _vehicleInspectionRepository.UpdateCar(model);
                            if (UpdateCar > 0)
                            {
                                var allcode = await _allCodeRepository.GetListSortByName(AllCodeType.LOAD_TYPE);
                                var allcode_detail = allcode.FirstOrDefault(s => s.CodeValue == model.LoadType);
                                detail.LoadTypeName = allcode_detail == null ? "" : allcode_detail.Description;
                                var allcode2 = await _allCodeRepository.GetListSortByName(AllCodeType.LOADINGSTATUS);
                                var allcode_detail2 = allcode2.FirstOrDefault(s => s.CodeValue == model.LoadingStatus);
                                detail.LoadingStatusName = allcode_detail2 == null ? "" : allcode_detail2.Description;
                                detail.VehicleLoadTaken = weight;
                                if (status == (int)LoadingStatus.Da_HTTC)
                                {
                                    await _hubContext.Clients.All.SendAsync("ListProcessingIsLoading_Da_SL", detail);
                                }
                                else
                                {
                                    await _hubContext.Clients.All.SendAsync("ListProcessingIsLoading", detail);
                                }
                            }


                        }
                        break;
                    case 9:
                        {
                            if (model.VehicleTroughStatus != (int)VehicleTroughStatus.Blank && model.VehicleTroughStatus != null)
                            {
                                return Ok(new
                                {
                                    status = (int)ResponseType.ERROR,
                                    msg = "Cập nhật không thành công.Xe đang được gọi vào máng"
                                });
                            }
                            if (detail.VehicleWeighedstatus == status)
                            {
                                return Ok(new
                                {
                                    status = (int)ResponseType.ERROR,
                                    msg = "Cập nhật không thành công.Tình trạng xe không thay đổi"
                                });
                            }
                            model.VehicleWeighedstatus = status;
                            if (status == (int)VehicleWeighedstatus.Da_Can_Xong_Dau_Cao)
                            {
                                model.VehicleWeighingTimeComeOut = DateTime.Now;
                                model.VehicleTroughStatus = (int)VehicleTroughStatus.Blank;
                                detail.VehicleWeighingTimeComeOut = DateTime.Now;
                            }
                            UpdateCar = await _vehicleInspectionRepository.UpdateCar(model);
                            if (detail.VehicleWeighedstatus == null && model.VehicleWeighedstatus == (int)VehicleWeighedstatus.Blank)
                            {
                                break;
                            }
                            if (UpdateCar > 0)
                            {
                                var allcode = await _allCodeRepository.GetListSortByName(AllCodeType.VEHICLEWEIGHEDSTATUS);
                                var allcode_detail = allcode.FirstOrDefault(s => s.CodeValue == model.VehicleWeighedstatus);
                                detail.VehicleWeighedstatusName = allcode_detail == null ? "" : allcode_detail.Description;

                                if (status == (int)VehicleWeighedstatus.Da_Can_Xong_Dau_Cao)
                                {
                                    if (detail.ListTroughWeight == null) detail.ListTroughWeight = new List<TroughWeight>();
                                    var TroughWeight_model = new TroughWeight();
                                    TroughWeight_model.TroughType = status;
                                    detail.ListTroughWeight.Add(TroughWeight_model);
                                    await _hubContext.Clients.All.SendAsync("ListWeighedInput_Da_SL", detail);
                                }
                                else
                                {
                                    await _hubContext.Clients.All.SendAsync("ListWeighedInput", detail);
                                }
                            }


                        }
                        break;

                    case 10:
                        {

                            model.LoadingType = status;
                            UpdateCar = await _vehicleInspectionRepository.UpdateCar(model);

                            if (UpdateCar > 0)
                            {
                                var allcode = await _allCodeRepository.GetListSortByName(AllCodeType.Loading_Type);
                                var allcode_detail = allcode.FirstOrDefault(s => s.CodeValue == model.LoadingType);
                                detail.LoadingTypeName = allcode_detail == null ? "" : allcode_detail.Description;
                                // ✅ bắn cả máng cũ + máng mới

                                await _hubContext.Clients.All.SendAsync("ProcessingIsLoading_khoa", detail);

                            }
                        }
                        break;
                    case 11:
                        {

                            model.Rank = status;
                            UpdateCar = await _vehicleInspectionRepository.UpdateCar(model);

                            if (UpdateCar > 0)
                            {
                                var allcode = await _allCodeRepository.GetListSortByName(AllCodeType.Rank_Type);
                                var allcode_detail = allcode.FirstOrDefault(s => s.CodeValue == model.Rank);
                                detail.RankName = allcode_detail == null ? "" : allcode_detail.Description;
                                // ✅ bắn cả máng cũ + máng mới

                                await _hubContext.Clients.All.SendAsync("ProcessingIsLoading_khoa", detail);

                            }
                        }
                        break;
                    case 12:
                        {
                            // Chỉ lưu CS ghi chú — không rebuild row (tránh nhảy vị trí).
                            // Broadcast nhẹ để Phòng chờ / màn khác patch ô ghi chú realtime.
                            model.CSNotes = Note;
                            UpdateCar = await _vehicleInspectionRepository.UpdateCar(model);
                            if (UpdateCar > 0)
                            {
                                detail.CSNotes = Note;
                                await _hubContext.Clients.All.SendAsync("CSNoteUpdated", new
                                {
                                    id = detail.Id,
                                    csNotes = Note ?? ""
                                });
                            }
                        }
                        break;
                    case 15:
                        {
                            model.CSInternalNotes = Note;
                            UpdateCar = await _vehicleInspectionRepository.UpdateCar(model);
                            if (UpdateCar > 0)
                            {
                                detail.CSInternalNotes = Note;
                                await _hubContext.Clients.All.SendAsync("CSInternalNoteUpdated", new
                                {
                                    id = detail.Id,
                                    csInternalNotes = Note ?? ""
                                });
                            }
                        }
                        break;
                    case 13:
                        {
                            // #10: chỉ lưu ghi chú — không broadcast ListCarCall (tránh nhảy từ Đã xử lý lên Chưa xử lý)
                            model.Note = Note;
                            UpdateCar = await _vehicleInspectionRepository.UpdateCar(model);
                            if (UpdateCar > 0)
                                detail.Note = Note;
                        }
                        break;
                    // #20: tên kiểm đếm (truyền qua Note)
                    case 16:
                        {
                            var saved = await _vehicleInspectionRepository.UpdateCheckerForklift(id, Note ?? "", null);
                            if (saved > 0)
                                return Ok(new { status = (int)ResponseType.SUCCESS, msg = "cập nhật thành công" });
                            return Ok(new { status = (int)ResponseType.FAILED, msg = "cập nhật không thành công" });
                        }
                    // #20: xe nâng
                    case 17:
                        {
                            var saved = await _vehicleInspectionRepository.UpdateCheckerForklift(id, null, Note ?? "");
                            if (saved > 0)
                                return Ok(new { status = (int)ResponseType.SUCCESS, msg = "cập nhật thành công" });
                            return Ok(new { status = (int)ResponseType.FAILED, msg = "cập nhật không thành công" });
                        }
                        break;
                    case 14:
                        {
                            // Loại hàng: AllCode GOODS_TYPE (0 Hàng bao, 1 Hàng xá)
                            if (detail.GoodsType == status)
                            {
                                return Ok(new
                                {
                                    status = (int)ResponseType.ERROR,
                                    msg = "Cập nhật không thành công.Tình trạng xe không thay đổi"
                                });
                            }
                            model.GoodsType = status;
                            UpdateCar = await _vehicleInspectionRepository.UpdateCar(model);
                            if (UpdateCar > 0)
                            {
                                var allcode = await _allCodeRepository.GetListSortByName(AllCodeType.GOODS_TYPE);
                                var allcode_detail = allcode.FirstOrDefault(s => s.CodeValue == model.GoodsType);
                                detail.GoodsType = status;
                                detail.GoodsTypeName = allcode_detail == null ? "" : allcode_detail.Description;
                                // Bug 39: Hàng bao/xá đều nhập 1 ô VehicleWeightIn — không tạo SKU
                                await _hubContext.Clients.All.SendAsync("ListWeighedInput_GoodsType", detail);
                                return Ok(new
                                {
                                    status = (int)ResponseType.SUCCESS,
                                    msg = "cập nhật thành công",
                                    goodsType = status,
                                    goodsTypeName = detail.GoodsTypeName
                                });
                            }
                        }
                        break;
                    case 18:
                        {
                            // #10/#3: chỉ lưu ProtectNotes (B1) — không đổi trạng thái / không broadcast nhảy vị trí
                            model.ProtectNotes = Note;
                            UpdateCar = await _vehicleInspectionRepository.UpdateCar(model);
                            if (UpdateCar > 0)
                                detail.ProtectNotes = Note;
                        }
                        break;
                }
                if (UpdateCar > 0)
                    return Ok(new
                    {
                        status = (int)ResponseType.SUCCESS,
                        msg = "cập nhật thành công"
                    });
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("OpenPopup - CarController: " + ex);
            }
            return Ok(new
            {
                status = (int)ResponseType.ERROR,
                msg = "cập nhật không thành công"
            });
        }
        //danh sách xe đang ký
        public IActionResult RegisteredVehicle()
        {
            try
            {
                return View();
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("WeighedInput - CarController: " + ex);
            }
            return View();
        }
        public async Task<IActionResult> ListRegisteredVehicle(CartoFactorySearchModel SearchModel)
        {
            try
            {
                ViewBag.type = SearchModel.type;//1 đã SL
                var AllCode = await _allCodeRepository.GetListSortByName(AllCodeType.VEHICLE_STATUS);
                var LoadingType = await _allCodeRepository.GetListSortByName(AllCodeType.Loading_Type);
                ViewBag.AllCode = AllCode;
                ViewBag.LoadingType = LoadingType;
                var data = await _vehicleInspectionRepository.GetListRegisteredVehicle(SearchModel);
                if (data != null && data.Count > 0)
                {
                    data = data.OrderByDescending(s => s.RegisterDateOnline).ToList();
                }
                return PartialView(data);
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("ListCartoFactory - CarController: " + ex);
            }
            return PartialView();
        }
        public async Task<IActionResult> UpdateTroughWeight(int id, int VehicleTroughWeight)
        {
            try
            {
                var _UserId = 0;
                if (HttpContext.User.FindFirst(ClaimTypes.NameIdentifier) != null)
                {
                    _UserId = Convert.ToInt32(HttpContext.User.FindFirst(ClaimTypes.NameIdentifier).Value);
                }
                var model_TroughWeight = new TroughWeight();
                model_TroughWeight.Id = id;
                model_TroughWeight.TroughType = null;
                model_TroughWeight.VehicleTroughWeight = VehicleTroughWeight;
                model_TroughWeight.StartDate = null;
                model_TroughWeight.UpdateBy = _UserId;
                var update = await _vehicleInspectionRepository.UpdateTroughWeight(model_TroughWeight);
                if (update > 0)
                {
                    return Ok(new
                    {
                        status = (int)ResponseType.SUCCESS,
                        msg = "cập nhật thành công"
                    });
                }

            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("WeighedInput - CarController: " + ex);
            }
            return Ok(new
            {
                status = (int)ResponseType.ERROR,
                msg = "cập nhật không thành công"
            });
        }

        /// <summary>
        /// Đổi số máng của 1 bản ghi lịch sử đã ngắt (TroughWeight) — không đụng TroughType hiện tại của xe.
        /// id: TroughWeight.Id (ưu tiên). Nếu thiếu id thì tìm theo vehicleId + oldTroughType.
        /// </summary>
        [HttpPost]
        public async Task<IActionResult> UpdateHistoryTroughType(int id, int troughType, int vehicleId, int? oldTroughType = null)
        {
            try
            {
                if (vehicleId <= 0)
                    return Ok(new { status = (int)ResponseType.ERROR, msg = "Tham số không hợp lệ" });
                if (troughType < 1 || troughType > 9)
                    return Ok(new { status = (int)ResponseType.ERROR, msg = "Máng không hợp lệ. Vui lòng chọn Máng 1–8 hoặc Hàng xá." });

                var history = await _vehicleInspectionRepository.GetListTroughWeightByVehicleInspectionId(vehicleId)
                    ?? new List<TroughWeight>();

                TroughWeight hist = null;
                if (id > 0)
                    hist = history.FirstOrDefault(x => x.Id == id)
                        ?? await _vehicleInspectionRepository.GetDetailTroughWeightById(id);
                if (hist == null && oldTroughType.HasValue && oldTroughType.Value >= 1 && oldTroughType.Value <= 9)
                    hist = history.Where(x => x.TroughType == oldTroughType.Value).OrderByDescending(x => x.Id).FirstOrDefault();

                if (hist == null)
                    return Ok(new { status = (int)ResponseType.ERROR, msg = "Không tìm thấy máng lịch sử" });
                if (hist.VehicleInspectionId.HasValue && hist.VehicleInspectionId.Value != vehicleId)
                    return Ok(new { status = (int)ResponseType.ERROR, msg = "Máng lịch sử không thuộc xe này" });

                if (hist.TroughType == troughType)
                    return Ok(new { status = (int)ResponseType.SUCCESS, msg = "cập nhật thành công" });

                var vehicle = await _vehicleInspectionRepository.GetDetailtVehicleInspection(vehicleId);
                if (vehicle == null)
                    return Ok(new { status = (int)ResponseType.ERROR, msg = "Không tìm thấy xe" });

                // Chỉ chặn khi xe ĐANG giữ máng đó (chưa Ngắt / Hoàn thành / Bỏ lượt).
                // Sau Ngắt nếu DB còn sót TroughType cũ thì không coi là máng hiện tại.
                var st = vehicle.VehicleTroughStatus;
                var hasActiveCurrent = vehicle.TroughType != null
                    && vehicle.TroughType.Value >= 1 && vehicle.TroughType.Value <= 9
                    && st != (int)VehicleTroughStatus.Ngat_mang
                    && st != (int)VehicleTroughStatus.Hoan_thanh
                    && st != (int)VehicleTroughStatus.Bo_Luot;
                if (hasActiveCurrent && vehicle.TroughType == troughType)
                {
                    var label = troughType == 9 ? "Hàng xá" : ("Máng số " + troughType);
                    return Ok(new { status = (int)ResponseType.ERROR, msg = label + " đang là máng hiện tại của xe này." });
                }

                // Trùng máng lịch sử khác của cùng xe
                if (history.Any(x => x.Id != hist.Id && x.TroughType == troughType))
                {
                    return Ok(new
                    {
                        status = (int)ResponseType.ERROR,
                        msg = "Cập nhật không thành công.Máng số " + troughType + " đã có trong lịch sử"
                    });
                }

                // Trùng máng xe khác đang giữ trên bảng chờ
                var occupying = await _vehicleInspectionRepository.GetListVehicleCarCallList(new CartoFactorySearchModel
                {
                    VehicleStatus = "0",
                    VehicleWeighingType = "0",
                    VehicleWeighedstatus = 0,
                    LoadingStatus = 0
                });
                var busyCar = occupying?.FirstOrDefault(x =>
                    x.Id != vehicleId
                    && x.TroughType == troughType
                    && x.TroughType >= 1 && x.TroughType <= 9
                    && x.VehicleTroughStatus != (int)VehicleTroughStatus.Hoan_thanh
                    && x.VehicleTroughStatus != (int)VehicleTroughStatus.Bo_Luot);
                if (busyCar != null)
                {
                    var troughLabel = troughType == 9 ? "Hàng xá" : ("Máng số " + troughType);
                    return Ok(new
                    {
                        status = (int)ResponseType.ERROR,
                        msg = troughLabel + " đang có xe " + (busyCar.VehicleNumber ?? "").Trim()
                            + ". Một máng chỉ cho phép chỉ định 1 xe."
                    });
                }

                var _UserId = 0;
                if (HttpContext.User.FindFirst(ClaimTypes.NameIdentifier) != null)
                    _UserId = Convert.ToInt32(HttpContext.User.FindFirst(ClaimTypes.NameIdentifier).Value);

                // Chỉ đổi TroughType của đúng bản ghi lịch sử — không đụng VehicleInspection.TroughType
                hist.TroughType = troughType;
                hist.UpdateBy = _UserId;
                var update = await _vehicleInspectionRepository.UpdateTroughWeight(new TroughWeight
                {
                    Id = hist.Id,
                    TroughType = troughType,
                    VehicleTroughWeight = hist.VehicleTroughWeight,
                    StartDate = hist.StartDate,
                    UpdateBy = _UserId
                });
                if (update <= 0)
                    return Ok(new { status = (int)ResponseType.ERROR, msg = "cập nhật không thành công" });

                // Không broadcast ListCarCall với detail thiếu field — FE tự reload
                return Ok(new { status = (int)ResponseType.SUCCESS, msg = "cập nhật thành công" });
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("UpdateHistoryTroughType - CarController: " + ex);
            }
            return Ok(new { status = (int)ResponseType.ERROR, msg = "cập nhật không thành công" });
        }
        public async Task<IActionResult> CancelTroughWeight(int id)
        {
            try
            {

                var detail = await _vehicleInspectionRepository.GetDetailTroughWeightById(id);
                if (detail != null)
                {
                    return Ok(new
                    {
                        status = (int)ResponseType.SUCCESS,
                        data = detail.VehicleTroughWeight,
                        msg = "Hủy thao tác thành công"
                    });
                }

            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("WeighedInput - CarController: " + ex);
            }
            return Ok(new
            {
                status = (int)ResponseType.ERROR,
                msg = "Thao tác không thành công"
            });
        }
        public async Task<IActionResult> AddOrUpdateNamePopup(int id)
        {
            if (id > 0)
            {
                ViewBag.Id = id;
                var detail = await _vehicleInspectionRepository.GetDetailtVehicleInspection(id);
                ViewBag.name = detail.CustomerName;

                return PartialView();
            }
            return PartialView();
        }
        public async Task<IActionResult> UpdateName(int id, string name = null, string VehicleNumber = null)
        {
            try
            {
                var detail = await _vehicleInspectionRepository.GetDetailtVehicleInspection(id);
                if (detail == null)
                {
                    return Ok(new
                    {
                        status = (int)ResponseType.FAILED,
                        msg = "Không tìm thấy xe"
                    });
                }

                var model = new VehicleInspectionUpdateModel();
                model.Id = id;
                if (name != null)
                    model.CustomerName = name;

                var plateChanged = false;
                string newPlate = null;
                string oldPlate = null;
                string oldAudioPath = detail.AudioPath;
                string oldAudioPathMang = detail.AudioPathMang;
                if (VehicleNumber != null)
                {
                    newPlate = (VehicleNumber ?? "").Trim().ToUpperInvariant();
                    oldPlate = (detail.VehicleNumber ?? "").Trim().ToUpperInvariant();
                    plateChanged = !string.Equals(oldPlate, newPlate, StringComparison.Ordinal);
                    model.VehicleNumber = newPlate;
                    model.UpdatedBy = GetCurrentUserId();
                }

                var Update = await _vehicleInspectionRepository.UpdateCar(model);
                if (Update > 0)
                {
                    var msg = "Cập nhật thành công";
                    var audioQueued = false;
                    if (plateChanged && !string.IsNullOrEmpty(newPlate))
                    {
                        var regen = await _plateAudioGuard.OnPlateChangedAsync(
                            id, oldPlate, newPlate, oldAudioPath, oldAudioPathMang,
                            PlateAudioGuardService.FromHttp(HttpContext));
                        msg = regen.Message;
                        audioQueued = regen.Ok;
                    }

                    return Ok(new
                    {
                        status = (int)ResponseType.SUCCESS,
                        msg,
                        data = new
                        {
                            id,
                            customerName = name,
                            vehicleNumber = newPlate ?? VehicleNumber,
                            plateChanged,
                            audioQueued
                        }
                    });
                }
                else
                {
                    return Ok(new
                    {
                        status = (int)ResponseType.FAILED,
                        msg = "Cập nhật không thành công"
                    });
                }

            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("UpdateName - CarController: " + ex);
            }
            return Ok(new
            {
                status = (int)ResponseType.FAILED,
                msg = "Cập nhật không thành công"
            });
        }
        public async Task<IActionResult> UpdateVehicleLoadTaken(int id, int vehicleloadtaken)
        {
            try
            {

                var update = await _vehicleInspectionRepository.UpdateVehicleLoadTaken(id, vehicleloadtaken);
                if (update > 0)
                {
                    return Ok(new
                    {
                        status = (int)ResponseType.SUCCESS,
                        msg = "cập nhật thành công"
                    });
                }

            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("WeighedInput - CarController: " + ex);
            }
            return Ok(new
            {
                status = (int)ResponseType.ERROR,
                msg = "cập nhật không thành công"
            });
        }
        public async Task<IActionResult> UpdateRegisteredVehicle(int id, int status, string note = null)
        {
            try
            {
                var _UserId = 0;
                if (HttpContext.User.FindFirst(ClaimTypes.NameIdentifier) != null)
                {
                    _UserId = Convert.ToInt32(HttpContext.User.FindFirst(ClaimTypes.NameIdentifier).Value);
                }
                var UpdateCar = 0;
                ViewBag.Id = id;
                ViewBag.StatusCar = 0;
                var model = new VehicleInspectionUpdateModel();
                var detail = await _vehicleInspectionRepository.GetDetailtVehicleInspection(id);
                model.Id = detail.Id;
                model.RecordNumber = detail.RecordNumber;
                model.LoadingOrder = detail.LoadingOrder;
                model.CustomerName = detail.CustomerName;
                model.VehicleNumber = detail.VehicleNumber;
                model.RegisterDateOnline = detail.RegisterDateOnline;
                model.DriverName = detail.DriverName;
                model.LicenseNumber = detail.LicenseNumber;
                model.PhoneNumber = detail.PhoneNumber;
                model.VehicleLoad = detail.VehicleLoad;
                model.VehicleStatus = detail.VehicleStatus;
                model.LoadType = detail.LoadType;
                model.IssueCreateDate = detail.IssueCreateDate;
                model.IssueUpdatedDate = detail.IssueUpdatedDate;
                model.VehicleWeighingType = detail.VehicleWeighingType;
                model.VehicleWeighingTimeComeIn = detail.VehicleWeighingTimeComeIn;
                model.VehicleWeighingTimeComeOut = detail.VehicleWeighingTimeComeOut;
                model.VehicleWeighingTimeComplete = detail.VehicleWeighingTimeComplete;
                model.TroughType = detail.TroughType;
                model.VehicleTroughTimeComeIn = detail.VehicleTroughTimeComeIn;
                model.VehicleTroughTimeComeOut = detail.VehicleTroughTimeComeOut;
                model.VehicleTroughWeight = detail.VehicleTroughWeight;
                model.VehicleTroughStatus = detail.VehicleTroughStatus;
                model.LoadingStatus = detail.LoadingStatus;
                model.VehicleWeighedstatus = detail.VehicleWeighedstatus;
                model.TimeCallVehicleTroughTimeComeIn = detail.TimeCallVehicleTroughTimeComeIn;
                model.LoadingType = detail.LoadingType;
                model.VehicleArrivalDate = detail.VehicleArrivalDate;
                model.ProcessingIsLoadingDate = detail.ProcessingIsLoadingDate;
                model.VehicleWeightMax = detail.VehicleWeightMax;
                model.VehicleLoadTaken = detail.VehicleLoadTaken;
                model.CreatedBy = _UserId;
                model.VehicleStatus = status;
                model.VehicleArrivalDate = DateTime.Now;
                model.ProtectNotes = note;
                model.TrangThai = detail.TrangThai;
                model.Rank = detail.Rank;
                model.RankName = detail.RankName;
                model.CSNotes = detail.CSNotes;
                model.CSInternalNotes = detail.CSInternalNotes;
                model.VehicleWeightIn = detail.VehicleWeightIn;
                model.VehicleWeightOut = detail.VehicleWeightOut;
                model.GoodsType = detail.GoodsType;
                var update = await _vehicleInspectionRepository.UpdateCar(model);
                if (status == (int)VehicleStatus.Da_Den_NM)
                {
                    await _hubContext.Clients.All.SendAsync("ListCartoFactory_Da_SL", detail);
                }
                else
                {
                    await _hubContext.Clients.All.SendAsync("ListCartoFactory", detail);
                }
                if (update > 0)
                {
                    return Ok(new
                    {
                        status = (int)ResponseType.SUCCESS,
                        msg = "cập nhật thành công"
                    });
                }

            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("WeighedInput - CarController: " + ex);
            }
            return Ok(new
            {
                status = (int)ResponseType.ERROR,
                msg = "cập nhật không thành công"
            });
        }
        public async Task<IActionResult> AddOrUpdateVehicleNumber(int id)
        {
            if (id > 0)
            {
                ViewBag.Id = id;
                var detail = await _vehicleInspectionRepository.GetDetailtVehicleInspection(id);
                ViewBag.vehicleNumber = detail.VehicleNumber;

                return PartialView();
            }
            return PartialView();
        }
        [HttpGet]
        public async Task<IActionResult> SuggestObd(string keyword, int? vehicleInspectionId = null)
        {
            try
            {
                // Loại mã OBD đã gắn xe khác trong ca (trước cutoff); FE còn lọc mã đã gắn trên chính xe này
                var data = await _obdConfigRepository.SuggestLatest(keyword, 20, vehicleInspectionId);
                return Ok(new
                {
                    status = (int)ResponseType.SUCCESS,
                    data = data.Select(x => new
                    {
                        obdId = x.ObdId,
                        delivery = x.DeliveryText,
                        netWeight = x.NetWeightText,
                        loadingDate = x.LoadingDateText,
                        version = x.Version
                    })
                });
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("SuggestObd - CarController: " + ex);
            }
            return Ok(new { status = (int)ResponseType.ERROR, msg = "Không tải được danh sách OBD" });
        }

        /// <summary>
        /// Gắn OBD vào xe. Nếu obdId &lt;= 0 thì tạo mới Delivery (NetWeight = 0) rồi gắn.
        /// </summary>
        [HttpPost]
        public async Task<IActionResult> AttachVehicleObd(int vehicleInspectionId, long obdId, string delivery)
        {
            try
            {
                if (vehicleInspectionId <= 0)
                {
                    return Ok(new { status = (int)ResponseType.FAILED, msg = "Bản ghi xe không hợp lệ" });
                }

                var userId = 0;
                if (HttpContext.User.FindFirst(ClaimTypes.NameIdentifier) != null)
                {
                    userId = Convert.ToInt32(HttpContext.User.FindFirst(ClaimTypes.NameIdentifier).Value);
                }

                if (obdId <= 0)
                {
                    if (!ObdValueParser.TryParseDelivery(delivery, out var deliveryValue))
                    {
                        return Ok(new { status = (int)ResponseType.FAILED, msg = $"Mã OBD không hợp lệ (chỉ gồm chữ số, tối đa {ObdValueParser.DELIVERY_MAX_LENGTH} số)" });
                    }

                    var created = await _obdConfigRepository.Insert(deliveryValue, 0, userId);
                    if (created == null || created.Result <= 0)
                    {
                        return Ok(new { status = (int)ResponseType.FAILED, msg = created?.Message ?? "Không tạo được mã OBD mới" });
                    }
                    obdId = created.ObdId;
                    delivery = deliveryValue.ToString();
                }

                var save = await _obdConfigRepository.AttachToVehicle(vehicleInspectionId, obdId, userId);
                if (save != null && save.Result > 0)
                {
                    // Ship-to Name từ OBD gắn (fallback mã)
                    string shipToParty = null, shipToPartyName = null, firstShipTo = "";
                    try
                    {
                        var links = await _obdConfigRepository.GetByVehicleIds(new[] { vehicleInspectionId });
                        var attached = links?.FirstOrDefault(x => x.ObdId == obdId)
                            ?? links?.FirstOrDefault(x => x.Delivery.ToString() == (save.Delivery > 0 ? save.Delivery.ToString() : delivery));
                        if (attached != null)
                        {
                            shipToParty = (attached.ShipToParty ?? "").Trim();
                            shipToPartyName = (attached.ShipToPartyName ?? "").Trim();
                        }
                        var firstName = links?.FirstOrDefault(x => !string.IsNullOrWhiteSpace(x.ShipToPartyName));
                        if (firstName != null)
                            firstShipTo = (firstName.ShipToPartyName ?? "").Trim();
                        else
                        {
                            var first = links?.FirstOrDefault(x => !string.IsNullOrWhiteSpace(x.ShipToParty));
                            if (first != null)
                                firstShipTo = (first.ShipToParty ?? "").Trim();
                        }
                    }
                    catch { /* ignore enrich errors */ }

                    await _hubContext.Clients.All.SendAsync("ObdListChanged");
                    return Ok(new
                    {
                        status = (int)ResponseType.SUCCESS,
                        msg = save.Message,
                        data = new
                        {
                            id = save.Id,
                            obdId = obdId,
                            delivery = save.Delivery > 0 ? save.Delivery.ToString() : delivery,
                            netWeight = save.NetWeight.ToString("#,##0.###", System.Globalization.CultureInfo.InvariantCulture),
                            shipToParty,
                            shipToPartyName,
                            firstShipTo
                        }
                    });
                }
                return Ok(new { status = (int)ResponseType.FAILED, msg = save?.Message ?? "Gắn OBD không thành công" });
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("AttachVehicleObd - CarController: " + ex);
            }
            return Ok(new { status = (int)ResponseType.ERROR, msg = "Đã có lỗi xảy ra, vui lòng liên hệ IT" });
        }

        [HttpPost]
        public async Task<IActionResult> DetachVehicleObd(int vehicleInspectionId, long obdId)
        {
            try
            {
                if (vehicleInspectionId <= 0 || obdId <= 0)
                {
                    return Ok(new { status = (int)ResponseType.FAILED, msg = "Tham số không hợp lệ" });
                }

                var save = await _obdConfigRepository.DetachFromVehicle(vehicleInspectionId, obdId);
                if (save != null && save.Result > 0)
                {
                    string firstShipTo = "";
                    try
                    {
                        var links = await _obdConfigRepository.GetByVehicleIds(new[] { vehicleInspectionId });
                        var firstName = links?.FirstOrDefault(x => !string.IsNullOrWhiteSpace(x.ShipToPartyName));
                        if (firstName != null)
                            firstShipTo = (firstName.ShipToPartyName ?? "").Trim();
                        else
                        {
                            var first = links?.FirstOrDefault(x => !string.IsNullOrWhiteSpace(x.ShipToParty));
                            if (first != null)
                                firstShipTo = (first.ShipToParty ?? "").Trim();
                        }
                    }
                    catch { /* ignore */ }

                    await _hubContext.Clients.All.SendAsync("ObdListChanged");
                    return Ok(new { status = (int)ResponseType.SUCCESS, msg = save.Message, data = new { firstShipTo } });
                }
                return Ok(new { status = (int)ResponseType.FAILED, msg = save?.Message ?? "Gỡ OBD không thành công" });
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("DetachVehicleObd - CarController: " + ex);
            }
            return Ok(new { status = (int)ResponseType.ERROR, msg = "Đã có lỗi xảy ra, vui lòng liên hệ IT" });
        }

        [HttpPost]
        public async Task<IActionResult> ExportExcel()
        {
            try
            {
                var SearchModel = new CartoFactorySearchModel();
                int _UserId = 0;
                if (HttpContext.User.FindFirst(ClaimTypes.NameIdentifier) != null)
                {
                    _UserId = Convert.ToInt32(HttpContext.User.FindFirst(ClaimTypes.NameIdentifier).Value);
                }
                string _FileName = StringHelpers.GenFileName("Danh sách đơn hàng", _UserId, "xlsx");
                string _UploadFolder = @"Template\Export";
                string _UploadDirectory = Path.Combine(_WebHostEnvironment.WebRootPath, _UploadFolder);

                if (!Directory.Exists(_UploadDirectory))
                {
                    Directory.CreateDirectory(_UploadDirectory);
                }
                //delete all file in folder before export
                try
                {
                    System.IO.DirectoryInfo di = new DirectoryInfo(_UploadDirectory);
                    foreach (FileInfo file in di.GetFiles())
                    {
                        file.Delete();
                    }
                }
                catch
                {
                }
                string FilePath = Path.Combine(_UploadDirectory, _FileName);

                var rsPath = await _vehicleInspectionRepository.ExportDeposit(SearchModel, FilePath);

                if (!string.IsNullOrEmpty(rsPath))
                {
                    return new JsonResult(new
                    {
                        isSuccess = true,
                        message = "Xuất dữ liệu thành công",
                        path = "/" + _UploadFolder + "/" + _FileName
                    });
                }
                else
                {
                    return new JsonResult(new
                    {
                        isSuccess = false,
                        message = "Xuất dữ liệu thất bại"
                    });
                }
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("ExportExcel - OrderController: " + ex);
                return new JsonResult(new
                {
                    isSuccess = false,
                    message = ex.Message.ToString()
                });
            }
        }
        // Bug 39: API SKU đã gỡ — Hàng bao/xá đều nhập VehicleWeightIn

        public async Task<IActionResult> UpdateVehicleWeightIn(int id, int VehicleWeightIn)
        {
            try
            {
                var _UserId = 0;
                if (HttpContext.User.FindFirst(ClaimTypes.NameIdentifier) != null)
                {
                    _UserId = Convert.ToInt32(HttpContext.User.FindFirst(ClaimTypes.NameIdentifier).Value);
                }
                var model = new VehicleInspectionUpdateModel();
                model.Id = id;
                model.VehicleWeightIn = VehicleWeightIn;
                model.UpdatedBy = _UserId;

                var update = await _vehicleInspectionRepository.UpdateCar(model);
                if (update > 0)
                {
                    return Ok(new
                    {
                        status = (int)ResponseType.SUCCESS,
                        msg = "cập nhật thành công"
                    });
                }

            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("WeighedInput - CarController: " + ex);
            }
            return Ok(new
            {
                status = (int)ResponseType.ERROR,
                msg = "cập nhật không thành công"
            });
        }
        public async Task<IActionResult> UpdateVehicleWeightOut(int id, int VehicleWeightOut)
        {
            try
            {
                var _UserId = 0;
                if (HttpContext.User.FindFirst(ClaimTypes.NameIdentifier) != null)
                {
                    _UserId = Convert.ToInt32(HttpContext.User.FindFirst(ClaimTypes.NameIdentifier).Value);
                }
                var model = new VehicleInspectionUpdateModel();
                model.Id = id;
                model.VehicleWeightOut = VehicleWeightOut;
                model.UpdatedBy = _UserId;

                var update = await _vehicleInspectionRepository.UpdateCar(model);
                if (update > 0)
                {
                    return Ok(new
                    {
                        status = (int)ResponseType.SUCCESS,
                        msg = "cập nhật thành công"
                    });
                }

            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("WeighedInput - CarController: " + ex);
            }
            return Ok(new
            {
                status = (int)ResponseType.ERROR,
                msg = "cập nhật không thành công"
            });
        }

        [HttpPost]
        public async Task<IActionResult> UpdateNetWeightRepeatTruck(int id, decimal? netWeightRepeat, decimal? netWeightTruck)
        {
            try
            {
                if (id <= 0)
                    return Ok(new { status = (int)ResponseType.FAILED, msg = "Giá trị không hợp lệ" });

                var _UserId = 0;
                if (HttpContext.User.FindFirst(ClaimTypes.NameIdentifier) != null)
                    _UserId = Convert.ToInt32(HttpContext.User.FindFirst(ClaimTypes.NameIdentifier).Value);

                var update = await _vehicleInspectionRepository.UpdateNetWeightRepeatTruck(id, netWeightRepeat, netWeightTruck, _UserId);
                if (update > 0)
                    return Ok(new { status = (int)ResponseType.SUCCESS, msg = "cập nhật thành công" });
                return Ok(new { status = (int)ResponseType.FAILED, msg = "cập nhật không thành công" });
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("UpdateNetWeightRepeatTruck - CarController: " + ex);
            }
            return Ok(new { status = (int)ResponseType.ERROR, msg = "cập nhật không thành công" });
        }

        /// <summary>B6: thêm 1 dòng multi-weight (1=Out, 2=Repete, 3=Xe tải).</summary>
        [HttpPost]
        public async Task<IActionResult> InsertMultiWeight(int vehicleInspectionId, byte weightKind, decimal weight)
        {
            try
            {
                if (vehicleInspectionId <= 0 || weightKind < 1 || weightKind > 3 || weight < 0)
                    return Ok(new { status = (int)ResponseType.FAILED, msg = "Giá trị không hợp lệ" });

                var _UserId = 0;
                if (HttpContext.User.FindFirst(ClaimTypes.NameIdentifier) != null)
                    _UserId = Convert.ToInt32(HttpContext.User.FindFirst(ClaimTypes.NameIdentifier).Value);

                var row = await _vehicleInspectionRepository.InsertMultiWeight(vehicleInspectionId, weightKind, weight, _UserId);
                if (row != null && row.Id > 0)
                {
                    return Ok(new
                    {
                        status = (int)ResponseType.SUCCESS,
                        msg = "cập nhật thành công",
                        data = new
                        {
                            id = row.Id,
                            vehicleInspectionId = row.VehicleInspectionId,
                            weightKind = row.WeightKind,
                            lineNo = row.LineNo,
                            weight = row.Weight,
                            parentSum = row.ParentSum
                        }
                    });
                }
                return Ok(new { status = (int)ResponseType.FAILED, msg = "cập nhật không thành công" });
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("InsertMultiWeight - CarController: " + ex);
            }
            return Ok(new { status = (int)ResponseType.ERROR, msg = "cập nhật không thành công" });
        }

        [HttpPost]
        public async Task<IActionResult> UpdateMultiWeight(long id, decimal weight)
        {
            try
            {
                if (id <= 0 || weight < 0)
                    return Ok(new { status = (int)ResponseType.FAILED, msg = "Giá trị không hợp lệ" });

                var _UserId = 0;
                if (HttpContext.User.FindFirst(ClaimTypes.NameIdentifier) != null)
                    _UserId = Convert.ToInt32(HttpContext.User.FindFirst(ClaimTypes.NameIdentifier).Value);

                var (result, vehicleId, kind, parentSum) = await _vehicleInspectionRepository.UpdateMultiWeight(id, weight, _UserId);
                if (result > 0)
                {
                    return Ok(new
                    {
                        status = (int)ResponseType.SUCCESS,
                        msg = "cập nhật thành công",
                        data = new { vehicleInspectionId = vehicleId, weightKind = kind, parentSum }
                    });
                }
                return Ok(new { status = (int)ResponseType.FAILED, msg = "cập nhật không thành công" });
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("UpdateMultiWeight - CarController: " + ex);
            }
            return Ok(new { status = (int)ResponseType.ERROR, msg = "cập nhật không thành công" });
        }

        [HttpPost]
        public async Task<IActionResult> DeleteMultiWeight(long id)
        {
            try
            {
                if (id <= 0)
                    return Ok(new { status = (int)ResponseType.FAILED, msg = "Giá trị không hợp lệ" });

                var (result, vehicleId, kind, parentSum) = await _vehicleInspectionRepository.DeleteMultiWeight(id);
                if (result > 0)
                {
                    return Ok(new
                    {
                        status = (int)ResponseType.SUCCESS,
                        msg = "cập nhật thành công",
                        data = new { vehicleInspectionId = vehicleId, weightKind = kind, parentSum }
                    });
                }
                return Ok(new { status = (int)ResponseType.FAILED, msg = "cập nhật không thành công" });
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("DeleteMultiWeight - CarController: " + ex);
            }
            return Ok(new { status = (int)ResponseType.ERROR, msg = "cập nhật không thành công" });
        }

        [HttpPost]
        public async Task<IActionResult> UpdateDiffClassify(int id, int diffClassify)
        {
            try
            {
                if (id <= 0 || diffClassify <= 0)
                    return Ok(new { status = (int)ResponseType.FAILED, msg = "Giá trị không hợp lệ" });

                var update = await _vehicleInspectionRepository.UpdateDiffClassify(id, diffClassify);
                if (update > 0)
                    return Ok(new { status = (int)ResponseType.SUCCESS, msg = "cập nhật thành công" });
                return Ok(new { status = (int)ResponseType.FAILED, msg = "cập nhật không thành công" });
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("UpdateDiffClassify - CarController: " + ex);
            }
            return Ok(new { status = (int)ResponseType.ERROR, msg = "cập nhật không thành công" });
        }
    }
}
