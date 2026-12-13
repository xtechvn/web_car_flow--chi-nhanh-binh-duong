using Entities.Models;
using Entities.ViewModels;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.SignalR;
using Repositories.IRepositories;
using Repositories.Repositories;
using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Security.Claims;
using System.Threading.Tasks;
using Utilities;
using Utilities.Contants;
using WEB.CMS.Customize;
using WEB.CMS.Services;

namespace WEB.CMS.Controllers
{
    [CustomAuthorize]
    public class InspectionController : Controller
    {
        private const long ImportMaxFileSize = 5 * 1024 * 1024;
        private readonly IInspectionRepository _inspectionRepository;
        private readonly IAllCodeRepository _allCodeRepository;
        private readonly IConfiguration _configuration;
        private readonly IWebHostEnvironment _webHostEnvironment;
        private readonly IHubContext<CarHub> _hubContext;

        public InspectionController(
            IConfiguration configuration,
            IInspectionRepository inspectionRepository,
            IAllCodeRepository allCodeRepository,
            IWebHostEnvironment webHostEnvironment,
            IHubContext<CarHub> hubContext)
        {
            _configuration = configuration;
            _inspectionRepository = inspectionRepository;
            _allCodeRepository = allCodeRepository;
            _webHostEnvironment = webHostEnvironment;
            _hubContext = hubContext;
        }
        public IActionResult Index()
        {
            return View();
        }
        public async Task<IActionResult> GetListInspection(InspectionSearchModel searchModel)
        {
            try
            {
                searchModel ??= new InspectionSearchModel();
                var data = await _inspectionRepository.GetListInspection(searchModel) ?? new System.Collections.Generic.List<InspectionModel>();
                var recent = ParseRecentPlates(searchModel.RecentPlates);
                var recentSet = new System.Collections.Generic.HashSet<string>(recent, System.StringComparer.OrdinalIgnoreCase);

                foreach (var item in data)
                {
                    var plate = InspectionRepositoryNormalize(item.VehicleNumber);
                    item.IsNew = plate.Length > 0 && recentSet.Contains(plate);
                }

                var used = new System.Collections.Generic.HashSet<int>();
                var recentRows = new System.Collections.Generic.List<InspectionModel>();
                foreach (var plate in recent)
                {
                    var row = data.FirstOrDefault(x =>
                        InspectionRepositoryNormalize(x.VehicleNumber) == plate && used.Add(x.Id));
                    if (row != null) recentRows.Add(row);
                }
                var rest = data.Where(x => !used.Contains(x.Id)).OrderByDescending(x => x.Id).ToList();
                var ordered = recentRows.Concat(rest).ToList();

                int pageSize = searchModel.PageSize == 50 || searchModel.PageSize == 100 ? searchModel.PageSize : 20;
                int total = ordered.Count;
                int totalPage = total == 0 ? 1 : (int)Math.Ceiling(total / (double)pageSize);
                int pageIndex = searchModel.PageIndex < 1 ? 1 : Math.Min(searchModel.PageIndex, totalPage);
                var page = ordered.Skip((pageIndex - 1) * pageSize).Take(pageSize).ToList();

                ViewBag.PageIndex = pageIndex;
                ViewBag.PageSize = pageSize;
                ViewBag.TotalRow = total;
                return PartialView(page);
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("GetListInspection - InspectionController: " + ex);
            }

            ViewBag.PageIndex = 1;
            ViewBag.PageSize = 20;
            ViewBag.TotalRow = 0;
            return PartialView();
        }
        public async Task<IActionResult> AddOrUpdate(int id, string vehicleNumber = null)
        {
            ViewBag.WeightMaxRatio = await _allCodeRepository.GetVehicleWeightMaxRatio();
            // Từ B2: truyền biển số xe → bind sẵn + khóa không cho sửa
            var prefill = (vehicleNumber ?? "").Trim();
            ViewBag.PrefillPlate = prefill;
            ViewBag.LockPlate = !string.IsNullOrEmpty(prefill);
            if (id > 0)
            {
                ViewBag.Id = id;
                ViewBag.LockPlate = true; // Edit luôn khóa biển số
                var detail = await _inspectionRepository.GetDetailInspectionById(id);
                return PartialView(detail);
            }
            return PartialView();
        }
        public async Task<IActionResult> SetUp(Inspection model)
        {
            try
            {
                if (model != null)
                {
                    // #38: E/G → J/K (K = J × 1.097); không dùng ratio cấu hình cũ
                    if (model.KlccWeight == null && model.VehicleWeight.HasValue)
                        model.KlccWeight = model.VehicleWeight;
                    if (model.TrailerWeight == null)
                        model.TrailerWeight = 0m;
                    Repositories.Repositories.InspectionRepository.ApplyEgJkFormula(model);
                    if (!string.IsNullOrWhiteSpace(model.VehicleNumber))
                    {
                        model.VehicleNumber = InspectionRepositoryNormalize(model.VehicleNumber);
                    }
                }

                if (model != null && model.Id == 0)
                {
                    var checkVehicleNumber = await _inspectionRepository.CheckVehicleNumber(model.VehicleNumber);
                    if (checkVehicleNumber != null)
                    {
                        return Ok(new
                        {
                            status = (int)ResponseType.FAILED,
                            msg = "Biển số xe đã tồn tại, Vui lòng kiểm tra lại"
                        });
                    }
                    var Insert = await _inspectionRepository.InsertInspection(model);
                    if (Insert > 0)
                    {
                        if (model.Id <= 0) model.Id = Insert;
                        await BroadcastInspectionUpdatedAsync(model);
                        return Ok(new
                        {
                            status = (int)ResponseType.SUCCESS,
                            msg = "Thêm mới thành công"
                        });
                    }
                    else
                    {
                        return Ok(new
                        {
                            status = (int)ResponseType.FAILED,
                            msg = "Thêm mới không thành công"
                        });
                    }


                }
                else
                {
                    var update = await _inspectionRepository.UpdateInspection(model);
                    if (update > 0)
                    {
                        await BroadcastInspectionUpdatedAsync(model);
                        return Ok(new
                        {
                            status = (int)ResponseType.SUCCESS,
                            msg = "Cập nhật thành công"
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

            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("SetUp - InspectionController: " + ex);
            }
            return Ok(new
            {
                status = (int)ResponseType.FAILED,
                msg = "Đã có lỗi xảy ra, Vui lòng liên hệ IT"
            });
        }

        [HttpGet]
        public IActionResult DownloadTemplate()
        {
            var bytes = _inspectionRepository.BuildImportTemplate();
            return File(bytes, "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", "Mau_import_dang_kiem.xlsx");
        }

        [HttpPost]
        [RequestSizeLimit(ImportMaxFileSize + 1024 * 1024)]
        public async Task<IActionResult> Import(IFormFile file)
        {
            try
            {
                if (file == null || file.Length == 0)
                {
                    return Ok(new
                    {
                        status = (int)ResponseType.FAILED,
                        msg = "Vui lòng chọn file Excel cần import.",
                        errors = new[] { TemplateHint() }
                    });
                }
                if (!string.Equals(Path.GetExtension(file.FileName), ".xlsx", StringComparison.OrdinalIgnoreCase))
                {
                    return Ok(new
                    {
                        status = (int)ResponseType.FAILED,
                        msg = "Chỉ hỗ trợ file Excel định dạng .xlsx.",
                        errors = new[] { TemplateHint() }
                    });
                }
                if (file.Length > ImportMaxFileSize)
                {
                    return Ok(new
                    {
                        status = (int)ResponseType.FAILED,
                        msg = "File vượt quá dung lượng cho phép 5MB.",
                        errors = new[] { TemplateHint() }
                    });
                }

                var ratio = await _allCodeRepository.GetVehicleWeightMaxRatio();
                InspectionImportResult importResult;
                using (var ms = new MemoryStream())
                {
                    await file.CopyToAsync(ms);
                    ms.Position = 0;
                    importResult = await _inspectionRepository.ImportExcel(ms, ratio);
                }

                if (importResult == null || !importResult.IsValid)
                {
                    var errors = importResult?.Errors ?? new System.Collections.Generic.List<string> { "Không đọc được file." };
                    if (!errors.Any(e => e.IndexOf("template", StringComparison.OrdinalIgnoreCase) >= 0
                        || e.IndexOf("cột", StringComparison.OrdinalIgnoreCase) >= 0))
                    {
                        errors.Add(TemplateHint());
                    }
                    return Ok(new
                    {
                        status = (int)ResponseType.FAILED,
                        msg = errors.FirstOrDefault() ?? "File import không hợp lệ.",
                        errors
                    });
                }

                var msg = $"Import thành công: thêm mới {importResult.Inserted}, cập nhật {importResult.Updated}.";
                await BroadcastInspectionPlatesAsync(importResult.TouchedPlates);
                return Ok(new
                {
                    status = (int)ResponseType.SUCCESS,
                    msg,
                    inserted = importResult.Inserted,
                    updated = importResult.Updated,
                    insertedPlates = importResult.InsertedPlates,
                    updatedPlates = importResult.UpdatedPlates,
                    touchedPlates = importResult.TouchedPlates
                });
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("Import - InspectionController: " + ex);
            }
            return Ok(new
            {
                status = (int)ResponseType.ERROR,
                msg = "Đã có lỗi xảy ra, vui lòng liên hệ IT",
                errors = new[] { TemplateHint() }
            });
        }

        [HttpPost]
        public async Task<IActionResult> ExportExcel(InspectionSearchModel searchModel)
        {
            try
            {
                int userId = 0;
                if (HttpContext.User.FindFirst(ClaimTypes.NameIdentifier) != null)
                {
                    userId = Convert.ToInt32(HttpContext.User.FindFirst(ClaimTypes.NameIdentifier).Value);
                }
                string fileName = StringHelpers.GenFileName("Danh_sach_dang_kiem", userId, "xlsx");
                string uploadFolder = @"Template\Export";
                string uploadDirectory = Path.Combine(_webHostEnvironment.WebRootPath, uploadFolder);
                if (!Directory.Exists(uploadDirectory))
                {
                    Directory.CreateDirectory(uploadDirectory);
                }
                string filePath = Path.Combine(uploadDirectory, fileName);
                var rsPath = await _inspectionRepository.ExportExcel(searchModel ?? new InspectionSearchModel(), filePath);
                if (!string.IsNullOrEmpty(rsPath))
                {
                    return new JsonResult(new
                    {
                        isSuccess = true,
                        message = "Xuất dữ liệu thành công",
                        path = "/" + uploadFolder.Replace("\\", "/") + "/" + fileName
                    });
                }
                return new JsonResult(new { isSuccess = false, message = "Xuất dữ liệu thất bại" });
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("ExportExcel - InspectionController: " + ex);
                return new JsonResult(new { isSuccess = false, message = "Xuất dữ liệu thất bại" });
            }
        }

        private static string TemplateHint()
        {
            return "Hàng 1 bắt buộc: STT, bien-so-xe, so-khung-xe-6-ky-tu, ngay-het-han-dang-kiem-xe, "
                + "klcc-xe-tai-hoac-kl-keo-theo, bien-so-ro-mooc, kl-ban-than-ro-mooc, "
                + "so-khung-ro-mooc-6-ky-tu, ngay-het-han-dang-kiem-ro-mooc. "
                + "J/K không import (J=E−G nếu G≠0 else E; K=J×1.097). Ngày dd/MM/yyyy. Tải file mẫu rồi điền từ hàng 2.";
        }

        private static string InspectionRepositoryNormalize(string value)
        {
            return Repositories.Repositories.InspectionRepository.NormalizePlate(value);
        }

        private static System.Collections.Generic.List<string> ParseRecentPlates(string raw)
        {
            if (string.IsNullOrWhiteSpace(raw))
                return new System.Collections.Generic.List<string>();
            return raw.Split(new[] { ',', ';' }, StringSplitOptions.RemoveEmptyEntries)
                .Select(InspectionRepositoryNormalize)
                .Where(x => x.Length > 0)
                .Distinct(StringComparer.OrdinalIgnoreCase)
                .ToList();
        }

        private async Task BroadcastInspectionUpdatedAsync(Inspection model)
        {
            try
            {
                var payload = InspectionRepository.BuildRealtimePayload(model);
                if (payload == null || string.IsNullOrWhiteSpace(payload.PlateKey)) return;
                await _hubContext.Clients.All.SendAsync("InspectionUpdated", payload);
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("BroadcastInspectionUpdatedAsync - InspectionController: " + ex.Message);
            }
        }

        private async Task BroadcastInspectionPlatesAsync(IEnumerable<string> plates)
        {
            if (plates == null) return;
            foreach (var plate in plates.Where(p => !string.IsNullOrWhiteSpace(p)).Distinct(StringComparer.OrdinalIgnoreCase))
            {
                try
                {
                    var row = await _inspectionRepository.CheckVehicleNumber(plate);
                    if (row == null) continue;
                    await BroadcastInspectionUpdatedAsync(row);
                }
                catch (Exception ex)
                {
                    LogHelper.InsertLogTelegram("BroadcastInspectionPlatesAsync - InspectionController: " + plate + " - " + ex.Message);
                }
            }
        }
    }
}
