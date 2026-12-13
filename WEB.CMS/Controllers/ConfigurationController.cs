using Microsoft.AspNetCore.Mvc;
using Repositories.IRepositories;
using System.Globalization;
using Utilities;
using Utilities.Contants;
using WEB.CMS.Customize;
using WEB.CMS.Services;

namespace WEB.CMS.Controllers
{
    [CustomAuthorize]
    public class ConfigurationController : Controller
    {
        private readonly IAllCodeRepository _allCodeRepository;

        private readonly IConfiguration _configuration;
        private readonly RedisConn _redisService;
        public ConfigurationController( IConfiguration configuration, IAllCodeRepository allCodeRepository, RedisConn redisService)
        {
            _configuration = configuration;
            _allCodeRepository = allCodeRepository;
            _redisService = redisService;
        }
        public async Task<IActionResult> Index()
        {
            var TIME_RESET = await _allCodeRepository.GetListSortByName(AllCodeType.TIME_RESET);
            ViewBag.TIME_RESET = TIME_RESET;
            ViewBag.WEIGHT_RATIO = await _allCodeRepository.EnsureVehicleWeightMaxRatio();
            ViewBag.WEIGHT_RATIO_VALUE = await _allCodeRepository.GetVehicleWeightMaxRatio();
            ViewBag.DATE_FORMAT_ROW = await _allCodeRepository.EnsureDateDisplayFormat();
            ViewBag.DATE_FORMAT = await _allCodeRepository.GetDateDisplayFormat();
            return View();
        }

        public async Task<IActionResult> SetupDateFormat(int id, string format)
        {
            try
            {
                var pattern = CmsDateDisplay.Normalize(format);
                if (id <= 0)
                {
                    var row = await _allCodeRepository.EnsureDateDisplayFormat();
                    id = row?.Id ?? 0;
                }
                var update = await _allCodeRepository.UpdateDateDisplayFormat(id, pattern);
                if (update > 0)
                {
                    return Ok(new
                    {
                        status = (int)ResponseType.SUCCESS,
                        msg = "Cập nhật format ngày thành công",
                        format = pattern
                    });
                }
                return Ok(new
                {
                    status = (int)ResponseType.FAILED,
                    msg = "Cập nhật thất bại!"
                });
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("SetupDateFormat - ConfigurationController: " + ex);
                return Ok(new
                {
                    status = (int)ResponseType.FAILED,
                    msg = "Cập nhật thất bại!"
                });
            }
        }

        /// <summary>API nhẹ cho Layout / FE lấy format ngày hiện tại.</summary>
        [HttpGet]
        public async Task<IActionResult> GetDateFormat()
        {
            var format = await _allCodeRepository.GetDateDisplayFormat();
            return Ok(new { status = (int)ResponseType.SUCCESS, format });
        }

        public async Task<IActionResult> SetupWeightRatio(int id, string ratio)
        {
            try
            {
                if (!decimal.TryParse(ratio, NumberStyles.Any, CultureInfo.InvariantCulture, out var value)
                    && !decimal.TryParse(ratio, NumberStyles.Any, CultureInfo.GetCultureInfo("vi-VN"), out value))
                {
                    return Ok(new
                    {
                        status = (int)ResponseType.FAILED,
                        msg = "Hệ số không hợp lệ."
                    });
                }
                if (value <= 0 || value > 10)
                {
                    return Ok(new
                    {
                        status = (int)ResponseType.FAILED,
                        msg = "Hệ số phải lớn hơn 0 và không quá 10."
                    });
                }

                if (id <= 0)
                {
                    var row = await _allCodeRepository.EnsureVehicleWeightMaxRatio();
                    id = row?.Id ?? 0;
                }

                var update = await _allCodeRepository.UpdateVehicleWeightMaxRatio(id, value);
                if (update > 0)
                {
                    return Ok(new
                    {
                        status = (int)ResponseType.SUCCESS,
                        msg = "Cập nhật hệ số thành công"
                    });
                }
                return Ok(new
                {
                    status = (int)ResponseType.FAILED,
                    msg = "Cập nhật thất bại!"
                });
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("SetupWeightRatio - ConfigurationController: " + ex);
                return Ok(new
                {
                    status = (int)ResponseType.FAILED,
                    msg = "Cập nhật thất bại!"
                });
            }
        }
        public async Task<IActionResult> Setup(string time,int id)
        {
            
            try
            {
                var date_time = DateUtil.StringToDateTime( DateTime.Now.ToString("dd/MM/yyyy")+" "+ time+":00");
                if (date_time.Value < DateTime.Now)
                {
                    // ❌ nhỏ hơn giờ hiện tại
                    return Ok(new
                    {
                        status = (int)ResponseType.FAILED,
                        msg = "Không thể cập nhật. Vui lòng chọn thời gian loading lớn hơn thời gian hiện tại."
                    });
                }
                var update = await _allCodeRepository.UpdateResetTime(id, date_time);

                if (update > 0)
                {
                    _redisService.checkTime(date_time);
                    return Ok(new
                    {
                        status = (int)ResponseType.SUCCESS,
                        msg = "cập nhật thành công"
                    });
                }
                else
                {
                    return Ok(new
                    {
                        status = (int)ResponseType.FAILED,
                        msg = "Cập nhật thất bại!"
                    });
                }
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("Setup - ConfigurationController: " + ex);
                return Ok(new
                {
                    status = (int)ResponseType.FAILED,
                    msg = "Cập nhật thất bại!"
                });
            }
        }
    }
}
