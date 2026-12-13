using Microsoft.AspNetCore.Mvc;
using Utilities;
using Utilities.Contants;
using WEB.CMS.Customize;
using WEB.CMS.Services;

namespace WEB.CMS.Controllers
{
    /// <summary>
    /// Xe đăng ký có trong MongoDB nhưng chưa vào SQL: đếm (icon nhấp nháy), xem danh sách (lightbox) và đẩy lại.
    /// </summary>
    [CustomAuthorize]
    public class RegistrationRecoveryController : Controller
    {
        private readonly RegistrationRecoveryService _recoveryService;

        public RegistrationRecoveryController(RegistrationRecoveryService recoveryService)
        {
            _recoveryService = recoveryService;
        }

        [HttpGet]
        public async Task<IActionResult> Count()
        {
            try
            {
                var missing = await _recoveryService.GetMissingAsync();
                return Ok(new { status = (int)ResponseType.SUCCESS, count = missing.Count });
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("Count - RegistrationRecoveryController: " + ex);
                return Ok(new { status = (int)ResponseType.ERROR, count = 0 });
            }
        }

        [HttpPost]
        public async Task<IActionResult> Popup()
        {
            try
            {
                ViewBag.Period = await _recoveryService.GetCurrentPeriodAsync();
                var missing = await _recoveryService.GetMissingAsync();
                return PartialView(missing);
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("Popup - RegistrationRecoveryController: " + ex);
                ViewBag.Error = "Không tải được danh sách xe cần đồng bộ. Vui lòng thử lại.";
                return PartialView(new List<MissingRegistration>());
            }
        }

        [HttpPost]
        public async Task<IActionResult> Push(List<string> ids)
        {
            try
            {
                if (ids == null || ids.Count == 0)
                {
                    return Ok(new { status = (int)ResponseType.FAILED, msg = "Vui lòng chọn ít nhất một xe để đồng bộ." });
                }

                var result = await _recoveryService.PushAsync(ids);
                var msg = $"Đã đồng bộ {result.Pushed} xe vào danh sách.";
                if (result.AudioQueuedOk > 0)
                    msg += $" Đã gửi tạo loa cho {result.AudioQueuedOk} xe (nếu còn thiếu).";
                if (result.AudioReusedOrPresent > 0)
                    msg += $" {result.AudioReusedOrPresent} xe đã có file loa sẵn.";
                if (result.AudioQueueFailed > 0)
                    msg += $" {result.AudioQueueFailed} xe đồng bộ OK nhưng gửi tạo loa thất bại — hãy bấm gen lại loa.";
                if (result.Skipped > 0) msg += $" {result.Skipped} xe đã có sẵn nên bỏ qua.";
                if (result.Failed.Count > 0) msg += " Lỗi: " + string.Join(", ", result.Failed) + ".";

                return Ok(new
                {
                    status = result.Failed.Count > 0 || result.AudioQueueFailed > 0
                        ? (int)ResponseType.FAILED
                        : (int)ResponseType.SUCCESS,
                    msg,
                    pushed = result.Pushed,
                    skipped = result.Skipped,
                    audioQueuedOk = result.AudioQueuedOk,
                    audioQueueFailed = result.AudioQueueFailed,
                    audioReusedOrPresent = result.AudioReusedOrPresent,
                    failed = result.Failed,
                    remaining = result.Remaining
                });
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("Push - RegistrationRecoveryController: " + ex);
                return Ok(new { status = (int)ResponseType.ERROR, msg = "Lỗi hệ thống, vui lòng thử lại." });
            }
        }
    }
}
