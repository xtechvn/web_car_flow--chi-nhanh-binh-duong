using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using WEB.CMS.Chatbot.Auth;
using WEB.CMS.Chatbot.Models;
using WEB.CMS.Chatbot.Services;

namespace WEB.CMS.Controllers.API.Chatbot
{
    /// <summary>API đọc nội bộ / nhân viên (scope read).</summary>
    [ApiController]
    [AllowAnonymous]
    [Route("api/chatbot")]
    [Produces("application/json")]
    public class ChatbotOpsController : ControllerBase
    {
        private readonly ChatbotOpsQueryService _query;
        private readonly ChatbotAuditLogger _audit;
        private readonly ILogger<ChatbotOpsController> _logger;

        public ChatbotOpsController(
            ChatbotOpsQueryService query,
            ChatbotAuditLogger audit,
            ILogger<ChatbotOpsController> logger)
        {
            _query = query;
            _audit = audit;
            _logger = logger;
        }

        [HttpGet("troughs/board")]
        [ChatbotApiKey(ChatbotPermission.Read)]
        public async Task<ActionResult<ChatbotApiEnvelope<ChatbotTroughBoardDto>>> TroughsBoard(CancellationToken ct)
        {
            var sw = ChatbotAuditLogger.StartTimer();
            try
            {
                var (data, rows) = await _query.GetTroughsBoardAsync(ct);
                _audit.LogApiCall(HttpContext, "GET troughs/board", sw.ElapsedMilliseconds, rows, true);
                return Ok(ChatbotApiEnvelope<ChatbotTroughBoardDto>.Ok(data));
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Chatbot troughs/board failed");
                _audit.LogApiCall(HttpContext, "GET troughs/board", sw.ElapsedMilliseconds, 0, false, "SERVER_ERROR");
                return StatusCode(500, ChatbotApiEnvelope<object>.Fail("Lỗi hệ thống", "SERVER_ERROR"));
            }
        }

        [HttpGet("weighing/exceptions")]
        [ChatbotApiKey(ChatbotPermission.Read)]
        public async Task<ActionResult<ChatbotApiEnvelope<IReadOnlyList<ChatbotWeighingExceptionDto>>>> WeighingExceptions(
            [FromQuery] DateTime? date,
            CancellationToken ct)
        {
            var sw = ChatbotAuditLogger.StartTimer();
            try
            {
                var (data, rows) = await _query.GetWeighingExceptionsAsync(date, ct);
                _audit.LogApiCall(HttpContext, "GET weighing/exceptions", sw.ElapsedMilliseconds, rows, true);
                return Ok(ChatbotApiEnvelope<IReadOnlyList<ChatbotWeighingExceptionDto>>.Ok(data));
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Chatbot weighing/exceptions failed");
                _audit.LogApiCall(HttpContext, "GET weighing/exceptions", sw.ElapsedMilliseconds, 0, false, "SERVER_ERROR");
                return StatusCode(500, ChatbotApiEnvelope<object>.Fail("Lỗi hệ thống", "SERVER_ERROR"));
            }
        }

        [HttpGet("inspections/expiring")]
        [ChatbotApiKey(ChatbotPermission.Read)]
        public async Task<ActionResult<ChatbotApiEnvelope<IReadOnlyList<ChatbotInspectionExpiringDto>>>> InspectionsExpiring(
            [FromQuery] int days = 7,
            CancellationToken ct = default)
        {
            var sw = ChatbotAuditLogger.StartTimer();
            try
            {
                var (data, rows) = await _query.GetInspectionsExpiringAsync(days, ct);
                _audit.LogApiCall(HttpContext, "GET inspections/expiring", sw.ElapsedMilliseconds, rows, true);
                return Ok(ChatbotApiEnvelope<IReadOnlyList<ChatbotInspectionExpiringDto>>.Ok(data));
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Chatbot inspections/expiring failed");
                _audit.LogApiCall(HttpContext, "GET inspections/expiring", sw.ElapsedMilliseconds, 0, false, "SERVER_ERROR");
                return StatusCode(500, ChatbotApiEnvelope<object>.Fail("Lỗi hệ thống", "SERVER_ERROR"));
            }
        }

        [HttpGet("obd/daily")]
        [ChatbotApiKey(ChatbotPermission.Read)]
        public async Task<ActionResult<ChatbotApiEnvelope<ChatbotObdDailyDto>>> ObdDaily(
            [FromQuery] DateTime? date,
            CancellationToken ct)
        {
            var sw = ChatbotAuditLogger.StartTimer();
            try
            {
                var (data, rows) = await _query.GetObdDailyAsync(date, ct);
                _audit.LogApiCall(HttpContext, "GET obd/daily", sw.ElapsedMilliseconds, rows, true);
                return Ok(ChatbotApiEnvelope<ChatbotObdDailyDto>.Ok(data));
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Chatbot obd/daily failed");
                _audit.LogApiCall(HttpContext, "GET obd/daily", sw.ElapsedMilliseconds, 0, false, "SERVER_ERROR");
                return StatusCode(500, ChatbotApiEnvelope<object>.Fail("Lỗi hệ thống", "SERVER_ERROR"));
            }
        }
    }
}
