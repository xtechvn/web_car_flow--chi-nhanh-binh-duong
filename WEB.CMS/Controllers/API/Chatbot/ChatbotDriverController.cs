using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using WEB.CMS.Chatbot.Auth;
using WEB.CMS.Chatbot.Models;
using WEB.CMS.Chatbot.Services;

namespace WEB.CMS.Controllers.API.Chatbot
{
    /// <summary>API đọc dành tài xế / info công khai (scope driver hoặc read).</summary>
    [ApiController]
    [AllowAnonymous]
    [Route("api/chatbot")]
    [Produces("application/json")]
    public class ChatbotDriverController : ControllerBase
    {
        private readonly ChatbotDriverQueryService _query;
        private readonly ChatbotAuditLogger _audit;
        private readonly ILogger<ChatbotDriverController> _logger;

        public ChatbotDriverController(
            ChatbotDriverQueryService query,
            ChatbotAuditLogger audit,
            ILogger<ChatbotDriverController> logger)
        {
            _query = query;
            _audit = audit;
            _logger = logger;
        }

        [HttpGet("driver/my-vehicle")]
        [ChatbotApiKey(ChatbotPermission.Driver)]
        public async Task<ActionResult<ChatbotApiEnvelope<ChatbotDriverMyVehicleDto>>> MyVehicle(
            [FromQuery] string plate,
            [FromQuery] string phoneLast4,
            CancellationToken ct)
        {
            var sw = ChatbotAuditLogger.StartTimer();
            if (!ValidateIdentity(plate, phoneLast4, out var error))
            {
                _audit.LogApiCall(HttpContext, "GET driver/my-vehicle", sw.ElapsedMilliseconds, 0, false, "VALIDATION_ERROR");
                return BadRequest(ChatbotApiEnvelope<object>.Fail(error!, "VALIDATION_ERROR"));
            }

            try
            {
                var (data, rows) = await _query.GetMyVehicleAsync(plate, phoneLast4, ct);
                if (data == null)
                {
                    _audit.LogApiCall(HttpContext, "GET driver/my-vehicle", sw.ElapsedMilliseconds, 0, false, "NOT_FOUND");
                    return NotFound(ChatbotApiEnvelope<object>.Fail(
                        ChatbotDriverQueryService.GenericNotFoundMessage,
                        ChatbotDriverQueryService.GenericNotFoundCode));
                }

                _audit.LogApiCall(HttpContext, "GET driver/my-vehicle", sw.ElapsedMilliseconds, rows, true);
                return Ok(ChatbotApiEnvelope<ChatbotDriverMyVehicleDto>.Ok(data));
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Chatbot driver/my-vehicle failed");
                _audit.LogApiCall(HttpContext, "GET driver/my-vehicle", sw.ElapsedMilliseconds, 0, false, "SERVER_ERROR");
                return StatusCode(500, ChatbotApiEnvelope<object>.Fail("Lỗi hệ thống", "SERVER_ERROR"));
            }
        }

        [HttpGet("driver/queue-position")]
        [ChatbotApiKey(ChatbotPermission.Driver)]
        public async Task<ActionResult<ChatbotApiEnvelope<ChatbotDriverQueuePositionDto>>> QueuePosition(
            [FromQuery] string plate,
            [FromQuery] string phoneLast4,
            CancellationToken ct)
        {
            var sw = ChatbotAuditLogger.StartTimer();
            if (!ValidateIdentity(plate, phoneLast4, out var error))
            {
                _audit.LogApiCall(HttpContext, "GET driver/queue-position", sw.ElapsedMilliseconds, 0, false, "VALIDATION_ERROR");
                return BadRequest(ChatbotApiEnvelope<object>.Fail(error!, "VALIDATION_ERROR"));
            }

            try
            {
                var (data, rows) = await _query.GetQueuePositionAsync(plate, phoneLast4, ct);
                if (data == null)
                {
                    _audit.LogApiCall(HttpContext, "GET driver/queue-position", sw.ElapsedMilliseconds, 0, false, "NOT_FOUND");
                    return NotFound(ChatbotApiEnvelope<object>.Fail(
                        ChatbotDriverQueryService.GenericNotFoundMessage,
                        ChatbotDriverQueryService.GenericNotFoundCode));
                }

                _audit.LogApiCall(HttpContext, "GET driver/queue-position", sw.ElapsedMilliseconds, rows, true);
                return Ok(ChatbotApiEnvelope<ChatbotDriverQueuePositionDto>.Ok(data));
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Chatbot driver/queue-position failed");
                _audit.LogApiCall(HttpContext, "GET driver/queue-position", sw.ElapsedMilliseconds, 0, false, "SERVER_ERROR");
                return StatusCode(500, ChatbotApiEnvelope<object>.Fail("Lỗi hệ thống", "SERVER_ERROR"));
            }
        }

        [HttpGet("driver/call-status")]
        [ChatbotApiKey(ChatbotPermission.Driver)]
        public async Task<ActionResult<ChatbotApiEnvelope<ChatbotDriverCallStatusDto>>> CallStatus(
            [FromQuery] string plate,
            [FromQuery] string phoneLast4,
            CancellationToken ct)
        {
            var sw = ChatbotAuditLogger.StartTimer();
            if (!ValidateIdentity(plate, phoneLast4, out var error))
            {
                _audit.LogApiCall(HttpContext, "GET driver/call-status", sw.ElapsedMilliseconds, 0, false, "VALIDATION_ERROR");
                return BadRequest(ChatbotApiEnvelope<object>.Fail(error!, "VALIDATION_ERROR"));
            }

            try
            {
                var (data, rows) = await _query.GetCallStatusAsync(plate, phoneLast4, ct);
                if (data == null)
                {
                    _audit.LogApiCall(HttpContext, "GET driver/call-status", sw.ElapsedMilliseconds, 0, false, "NOT_FOUND");
                    return NotFound(ChatbotApiEnvelope<object>.Fail(
                        ChatbotDriverQueryService.GenericNotFoundMessage,
                        ChatbotDriverQueryService.GenericNotFoundCode));
                }

                _audit.LogApiCall(HttpContext, "GET driver/call-status", sw.ElapsedMilliseconds, rows, true);
                return Ok(ChatbotApiEnvelope<ChatbotDriverCallStatusDto>.Ok(data));
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Chatbot driver/call-status failed");
                _audit.LogApiCall(HttpContext, "GET driver/call-status", sw.ElapsedMilliseconds, 0, false, "SERVER_ERROR");
                return StatusCode(500, ChatbotApiEnvelope<object>.Fail("Lỗi hệ thống", "SERVER_ERROR"));
            }
        }

        [HttpGet("driver/inspection")]
        [ChatbotApiKey(ChatbotPermission.Driver)]
        public async Task<ActionResult<ChatbotApiEnvelope<ChatbotDriverInspectionDto>>> Inspection(
            [FromQuery] string plate,
            [FromQuery] string phoneLast4,
            CancellationToken ct)
        {
            var sw = ChatbotAuditLogger.StartTimer();
            if (!ValidateIdentity(plate, phoneLast4, out var error))
            {
                _audit.LogApiCall(HttpContext, "GET driver/inspection", sw.ElapsedMilliseconds, 0, false, "VALIDATION_ERROR");
                return BadRequest(ChatbotApiEnvelope<object>.Fail(error!, "VALIDATION_ERROR"));
            }

            try
            {
                var (data, rows) = await _query.GetInspectionAsync(plate, phoneLast4, ct);
                if (data == null)
                {
                    _audit.LogApiCall(HttpContext, "GET driver/inspection", sw.ElapsedMilliseconds, 0, false, "NOT_FOUND");
                    return NotFound(ChatbotApiEnvelope<object>.Fail(
                        ChatbotDriverQueryService.GenericNotFoundMessage,
                        ChatbotDriverQueryService.GenericNotFoundCode));
                }

                _audit.LogApiCall(HttpContext, "GET driver/inspection", sw.ElapsedMilliseconds, rows, true);
                return Ok(ChatbotApiEnvelope<ChatbotDriverInspectionDto>.Ok(data));
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Chatbot driver/inspection failed");
                _audit.LogApiCall(HttpContext, "GET driver/inspection", sw.ElapsedMilliseconds, 0, false, "SERVER_ERROR");
                return StatusCode(500, ChatbotApiEnvelope<object>.Fail("Lỗi hệ thống", "SERVER_ERROR"));
            }
        }

        [HttpGet("info/registration-rules")]
        [ChatbotApiKey(ChatbotPermission.Driver)]
        public async Task<ActionResult<ChatbotApiEnvelope<ChatbotRegistrationRulesDto>>> RegistrationRules(CancellationToken ct)
        {
            var sw = ChatbotAuditLogger.StartTimer();
            try
            {
                var (data, rows) = await _query.GetRegistrationRulesAsync(ct);
                _audit.LogApiCall(HttpContext, "GET info/registration-rules", sw.ElapsedMilliseconds, rows, true);
                return Ok(ChatbotApiEnvelope<ChatbotRegistrationRulesDto>.Ok(data));
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Chatbot info/registration-rules failed");
                _audit.LogApiCall(HttpContext, "GET info/registration-rules", sw.ElapsedMilliseconds, 0, false, "SERVER_ERROR");
                return StatusCode(500, ChatbotApiEnvelope<object>.Fail("Lỗi hệ thống", "SERVER_ERROR"));
            }
        }

        private static bool ValidateIdentity(string? plate, string? phoneLast4, out string? error)
        {
            error = null;
            if (string.IsNullOrWhiteSpace(plate))
            {
                error = "Thiếu biển số (plate)";
                return false;
            }

            if (!ChatbotPlateNormalizer.TryNormalizePhoneLast4(phoneLast4, out _))
            {
                error = "phoneLast4 phải đúng 4 chữ số";
                return false;
            }

            return true;
        }
    }
}
