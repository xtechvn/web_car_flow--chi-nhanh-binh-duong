using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using WEB.CMS.Chatbot.Auth;
using WEB.CMS.Chatbot.Models;
using WEB.CMS.Chatbot.Services;

namespace WEB.CMS.Controllers.API.Chatbot
{
    /// <summary>
    /// API đọc/ghi xe cho chatbot LangGraph (MCP). Không thay đổi controller CMS hiện có.
    /// </summary>
    [ApiController]
    [AllowAnonymous]
    [Route("api/chatbot/vehicles")]
    [Produces("application/json")]
    public class ChatbotVehiclesController : ControllerBase
    {
        private readonly ChatbotVehicleQueryService _query;
        private readonly ChatbotVehicleAudioService _audio;
        private readonly ChatbotVehicleWriteService _write;
        private readonly ChatbotAuditLogger _audit;
        private readonly ILogger<ChatbotVehiclesController> _logger;

        public ChatbotVehiclesController(
            ChatbotVehicleQueryService query,
            ChatbotVehicleAudioService audio,
            ChatbotVehicleWriteService write,
            ChatbotAuditLogger audit,
            ILogger<ChatbotVehiclesController> logger)
        {
            _query = query;
            _audio = audio;
            _write = write;
            _audit = audit;
            _logger = logger;
        }

        /// <summary>Tìm / liệt kê xe theo biển số, giai đoạn, ngày.</summary>
        [HttpGet]
        [ChatbotApiKey(ChatbotPermission.Read)]
        public async Task<ActionResult<ChatbotApiEnvelope<ChatbotPagedResult<ChatbotVehicleSummaryDto>>>> Search(
            [FromQuery] ChatbotVehicleSearchRequest request)
        {
            var errors = ChatbotRequestValidator.ValidateSearch(request);
            if (errors.Count > 0)
                return BadRequest(ChatbotApiEnvelope<object>.Fail(string.Join("; ", errors), "VALIDATION_ERROR"));

            try
            {
                var data = await _query.SearchAsync(request);
                return Ok(ChatbotApiEnvelope<ChatbotPagedResult<ChatbotVehicleSummaryDto>>.Ok(data));
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Chatbot Search vehicles failed");
                return StatusCode(500, ChatbotApiEnvelope<object>.Fail("Lỗi hệ thống khi tìm xe", "SERVER_ERROR"));
            }
        }

        /// <summary>Chi tiết một xe theo Id.</summary>
        [HttpGet("{id:int}")]
        [ChatbotApiKey(ChatbotPermission.Read)]
        public async Task<ActionResult<ChatbotApiEnvelope<ChatbotVehicleDetailDto>>> GetById(int id)
        {
            if (id <= 0)
                return BadRequest(ChatbotApiEnvelope<object>.Fail("Id phải > 0", "VALIDATION_ERROR"));

            try
            {
                var data = await _query.GetByIdAsync(id);
                if (data == null)
                    return NotFound(ChatbotApiEnvelope<object>.Fail($"Không tìm thấy xe Id={id}", "NOT_FOUND"));
                return Ok(ChatbotApiEnvelope<ChatbotVehicleDetailDto>.Ok(data));
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Chatbot GetById {Id} failed", id);
                return StatusCode(500, ChatbotApiEnvelope<object>.Fail("Lỗi hệ thống", "SERVER_ERROR"));
            }
        }

        /// <summary>Tra cứu theo biển số (hôm nay, fallback 7 ngày) — detail + weight fields per trip.</summary>
        [HttpGet("by-plate/{plate}")]
        [ChatbotApiKey(ChatbotPermission.Read)]
        public async Task<ActionResult<ChatbotApiEnvelope<ChatbotPagedResult<ChatbotVehicleDetailDto>>>> GetByPlate(
            string plate,
            [FromQuery] int page = 1,
            [FromQuery] int pageSize = 20)
        {
            if (string.IsNullOrWhiteSpace(plate))
                return BadRequest(ChatbotApiEnvelope<object>.Fail("Thiếu biển số", "VALIDATION_ERROR"));

            try
            {
                var data = await _query.GetByPlateAsync(plate, page, pageSize);
                return Ok(ChatbotApiEnvelope<ChatbotPagedResult<ChatbotVehicleDetailDto>>.Ok(data));
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Chatbot GetByPlate failed");
                return StatusCode(500, ChatbotApiEnvelope<object>.Fail("Lỗi hệ thống", "SERVER_ERROR"));
            }
        }

        /// <summary>
        /// Audio links by plate (and optional calendar date). Literal route so it does not clash with {id:int}.
        /// </summary>
        [HttpGet("audio")]
        [ChatbotApiKey(ChatbotPermission.Read)]
        public async Task<ActionResult<ChatbotApiEnvelope<ChatbotVehicleAudioDto>>> GetAudio(
            [FromQuery] string? plate = null,
            [FromQuery] DateTime? date = null,
            [FromQuery] int top = 20,
            [FromQuery] bool checkReachable = false)
        {
            if (string.IsNullOrWhiteSpace(plate))
                return BadRequest(ChatbotApiEnvelope<object>.Fail(
                    "Cần biển số (plate) hoặc dùng /vehicles/{id}/audio", "VALIDATION_ERROR"));

            try
            {
                var data = await _audio.GetAsync(plate, null, date, top, checkReachable);
                if (data == null)
                    return NotFound(ChatbotApiEnvelope<object>.Fail(
                        $"Không tìm thấy audio cho biển {plate}", "NOT_FOUND"));
                return Ok(ChatbotApiEnvelope<ChatbotVehicleAudioDto>.Ok(data));
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Chatbot GetAudio plate failed");
                return StatusCode(500, ChatbotApiEnvelope<object>.Fail("Lỗi hệ thống", "SERVER_ERROR"));
            }
        }

        /// <summary>Audio links for one VehicleInspection Id (plus plate history).</summary>
        [HttpGet("{id:int}/audio")]
        [ChatbotApiKey(ChatbotPermission.Read)]
        public async Task<ActionResult<ChatbotApiEnvelope<ChatbotVehicleAudioDto>>> GetAudioById(
            int id,
            [FromQuery] DateTime? date = null,
            [FromQuery] int top = 20,
            [FromQuery] bool checkReachable = false)
        {
            if (id <= 0)
                return BadRequest(ChatbotApiEnvelope<object>.Fail("Id phải > 0", "VALIDATION_ERROR"));

            try
            {
                var data = await _audio.GetAsync(null, id, date, top, checkReachable);
                if (data == null)
                    return NotFound(ChatbotApiEnvelope<object>.Fail(
                        $"Không tìm thấy xe/audio Id={id}", "NOT_FOUND"));
                return Ok(ChatbotApiEnvelope<ChatbotVehicleAudioDto>.Ok(data));
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Chatbot GetAudioById {Id} failed", id);
                return StatusCode(500, ChatbotApiEnvelope<object>.Fail("Lỗi hệ thống", "SERVER_ERROR"));
            }
        }

        /// <summary>Full weigh / OBD / trough / multi-weight snapshot (correct OBD net by Delivery+date+version).</summary>
        [HttpGet("{id:int}/weights")]
        [ChatbotApiKey(ChatbotPermission.Read)]
        public async Task<ActionResult<ChatbotApiEnvelope<ChatbotVehicleWeightsDto>>> GetWeights(int id)
        {
            if (id <= 0)
                return BadRequest(ChatbotApiEnvelope<object>.Fail("Id phải > 0", "VALIDATION_ERROR"));

            try
            {
                var data = await _query.GetWeightsAsync(id);
                if (data == null)
                    return NotFound(ChatbotApiEnvelope<object>.Fail($"Không tìm thấy xe Id={id}", "NOT_FOUND"));
                return Ok(ChatbotApiEnvelope<ChatbotVehicleWeightsDto>.Ok(data));
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Chatbot GetWeights {Id} failed", id);
                return StatusCode(500, ChatbotApiEnvelope<object>.Fail("Lỗi hệ thống", "SERVER_ERROR"));
            }
        }

        /// <summary>Danh sách xe theo giai đoạn board (registered|factory|processing|...).</summary>
        [HttpGet("stage/{stage}")]
        [ChatbotApiKey(ChatbotPermission.Read)]
        public async Task<ActionResult<ChatbotApiEnvelope<ChatbotPagedResult<ChatbotVehicleSummaryDto>>>> GetByStage(
            string stage,
            [FromQuery] string? plate = null,
            [FromQuery] string? phone = null,
            [FromQuery] int page = 1,
            [FromQuery] int pageSize = 20)
        {
            var request = new ChatbotVehicleSearchRequest
            {
                Stage = stage,
                Plate = plate,
                Phone = phone,
                Page = page,
                PageSize = pageSize
            };
            var errors = ChatbotRequestValidator.ValidateSearch(request);
            if (errors.Count > 0)
                return BadRequest(ChatbotApiEnvelope<object>.Fail(string.Join("; ", errors), "VALIDATION_ERROR"));

            try
            {
                var data = await _query.SearchAsync(request);
                return Ok(ChatbotApiEnvelope<ChatbotPagedResult<ChatbotVehicleSummaryDto>>.Ok(data));
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Chatbot GetByStage {Stage} failed", stage);
                return StatusCode(500, ChatbotApiEnvelope<object>.Fail("Lỗi hệ thống", "SERVER_ERROR"));
            }
        }

        /// <summary>Lịch sử cân máng của một xe.</summary>
        [HttpGet("{id:int}/trough-weights")]
        [ChatbotApiKey(ChatbotPermission.Read)]
        public async Task<ActionResult<ChatbotApiEnvelope<List<ChatbotTroughWeightDto>>>> GetTroughWeights(int id)
        {
            if (id <= 0)
                return BadRequest(ChatbotApiEnvelope<object>.Fail("Id phải > 0", "VALIDATION_ERROR"));

            try
            {
                var existing = await _query.GetByIdAsync(id);
                if (existing == null)
                    return NotFound(ChatbotApiEnvelope<object>.Fail($"Không tìm thấy xe Id={id}", "NOT_FOUND"));

                var data = await _query.GetTroughWeightsAsync(id);
                return Ok(ChatbotApiEnvelope<List<ChatbotTroughWeightDto>>.Ok(data));
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Chatbot GetTroughWeights {Id} failed", id);
                return StatusCode(500, ChatbotApiEnvelope<object>.Fail("Lỗi hệ thống", "SERVER_ERROR"));
            }
        }

        /// <summary>Đăng ký xe mới (write) — cùng rule ImportIfNotExists với n8n.</summary>
        [HttpPost("register")]
        [ChatbotApiKey(ChatbotPermission.Write)]
        public async Task<ActionResult<ChatbotApiEnvelope<ChatbotWriteResultDto>>> Register(
            [FromBody] ChatbotRegisterVehicleRequest request)
        {
            var errors = ChatbotRequestValidator.ValidateRegister(request);
            if (errors.Count > 0)
            {
                _audit.LogWrite(HttpContext, "vehicles.register", request, false, string.Join("; ", errors));
                return BadRequest(ChatbotApiEnvelope<object>.Fail(string.Join("; ", errors), "VALIDATION_ERROR"));
            }

            try
            {
                var outcome = await _write.RegisterAsync(request);
                _audit.LogWrite(HttpContext, "vehicles.register", request, outcome.Success, outcome.Message, outcome.Id);
                if (!outcome.Success)
                    return StatusCode(500, ChatbotApiEnvelope<object>.Fail(outcome.Message, outcome.Code));

                var data = new ChatbotWriteResultDto
                {
                    Id = outcome.Id,
                    AlreadyExists = outcome.AlreadyExists,
                    FlowStage = outcome.Vehicle?.FlowStage
                };
                return Ok(ChatbotApiEnvelope<ChatbotWriteResultDto>.Ok(data, outcome.Message, outcome.Code));
            }
            catch (Exception ex)
            {
                _audit.LogWrite(HttpContext, "vehicles.register", request, false, ex.Message);
                _logger.LogError(ex, "Chatbot Register failed");
                return StatusCode(500, ChatbotApiEnvelope<object>.Fail("Lỗi hệ thống khi đăng ký xe", "SERVER_ERROR"));
            }
        }

        /// <summary>
        /// Cập nhật trạng thái theo type/status của CarController.UpdateStatus
        /// (chỉ type 1,2,3,7,8,9 — không gồm thao tác máng phức tạp).
        /// </summary>
        [HttpPost("{id:int}/status")]
        [ChatbotApiKey(ChatbotPermission.Write)]
        public async Task<ActionResult<ChatbotApiEnvelope<ChatbotVehicleDetailDto>>> UpdateStatus(
            int id,
            [FromBody] ChatbotUpdateStatusRequest request)
        {
            if (id <= 0)
                return BadRequest(ChatbotApiEnvelope<object>.Fail("Id phải > 0", "VALIDATION_ERROR"));

            var errors = ChatbotRequestValidator.ValidateUpdateStatus(request);
            if (errors.Count > 0)
            {
                _audit.LogWrite(HttpContext, "vehicles.status", new { id, request }, false, string.Join("; ", errors), id);
                return BadRequest(ChatbotApiEnvelope<object>.Fail(string.Join("; ", errors), "VALIDATION_ERROR"));
            }

            try
            {
                var outcome = await _write.UpdateStatusAsync(id, request);
                _audit.LogWrite(HttpContext, "vehicles.status", new { id, request }, outcome.Success, outcome.Message, id);

                if (!outcome.Success)
                {
                    if (outcome.Code == "NOT_FOUND")
                        return NotFound(ChatbotApiEnvelope<object>.Fail(outcome.Message, outcome.Code));
                    if (outcome.Code is "BUSINESS_RULE" or "INVALID_TYPE")
                        return BadRequest(ChatbotApiEnvelope<object>.Fail(outcome.Message, outcome.Code));
                    return StatusCode(500, ChatbotApiEnvelope<object>.Fail(outcome.Message, outcome.Code));
                }

                return Ok(ChatbotApiEnvelope<ChatbotVehicleDetailDto>.Ok(outcome.Vehicle!, outcome.Message, outcome.Code));
            }
            catch (Exception ex)
            {
                _audit.LogWrite(HttpContext, "vehicles.status", new { id, request }, false, ex.Message, id);
                _logger.LogError(ex, "Chatbot UpdateStatus {Id} failed", id);
                return StatusCode(500, ChatbotApiEnvelope<object>.Fail("Lỗi hệ thống khi cập nhật trạng thái", "SERVER_ERROR"));
            }
        }

        /// <summary>Cập nhật ghi chú bảo vệ / CS / nội bộ.</summary>
        [HttpPatch("{id:int}/notes")]
        [ChatbotApiKey(ChatbotPermission.Write)]
        public async Task<ActionResult<ChatbotApiEnvelope<ChatbotVehicleDetailDto>>> UpdateNotes(
            int id,
            [FromBody] ChatbotUpdateNotesRequest request)
        {
            if (id <= 0)
                return BadRequest(ChatbotApiEnvelope<object>.Fail("Id phải > 0", "VALIDATION_ERROR"));

            var errors = ChatbotRequestValidator.ValidateNotes(request);
            if (errors.Count > 0)
            {
                _audit.LogWrite(HttpContext, "vehicles.notes", new { id, request }, false, string.Join("; ", errors), id);
                return BadRequest(ChatbotApiEnvelope<object>.Fail(string.Join("; ", errors), "VALIDATION_ERROR"));
            }

            try
            {
                var outcome = await _write.UpdateNotesAsync(id, request);
                _audit.LogWrite(HttpContext, "vehicles.notes", new { id, request }, outcome.Success, outcome.Message, id);

                if (!outcome.Success)
                {
                    if (outcome.Code == "NOT_FOUND")
                        return NotFound(ChatbotApiEnvelope<object>.Fail(outcome.Message, outcome.Code));
                    return StatusCode(500, ChatbotApiEnvelope<object>.Fail(outcome.Message, outcome.Code));
                }

                return Ok(ChatbotApiEnvelope<ChatbotVehicleDetailDto>.Ok(outcome.Vehicle!, outcome.Message, outcome.Code));
            }
            catch (Exception ex)
            {
                _audit.LogWrite(HttpContext, "vehicles.notes", new { id, request }, false, ex.Message, id);
                _logger.LogError(ex, "Chatbot UpdateNotes {Id} failed", id);
                return StatusCode(500, ChatbotApiEnvelope<object>.Fail("Lỗi hệ thống khi cập nhật ghi chú", "SERVER_ERROR"));
            }
        }
    }
}
