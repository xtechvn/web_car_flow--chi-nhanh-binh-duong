using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using WEB.CMS.Chatbot.Auth;
using WEB.CMS.Chatbot.Models;
using WEB.CMS.Chatbot.Services;

namespace WEB.CMS.Controllers.API.Chatbot
{
    [ApiController]
    [AllowAnonymous]
    [Route("api/chatbot/lookups")]
    [Produces("application/json")]
    public class ChatbotLookupsController : ControllerBase
    {
        private readonly ChatbotVehicleQueryService _query;
        private readonly ILogger<ChatbotLookupsController> _logger;

        public ChatbotLookupsController(ChatbotVehicleQueryService query, ILogger<ChatbotLookupsController> logger)
        {
            _query = query;
            _logger = logger;
        }

        /// <summary>Danh sách loại AllCode được chatbot hỗ trợ.</summary>
        [HttpGet]
        [ChatbotApiKey(ChatbotPermission.Read)]
        public ActionResult<ChatbotApiEnvelope<List<string>>> ListTypes()
        {
            var types = new List<string>
            {
                "VEHICLE_STATUS", "LOAD_TYPE", "VEHICLEWEIGHING_TYPE", "TROUGH_TYPE",
                "VEHICLETROUGH_STATUS", "VEHICLEWEIGHINGSTATUS", "LOADINGSTATUS",
                "VEHICLEWEIGHEDSTATUS", "Loading_Type", "Rank_Type", "GOODS_TYPE",
                "DIFF_CLASSIFY", "TIME_RESET"
            };
            return Ok(ChatbotApiEnvelope<List<string>>.Ok(types));
        }

        /// <summary>Giá trị AllCode theo type (nhãn trạng thái tiếng Việt).</summary>
        [HttpGet("{type}")]
        [ChatbotApiKey(ChatbotPermission.Read)]
        public async Task<ActionResult<ChatbotApiEnvelope<List<ChatbotLookupItemDto>>>> GetByType(string type)
        {
            var errors = ChatbotRequestValidator.ValidateLookupType(type);
            if (errors.Count > 0)
                return BadRequest(ChatbotApiEnvelope<object>.Fail(string.Join("; ", errors), "VALIDATION_ERROR"));

            try
            {
                var data = await _query.GetLookupsAsync(type);
                return Ok(ChatbotApiEnvelope<List<ChatbotLookupItemDto>>.Ok(data));
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Chatbot lookups {Type} failed", type);
                return StatusCode(500, ChatbotApiEnvelope<object>.Fail("Lỗi hệ thống", "SERVER_ERROR"));
            }
        }
    }
}
