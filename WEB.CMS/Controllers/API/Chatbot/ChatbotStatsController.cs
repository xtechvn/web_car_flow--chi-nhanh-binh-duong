using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using WEB.CMS.Chatbot.Auth;
using WEB.CMS.Chatbot.Models;
using WEB.CMS.Chatbot.Services;

namespace WEB.CMS.Controllers.API.Chatbot
{
    [ApiController]
    [AllowAnonymous]
    [Route("api/chatbot/stats")]
    [Produces("application/json")]
    public class ChatbotStatsController : ControllerBase
    {
        private readonly ChatbotVehicleQueryService _query;
        private readonly ILogger<ChatbotStatsController> _logger;

        public ChatbotStatsController(ChatbotVehicleQueryService query, ILogger<ChatbotStatsController> logger)
        {
            _query = query;
            _logger = logger;
        }

        /// <summary>
        /// Tổng hợp số liệu ngày (SP CountTotalVehicleInspectionSynthetic) + đếm theo stage board hiện tại.
        /// Hỏi kiểu: "hôm nay có bao nhiêu xe đang chờ".
        /// </summary>
        [HttpGet("summary")]
        [ChatbotApiKey(ChatbotPermission.Read)]
        public async Task<ActionResult<ChatbotApiEnvelope<ChatbotStatsSummaryDto>>> Summary([FromQuery] DateTime? date = null)
        {
            try
            {
                var data = await _query.GetSummaryAsync(date);
                return Ok(ChatbotApiEnvelope<ChatbotStatsSummaryDto>.Ok(data));
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Chatbot stats summary failed");
                return StatusCode(500, ChatbotApiEnvelope<object>.Fail("Lỗi hệ thống khi lấy thống kê", "SERVER_ERROR"));
            }
        }

        /// <summary>Đếm số xe trên từng board hiện tại (session TIME_RESET).</summary>
        [HttpGet("counts-by-stage")]
        [ChatbotApiKey(ChatbotPermission.Read)]
        public async Task<ActionResult<ChatbotApiEnvelope<List<ChatbotStageCountDto>>>> CountsByStage()
        {
            try
            {
                var data = await _query.GetStageCountsAsync();
                return Ok(ChatbotApiEnvelope<List<ChatbotStageCountDto>>.Ok(data));
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Chatbot counts-by-stage failed");
                return StatusCode(500, ChatbotApiEnvelope<object>.Fail("Lỗi hệ thống", "SERVER_ERROR"));
            }
        }
    }
}
