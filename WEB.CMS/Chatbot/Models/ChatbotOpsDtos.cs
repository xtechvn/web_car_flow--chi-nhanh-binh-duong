namespace WEB.CMS.Chatbot.Models
{
    public sealed class ChatbotTroughBoardItemDto
    {
        public int TroughNumber { get; set; }
        public string? VehicleNumber { get; set; }
        public int? QueueNumber { get; set; }
        public int? TroughStatus { get; set; }
        public string? TroughStatusLabelVi { get; set; }
        public DateTime? StatusSince { get; set; }
        public bool IsOccupied { get; set; }
    }

    public sealed class ChatbotTroughBoardDto
    {
        public DateTime BusinessDate { get; set; }
        public IReadOnlyList<ChatbotTroughBoardItemDto> Troughs { get; set; } = Array.Empty<ChatbotTroughBoardItemDto>();
    }

    public sealed class ChatbotWeighingExceptionDto
    {
        public int Id { get; set; }
        public string? VehicleNumber { get; set; }
        public int? QueueNumber { get; set; }
        public string? CustomerName { get; set; }
        public string ExceptionKind { get; set; } = string.Empty;
        public string? WeightApproveStatus { get; set; }
        public decimal? CheckLoadWeight { get; set; }
        public decimal? VehicleWeightMax { get; set; }
        public decimal? ObdNetWeightTotal { get; set; }
        public int? GoodsType { get; set; }
    }

    public sealed class ChatbotInspectionExpiringDto
    {
        public int VehicleId { get; set; }
        public string? VehicleNumber { get; set; }
        public int? QueueNumber { get; set; }
        public DateTime? ExpirationDate { get; set; }
        public int Status { get; set; }
        public string StatusLabelVi { get; set; } = string.Empty;
    }

    public sealed class ChatbotObdShipToSummaryDto
    {
        public string? ShipToParty { get; set; }
        public string? ShipToPartyName { get; set; }
        public int Count { get; set; }
        public decimal TotalNetWeight { get; set; }
    }

    public sealed class ChatbotObdDailyDto
    {
        public DateTime BusinessDate { get; set; }
        public int Count { get; set; }
        public decimal TotalNetWeight { get; set; }
        public IReadOnlyList<ChatbotObdShipToSummaryDto> ByShipTo { get; set; } = Array.Empty<ChatbotObdShipToSummaryDto>();
    }
}
