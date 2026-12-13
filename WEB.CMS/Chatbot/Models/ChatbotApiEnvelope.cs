namespace WEB.CMS.Chatbot.Models
{
    /// <summary>Envelope JSON thống nhất cho mọi endpoint chatbot.</summary>
    public class ChatbotApiEnvelope<T>
    {
        public bool Success { get; set; }
        public string? Code { get; set; }
        public string? Message { get; set; }
        public T? Data { get; set; }

        public static ChatbotApiEnvelope<T> Ok(T data, string? message = null, string code = "OK") =>
            new() { Success = true, Code = code, Message = message, Data = data };

        public static ChatbotApiEnvelope<T> Fail(string message, string code = "ERROR", T? data = default) =>
            new() { Success = false, Code = code, Message = message, Data = data };
    }

    public class ChatbotPagedResult<T>
    {
        public IReadOnlyList<T> Items { get; set; } = Array.Empty<T>();
        public int Page { get; set; }
        public int PageSize { get; set; }
        public int TotalCount { get; set; }
        public int TotalPages => PageSize <= 0 ? 0 : (int)Math.Ceiling(TotalCount / (double)PageSize);
    }
}
