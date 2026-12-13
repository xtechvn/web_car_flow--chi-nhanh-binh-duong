using Microsoft.Extensions.Options;
using Microsoft.OpenApi.Models;
using Swashbuckle.AspNetCore.SwaggerGen;
using WEB.CMS.Chatbot.Models;

namespace WEB.CMS.Chatbot.Swagger
{
    /// <summary>Ẩn endpoint write khỏi Swagger khi ChatbotApi:WritesEnabled=false.</summary>
    public sealed class ChatbotWritesDocumentFilter : IDocumentFilter
    {
        private readonly ChatbotApiOptions _options;

        public ChatbotWritesDocumentFilter(IOptions<ChatbotApiOptions> options)
        {
            _options = options.Value ?? new ChatbotApiOptions();
        }

        public void Apply(OpenApiDocument swaggerDoc, DocumentFilterContext context)
        {
            if (_options.WritesEnabled) return;

            var remove = swaggerDoc.Paths
                .Where(p => IsWritePath(p.Key))
                .Select(p => p.Key)
                .ToList();

            foreach (var path in remove)
                swaggerDoc.Paths.Remove(path);

            foreach (var pathItem in swaggerDoc.Paths.Values.ToList())
            {
                pathItem.Operations.Remove(OperationType.Post);
                pathItem.Operations.Remove(OperationType.Put);
                pathItem.Operations.Remove(OperationType.Patch);
                pathItem.Operations.Remove(OperationType.Delete);
            }
        }

        private static bool IsWritePath(string path)
        {
            var p = path ?? string.Empty;
            return p.Contains("/register", StringComparison.OrdinalIgnoreCase)
                   || p.EndsWith("/status", StringComparison.OrdinalIgnoreCase)
                   || p.EndsWith("/notes", StringComparison.OrdinalIgnoreCase);
        }
    }
}
