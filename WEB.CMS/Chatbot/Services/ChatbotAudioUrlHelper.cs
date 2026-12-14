namespace WEB.CMS.Chatbot.Services
{
    /// <summary>
    /// Parse VehicleAudio file names:
    /// audio{VehicleInspectionId}_{plate}_{RecordNumber}[_mang][_{ticks}].mp3
    /// Kind = trough if URL contains _mang, else scale.
    /// </summary>
    public static class ChatbotAudioUrlHelper
    {
        public const string KindScale = "scale";
        public const string KindTrough = "trough";

        public static string ClassifyKind(string? urlOrPath)
        {
            if (string.IsNullOrEmpty(urlOrPath)) return KindScale;
            return urlOrPath.Contains("_mang", StringComparison.OrdinalIgnoreCase)
                ? KindTrough
                : KindScale;
        }

        public static int? ParseSourceInspectionId(string? urlOrPath)
        {
            if (string.IsNullOrWhiteSpace(urlOrPath)) return null;

            var file = urlOrPath.Replace('\\', '/');
            var slash = file.LastIndexOf('/');
            var name = slash >= 0 ? file[(slash + 1)..] : file;

            // strip query/fragment if present
            var q = name.IndexOfAny(new[] { '?', '#' });
            if (q >= 0) name = name[..q];

            if (!name.StartsWith("audio", StringComparison.OrdinalIgnoreCase))
                return null;

            var rest = name[5..];
            var under = rest.IndexOf('_');
            if (under <= 0) return null;

            return int.TryParse(rest[..under], out var id) && id > 0 ? id : null;
        }
    }
}
