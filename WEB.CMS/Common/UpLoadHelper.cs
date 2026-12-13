using Microsoft.AspNetCore.Http;
using Utilities;

namespace WEB.CMS.Common
{
    /// <summary>
    /// Lưu file audio local dưới wwwroot/uploads/audio/yyyy/MM/dd — không gọi static-image.adavigo.
    /// </summary>
    public static class UpLoadHelper
    {
        private static readonly string[] ValidAudioExtensions = { ".mp3", ".wav", ".m4a", ".mpga", ".ogg" };

        /// <summary>
        /// Lưu file vào wwwroot/uploads/audio/{yyyy}/{MM}/{dd}/{fileName}.
        /// Trả về URL public (PublicBaseUrl + relative path) để CMS phát audio.
        /// </summary>
        public static async Task<string?> SaveAudioLocalAsync(
            IFormFile file,
            string webRootPath,
            string publicBaseUrl,
            string? customFileName = null)
        {
            if (file == null || file.Length <= 0)
                throw new Exception("File không hợp lệ.");
            if (string.IsNullOrWhiteSpace(webRootPath))
                throw new Exception("webRootPath không hợp lệ.");

            try
            {
                var extension = Path.GetExtension(file.FileName ?? string.Empty).ToLowerInvariant();
                if (string.IsNullOrEmpty(extension))
                    extension = ".mp3";
                if (extension == ".mpga")
                    extension = ".mp3";

                if (!ValidAudioExtensions.Contains(extension))
                    throw new Exception($"Định dạng file {extension} không được hỗ trợ.");

                var safeName = !string.IsNullOrEmpty(customFileName)
                    ? SanitizeFileName(customFileName)
                    : SanitizeFileName(Path.GetFileNameWithoutExtension(file.FileName) ?? "audio");

                var now = DateTime.Now;
                var relativeDir = Path.Combine("uploads", "audio", now.ToString("yyyy"), now.ToString("MM"), now.ToString("dd"));
                var absoluteDir = Path.Combine(webRootPath, relativeDir);
                Directory.CreateDirectory(absoluteDir);

                var fileName = safeName + extension;
                var absolutePath = Path.Combine(absoluteDir, fileName);

                // Trùng tên → thêm tick để không ghi đè
                if (File.Exists(absolutePath))
                {
                    fileName = $"{safeName}_{now:HHmmssfff}{extension}";
                    absolutePath = Path.Combine(absoluteDir, fileName);
                }

                await using (var stream = new FileStream(absolutePath, FileMode.Create, FileAccess.Write, FileShare.None))
                {
                    await file.CopyToAsync(stream);
                }

                var relativeUrl = "/" + string.Join("/",
                    "uploads", "audio", now.ToString("yyyy"), now.ToString("MM"), now.ToString("dd"), fileName);

                var baseUrl = (publicBaseUrl ?? string.Empty).TrimEnd('/');
                var publicUrl = string.IsNullOrEmpty(baseUrl) ? relativeUrl : baseUrl + relativeUrl;

                LogHelper.InsertLogTelegram($"SaveAudioLocal ✅ {publicUrl}");
                return publicUrl;
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram($"SaveAudioLocal Exception: {ex.Message}");
                throw;
            }
        }

        private static string SanitizeFileName(string name)
        {
            foreach (var c in Path.GetInvalidFileNameChars())
                name = name.Replace(c, '_');
            return string.IsNullOrWhiteSpace(name) ? "audio" : name.Trim();
        }
    }
}
