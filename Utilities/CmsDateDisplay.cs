using System;

namespace Utilities
{
    /// <summary>
    /// Format hiển thị ngày toàn CMS (cấu hình /Configuration/Index → AllCode DATE_DISPLAY_FORMAT).
    /// dd/MM/yyyy (15/11/2026) hoặc dd/MM/yy (15/11/26).
    /// </summary>
    public static class CmsDateDisplay
    {
        public const string FullYear = "dd/MM/yyyy";
        public const string ShortYear = "dd/MM/yy";

        private static string _dateFormat = FullYear;

        public static string DateFormat => _dateFormat;
        public static string DateTimeFormat => "HH:mm " + _dateFormat;

        public static void Set(string format)
        {
            _dateFormat = IsShortYear(format) ? ShortYear : FullYear;
        }

        public static bool IsShortYear(string format)
        {
            if (string.IsNullOrWhiteSpace(format)) return false;
            var f = format.Trim();
            return f.Equals(ShortYear, StringComparison.OrdinalIgnoreCase)
                || f.Equals("short", StringComparison.OrdinalIgnoreCase)
                || f == "1";
        }

        public static string Normalize(string format)
            => IsShortYear(format) ? ShortYear : FullYear;

        public static string FormatDate(DateTime? date)
            => date == null ? "" : date.Value.ToString(DateFormat);

        public static string FormatDateTime(DateTime? date)
            => date == null ? "" : date.Value.ToString(DateTimeFormat);
    }
}
