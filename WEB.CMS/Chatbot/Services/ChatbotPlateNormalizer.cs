namespace WEB.CMS.Chatbot.Services
{
    /// <summary>Chuẩn hóa biển số: UPPER + bỏ ký tự không phải chữ/số.</summary>
    public static class ChatbotPlateNormalizer
    {
        public static string Normalize(string? plate)
        {
            if (string.IsNullOrWhiteSpace(plate)) return string.Empty;
            return new string(plate.Where(char.IsLetterOrDigit).ToArray()).ToUpperInvariant();
        }

        public static string DigitsOnly(string? phone)
        {
            if (string.IsNullOrWhiteSpace(phone)) return string.Empty;
            return new string(phone.Where(char.IsDigit).ToArray());
        }

        public static bool TryNormalizePhoneLast4(string? phoneLast4, out string normalized)
        {
            normalized = DigitsOnly(phoneLast4);
            if (normalized.Length > 4)
                normalized = normalized[^4..];
            return normalized.Length == 4;
        }

        public static bool PhoneEndsWithLast4(string? phone, string phoneLast4)
        {
            var digits = DigitsOnly(phone);
            return digits.Length >= 4 && digits.EndsWith(phoneLast4, StringComparison.Ordinal);
        }

        /// <summary>Mask plate for ambiguous responses (e.g. 30G12371 → 30G***71).</summary>
        public static string MaskPlate(string? plate)
        {
            var n = Normalize(plate);
            if (n.Length == 0) return "***";
            if (n.Length <= 5) return $"{n[0]}***{n[^1]}";
            return $"{n[..3]}***{n[^2..]}";
        }
    }
}
