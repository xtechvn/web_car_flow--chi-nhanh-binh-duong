namespace WEB.CMS.Chatbot.Services
{
    /// <summary>
    /// Ngày nghiệp vụ theo AllCode TIME_RESET — khớp FE RegistrationScheduleService
    /// và cửa sổ list CMS (PrevDateTime → Cutoff).
    /// </summary>
    public readonly record struct ChatbotBusinessWindow(
        DateTime BusinessDate,
        DateTime PeriodStart,
        DateTime PeriodEnd,
        TimeSpan TimeReset,
        DateTime CutoffToday);

    public static class ChatbotBusinessDate
    {
        public const int DefaultResetHour = 17;
        public const int DefaultResetMinute = 55;
        public const int DefaultOffsetMinutes = 5;

        public static TimeSpan DefaultTimeReset => new(DefaultResetHour, DefaultResetMinute, 0);

        /// <summary>
        /// periodEnd = today + TIME_RESET − offset; nếu now ≥ periodEnd → +1 ngày.
        /// BusinessDate = periodEnd.Date.
        /// </summary>
        public static ChatbotBusinessWindow Resolve(
            DateTime now,
            TimeSpan timeReset,
            int counterResetOffsetMinutes = DefaultOffsetMinutes)
        {
            if (counterResetOffsetMinutes < 0) counterResetOffsetMinutes = 0;

            var periodEnd = now.Date.Add(timeReset).AddMinutes(-counterResetOffsetMinutes);
            if (now >= periodEnd)
                periodEnd = periodEnd.AddDays(1);

            var cutoffToday = now.Date.Add(timeReset);
            return new ChatbotBusinessWindow(
                BusinessDate: periodEnd.Date,
                PeriodStart: periodEnd.AddDays(-1),
                PeriodEnd: periodEnd,
                TimeReset: timeReset,
                CutoffToday: cutoffToday);
        }

        /// <summary>
        /// Cửa sổ list CMS: Cutoff = calendarDate + TIME_RESET;
        /// Prev floor = Cutoff − 1 day − 5 phút (khớp SP board).
        /// </summary>
        public static (DateTime PrevFloor, DateTime Cutoff) CmsListWindow(DateTime calendarDate, TimeSpan timeReset)
        {
            var cutoff = calendarDate.Date.Add(timeReset);
            var prevFloor = cutoff.AddDays(-1).AddMinutes(-DefaultOffsetMinutes);
            return (prevFloor, cutoff);
        }

        public static string FormatTimeReset(TimeSpan t) =>
            $"{(int)t.TotalHours:D2}:{t.Minutes:D2}";

        public static TimeSpan ParseTimeResetOrDefault(DateTime? updateTime)
        {
            if (!updateTime.HasValue) return DefaultTimeReset;
            return new TimeSpan(updateTime.Value.Hour, updateTime.Value.Minute, 0);
        }
    }
}
