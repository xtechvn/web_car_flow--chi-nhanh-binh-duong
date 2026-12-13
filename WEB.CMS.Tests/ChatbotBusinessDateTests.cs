using WEB.CMS.Chatbot.Services;

namespace WEB.CMS.Tests;

public class ChatbotBusinessDateTests
{
    [Fact]
    public void Before_cutoff_minus_offset_stays_on_calendar_day_plus_rules()
    {
        var reset = new TimeSpan(17, 55, 0);
        var now = new DateTime(2026, 12, 13, 10, 0, 0);
        var window = ChatbotBusinessDate.Resolve(now, reset, 5);
        Assert.Equal(new DateTime(2026, 12, 13), window.BusinessDate);
        Assert.Equal(new DateTime(2026, 12, 13, 17, 50, 0), window.PeriodEnd);
    }

    [Fact]
    public void After_cutoff_minus_offset_rolls_to_next_business_date()
    {
        // 17:56 >= 17:50 → business date 14/12
        var reset = new TimeSpan(17, 55, 0);
        var now = new DateTime(2026, 12, 13, 17, 56, 0);
        var window = ChatbotBusinessDate.Resolve(now, reset, 5);
        Assert.Equal(new DateTime(2026, 12, 14), window.BusinessDate);
        Assert.Equal(new DateTime(2026, 12, 14, 17, 50, 0), window.PeriodEnd);
    }

    [Fact]
    public void CmsListWindow_matches_board_prev_floor()
    {
        var (prev, cutoff) = ChatbotBusinessDate.CmsListWindow(new DateTime(2026, 12, 13), new TimeSpan(17, 55, 0));
        Assert.Equal(new DateTime(2026, 12, 13, 17, 55, 0), cutoff);
        Assert.Equal(new DateTime(2026, 12, 12, 17, 50, 0), prev);
    }
}
