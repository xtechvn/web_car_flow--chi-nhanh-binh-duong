using WEB.CMS.Chatbot.Data;
using WEB.CMS.Tests.Fakes;

namespace WEB.CMS.Tests;

public class ChatbotOpenUnmaskTests
{
    [Fact]
    public async Task Phone_batch_returns_full_numbers()
    {
        var fake = new FakeChatbotReadRepository
        {
            PhoneByVehicleId = { [8681] = "0181234571" }
        };
        var rows = await fake.GetVehiclePhonesBatchAsync(new[] { 8681 });
        Assert.Equal("0181234571", rows.Single().PhoneNumber);
        Assert.DoesNotContain("*", rows.Single().PhoneNumber);
    }
}
