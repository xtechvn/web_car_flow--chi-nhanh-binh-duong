using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Options;
using WEB.CMS.Chatbot.Cache;
using WEB.CMS.Chatbot.Data;
using WEB.CMS.Chatbot.Models;
using WEB.CMS.Chatbot.Services;
using WEB.CMS.Tests.Fakes;

namespace WEB.CMS.Tests;

public class ChatbotCacheTests
{
    [Fact]
    public async Task Cache_hit_miss_and_bump()
    {
        var mem = new MemoryChatbotCache();
        var fake = new FakeChatbotReadRepository
        {
            DriverVehicle = new ChatbotDriverVehicleRow
            {
                Id = 1,
                RecordNumber = 1,
                VehicleNumber = "61C12345",
                RegisterDateOnline = DateTime.Today.AddHours(8),
                BusinessDate = DateTime.Today,
                ListKind = "at_factory",
                VehicleStatus = 0,
                VehicleArrivalDate = DateTime.Today.AddHours(9)
            }
        };
        var opts = Options.Create(new ChatbotApiOptions());
        var helper = new ChatbotCacheHelper(mem, opts, new HttpContextAccessor());
        var svc = new ChatbotDriverQueryService(fake, opts, helper);

        var (first, _) = await svc.GetMyVehicleAsync("61C12345", "4567");
        Assert.NotNull(first);
        Assert.Equal(1, mem.SetCount);
        Assert.Equal(0, mem.HitCount);

        var (second, _) = await svc.GetMyVehicleAsync("61C12345", "4567");
        Assert.NotNull(second);
        Assert.Equal(1, mem.HitCount);

        mem.BumpGenerationFireAndForget();
        await Task.Delay(10);
        var (third, _) = await svc.GetMyVehicleAsync("61C12345", "4567");
        Assert.NotNull(third);
        Assert.True(mem.SetCount >= 2);
    }

    [Fact]
    public async Task Cache_fail_open_still_returns_sql_data()
    {
        var mem = new MemoryChatbotCache { FailOpen = true };
        var fake = new FakeChatbotReadRepository
        {
            DriverVehicle = new ChatbotDriverVehicleRow
            {
                Id = 2,
                RecordNumber = 9,
                VehicleNumber = "61C99999",
                RegisterDateOnline = DateTime.Today,
                BusinessDate = DateTime.Today,
                ListKind = "at_factory",
                VehicleStatus = 0,
                VehicleArrivalDate = DateTime.Today
            }
        };
        var opts = Options.Create(new ChatbotApiOptions());
        var helper = new ChatbotCacheHelper(mem, opts, new HttpContextAccessor());
        var svc = new ChatbotDriverQueryService(fake, opts, helper);

        var (data, rows) = await svc.GetMyVehicleAsync("61C99999", "1234");
        Assert.NotNull(data);
        Assert.Equal(1, rows);
        Assert.Equal(0, mem.HitCount);
        Assert.Equal(0, mem.SetCount);
    }

    [Fact]
    public void Identity_hash_does_not_contain_raw_pii()
    {
        var hash = ChatbotCacheKeys.HashIdentity("61C12345", "4567");
        Assert.DoesNotContain("61C", hash, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("4567", hash);
        Assert.Equal(16, hash.Length);
    }
}
