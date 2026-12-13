using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Options;
using WEB.CMS.Chatbot.Cache;
using WEB.CMS.Chatbot.Data;
using WEB.CMS.Chatbot.Models;
using WEB.CMS.Chatbot.Services;
using WEB.CMS.Tests.Fakes;

namespace WEB.CMS.Tests;

public class ChatbotDriverQueryServiceTests
{
    private static readonly JsonSerializerOptions JsonOpts = new()
    {
        WriteIndented = true,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase
    };

    private static ChatbotDriverQueryService Create(FakeChatbotReadRepository fake, IChatbotCache? cache = null)
    {
        var opts = Options.Create(new ChatbotApiOptions
        {
            CounterResetOffsetMinutes = 5,
            SamePlateLockMinutes = 15
        });
        var helper = new ChatbotCacheHelper(
            cache ?? new MemoryChatbotCache(),
            opts,
            new HttpContextAccessor());
        return new ChatbotDriverQueryService(fake, opts, helper);
    }

    [Fact]
    public async Task MyVehicle_mismatch_returns_null_same_as_not_found()
    {
        var fake = new FakeChatbotReadRepository { DriverVehicle = null };
        var svc = Create(fake);
        var (data, rows) = await svc.GetMyVehicleAsync("61C-12345", "4567");
        Assert.Null(data);
        Assert.Equal(0, rows);
        Assert.Equal("61C12345", fake.LastNormalizedPlate);
        Assert.Equal("4567", fake.LastPhoneLast4);
    }

    [Fact]
    public async Task MyVehicle_golden_json()
    {
        var fake = new FakeChatbotReadRepository
        {
            DriverVehicle = new ChatbotDriverVehicleRow
            {
                Id = 10,
                RecordNumber = 15,
                LoadingOrder = 3,
                VehicleNumber = "61C12345",
                RegisterDateOnline = new DateTime(2026, 12, 13, 8, 30, 0),
                BusinessDate = new DateTime(2026, 12, 13),
                ListKind = "at_factory",
                VehicleStatus = 0,
                VehicleArrivalDate = new DateTime(2026, 12, 13, 9, 0, 0)
            }
        };
        var svc = Create(fake);
        var (data, _) = await svc.GetMyVehicleAsync("61C-12345", "4567");
        Assert.NotNull(data);
        Assert.Equal("B1", data!.CurrentStage);
        Assert.DoesNotContain("Phone", JsonSerializer.Serialize(data, JsonOpts), StringComparison.OrdinalIgnoreCase);

        var golden = await File.ReadAllTextAsync(GoldenPath("driver_my_vehicle.json"));
        AssertJsonEqual(golden, data);
    }

    [Fact]
    public async Task QueuePosition_null_estimate_when_insufficient_samples()
    {
        var fake = new FakeChatbotReadRepository
        {
            QueuePosition = new ChatbotQueuePositionRow
            {
                Id = 1,
                VehiclesAhead = 4,
                AvgMinutesPerVehicle = 12,
                SampleCount = 2,
                EstimatedWaitMinutes = 48,
                CurrentStage = "B3",
                ListKind = "at_factory",
                RecordNumber = 7
            }
        };
        var svc = Create(fake);
        var (data, _) = await svc.GetQueuePositionAsync("61C12345", "4567");
        Assert.NotNull(data);
        Assert.Null(data!.EstimatedWaitMinutes);
        Assert.Equal(4, data.VehiclesAhead);

        var golden = await File.ReadAllTextAsync(GoldenPath("driver_queue_position.json"));
        AssertJsonEqual(golden, data);
    }

    [Fact]
    public async Task CallStatus_and_Inspection_golden()
    {
        var fake = new FakeChatbotReadRepository
        {
            CallStatus = new ChatbotCallStatusRow
            {
                Id = 1,
                CalledToScale = 1,
                CalledToScaleAt = new DateTime(2026, 12, 13, 10, 0, 0),
                CalledToTrough = 1,
                CalledToTroughAt = new DateTime(2026, 12, 13, 11, 0, 0),
                TroughNumber = 3,
                TroughStatus = 1,
                TroughStatusLabelVi = "Đã gọi",
                TroughStatusSince = new DateTime(2026, 12, 13, 11, 0, 0)
            },
            Inspection = new ChatbotInspectionRow
            {
                Id = 1,
                ExpirationDate = new DateTime(2026, 12, 15),
                Status = 3
            }
        };
        var svc = Create(fake);

        var (call, _) = await svc.GetCallStatusAsync("61C12345", "9999");
        Assert.NotNull(call);
        AssertJsonEqual(await File.ReadAllTextAsync(GoldenPath("driver_call_status.json")), call!);

        var (insp, _) = await svc.GetInspectionAsync("61C12345", "9999");
        Assert.NotNull(insp);
        Assert.Equal(3, insp!.Status);
        AssertJsonEqual(await File.ReadAllTextAsync(GoldenPath("driver_inspection.json")), insp);
    }

    [Fact]
    public async Task RegistrationRules_golden_shape()
    {
        var fake = new FakeChatbotReadRepository
        {
            TimeReset = new TimeSpan(17, 55, 0),
            RegistrationRules = new ChatbotRegistrationRulesRow
            {
                TimeReset = "17:55",
                CounterResetOffsetMinutes = 5,
                SamePlateLockMinutes = 15,
                NowLocal = new DateTime(2026, 12, 13, 10, 0, 0),
                BusinessDateForRegistrationNow = new DateTime(2026, 12, 13),
                PeriodStart = new DateTime(2026, 12, 12, 17, 50, 0),
                PeriodEnd = new DateTime(2026, 12, 13, 17, 50, 0)
            }
        };
        var svc = Create(fake);
        var (data, _) = await svc.GetRegistrationRulesAsync();
        Assert.Equal("17:55", data.TimeReset);
        Assert.Equal(15, data.SamePlateLockMinutes);
        Assert.Contains("TIME_RESET", data.ExplanationVi);
    }

    private static string GoldenPath(string name) =>
        Path.Combine(AppContext.BaseDirectory, "Golden", name);

    private static void AssertJsonEqual<T>(string goldenJson, T actual)
    {
        using var expected = JsonDocument.Parse(goldenJson);
        using var actualDoc = JsonDocument.Parse(JsonSerializer.Serialize(actual, JsonOpts));
        Assert.True(JsonElementDeepEquals(expected.RootElement, actualDoc.RootElement),
            $"Golden mismatch.\nExpected:\n{goldenJson}\nActual:\n{JsonSerializer.Serialize(actual, JsonOpts)}");
    }

    private static bool JsonElementDeepEquals(JsonElement a, JsonElement b)
    {
        if (a.ValueKind != b.ValueKind) return false;
        switch (a.ValueKind)
        {
            case JsonValueKind.Object:
                var aProps = a.EnumerateObject().OrderBy(p => p.Name).ToList();
                var bProps = b.EnumerateObject().OrderBy(p => p.Name).ToList();
                if (aProps.Count != bProps.Count) return false;
                for (var i = 0; i < aProps.Count; i++)
                {
                    if (aProps[i].Name != bProps[i].Name) return false;
                    if (!JsonElementDeepEquals(aProps[i].Value, bProps[i].Value)) return false;
                }
                return true;
            case JsonValueKind.Array:
                if (a.GetArrayLength() != b.GetArrayLength()) return false;
                for (var i = 0; i < a.GetArrayLength(); i++)
                    if (!JsonElementDeepEquals(a[i], b[i])) return false;
                return true;
            case JsonValueKind.String:
                return a.GetString() == b.GetString();
            case JsonValueKind.Number:
                return a.GetRawText() == b.GetRawText();
            case JsonValueKind.True:
            case JsonValueKind.False:
            case JsonValueKind.Null:
                return true;
            default:
                return a.GetRawText() == b.GetRawText();
        }
    }
}
