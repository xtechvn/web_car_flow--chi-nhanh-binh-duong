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

public class ChatbotOpsQueryServiceTests
{
    private static readonly JsonSerializerOptions JsonOpts = new()
    {
        WriteIndented = true,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase
    };

    private static ChatbotOpsQueryService Create(FakeChatbotReadRepository fake)
    {
        var opts = Options.Create(new ChatbotApiOptions());
        var helper = new ChatbotCacheHelper(new MemoryChatbotCache(), opts, new HttpContextAccessor());
        return new ChatbotOpsQueryService(fake, opts, helper);
    }

    [Fact]
    public async Task TroughsBoard_fills_1_to_9()
    {
        var fake = new FakeChatbotReadRepository
        {
            Troughs =
            {
                new ChatbotTroughBoardRow
                {
                    TroughNumber = 3,
                    VehicleNumber = "61C99999",
                    QueueNumber = 12,
                    TroughStatus = 1,
                    TroughStatusLabelVi = "Đã gọi",
                    StatusSince = new DateTime(2026, 12, 13, 11, 0, 0),
                    IsOccupied = 1
                }
            }
        };
        var svc = Create(fake);
        var (data, rows) = await svc.GetTroughsBoardAsync();
        Assert.Equal(9, data.Troughs.Count);
        Assert.Equal(1, rows);
        Assert.True(data.Troughs[2].IsOccupied);
        Assert.False(data.Troughs[0].IsOccupied);

        // Compare occupied + empty samples (BusinessDate is wall-clock — not golden)
        var samples = new[] { data.Troughs[0], data.Troughs[2] };
        AssertJsonGolden("troughs_board_items.json", samples);
    }

    [Fact]
    public async Task Weighing_Inspections_Obd_golden()
    {
        var fake = new FakeChatbotReadRepository
        {
            WeighingExceptions =
            {
                new ChatbotWeighingExceptionRow
                {
                    Id = 55,
                    VehicleNumber = "61C11111",
                    RecordNumber = 8,
                    LoadingOrder = 8,
                    CustomerName = "KH A",
                    ExceptionKind = "Thiếu hàng",
                    WeightApproveStatus = "Thiếu hàng",
                    CheckLoadWeight = 100,
                    VehicleWeightMax = 20000,
                    ObdNetWeightTotal = 19900,
                    GoodsType = 0
                }
            },
            InspectionsExpiring =
            {
                new ChatbotInspectionExpiringRow
                {
                    VehicleId = 9,
                    VehicleNumber = "61C22222",
                    RecordNumber = 2,
                    ExpirationDate = new DateTime(2026, 12, 14),
                    Status = 3
                }
            },
            ObdSummary = new ChatbotObdDailySummaryRow { Count = 2, TotalNetWeight = 35000 },
            ObdByShipTo =
            {
                new ChatbotObdShipToRow
                {
                    ShipToParty = "S1",
                    ShipToPartyName = "Ship One",
                    Count = 2,
                    TotalNetWeight = 35000
                }
            }
        };
        var svc = Create(fake);

        var (ex, _) = await svc.GetWeighingExceptionsAsync(new DateTime(2026, 12, 13));
        AssertJsonGolden("weighing_exceptions.json", ex);

        var (insp, _) = await svc.GetInspectionsExpiringAsync(7);
        AssertJsonGolden("inspections_expiring.json", insp);

        var (obd, _) = await svc.GetObdDailyAsync(new DateTime(2026, 12, 13));
        AssertJsonGolden("obd_daily.json", obd);
    }

    private static void AssertJsonGolden<T>(string fileName, T actual)
    {
        var path = Path.Combine(AppContext.BaseDirectory, "Golden", fileName);
        var golden = File.ReadAllText(path);
        var actualJson = JsonSerializer.Serialize(actual, JsonOpts);
        using var expected = JsonDocument.Parse(golden);
        using var actualDoc = JsonDocument.Parse(actualJson);
        Assert.True(
            JsonEqual(expected.RootElement, actualDoc.RootElement),
            $"Golden {fileName} mismatch.\nExpected:\n{golden}\nActual:\n{actualJson}");
    }

    private static bool JsonEqual(JsonElement a, JsonElement b)
    {
        if (a.ValueKind != b.ValueKind) return false;
        return a.ValueKind switch
        {
            JsonValueKind.Object => ObjectEqual(a, b),
            JsonValueKind.Array => ArrayEqual(a, b),
            JsonValueKind.String => a.GetString() == b.GetString(),
            JsonValueKind.Number => a.GetRawText() == b.GetRawText(),
            _ => true
        };
    }

    private static bool ObjectEqual(JsonElement a, JsonElement b)
    {
        var ap = a.EnumerateObject().OrderBy(p => p.Name).ToList();
        var bp = b.EnumerateObject().OrderBy(p => p.Name).ToList();
        if (ap.Count != bp.Count) return false;
        for (var i = 0; i < ap.Count; i++)
        {
            if (ap[i].Name != bp[i].Name) return false;
            if (!JsonEqual(ap[i].Value, bp[i].Value)) return false;
        }
        return true;
    }

    private static bool ArrayEqual(JsonElement a, JsonElement b)
    {
        if (a.GetArrayLength() != b.GetArrayLength()) return false;
        for (var i = 0; i < a.GetArrayLength(); i++)
            if (!JsonEqual(a[i], b[i])) return false;
        return true;
    }
}
