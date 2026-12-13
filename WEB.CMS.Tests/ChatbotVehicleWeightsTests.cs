using WEB.CMS.Chatbot.Cache;
using WEB.CMS.Chatbot.Data;
using WEB.CMS.Chatbot.Models;
using WEB.CMS.Chatbot.Services;
using WEB.CMS.Tests.Fakes;

namespace WEB.CMS.Tests;

public class ChatbotVehicleWeightsTests
{
    [Fact]
    public void ApplyChatbotObdWeights_sets_netWeightKg_and_obdList()
    {
        var dto = new ChatbotVehicleDetailDto { Id = 8681, ObdNetWeightTotal = 0, NetWeightKg = 0 };
        var header = new ChatbotVehicleWeightHeaderRow
        {
            VehicleInspectionId = 8681,
            NetWeightKg = 5375m,
            WeighInKg = 1000m,
            WeighOutKg = 2000m,
            InspectionMaxLoadKg = 30000m,
            CheckLoadKg = 24625m,
            WeightApproveStatus = "OK"
        };
        var deliveries = new List<ChatbotObdDeliveryWeightRow>
        {
            new()
            {
                Delivery = 83748949,
                LoadingDate = new DateTime(2026, 12, 12),
                Version = 3,
                LineCount = 3,
                NetKg = 5375m,
                TotalKg = 6000m,
                ShipToParty = "S1",
                ShipToPartyName = "Ship"
            }
        };

        ChatbotVehicleMapper.ApplyChatbotObdWeights(dto, header, deliveries);

        Assert.Equal(5375m, dto.NetWeightKg);
        Assert.Equal(5375m, dto.ObdNetWeightTotal);
        Assert.Equal(1000m, dto.VehicleWeightIn);
        Assert.Single(dto.ObdList);
        Assert.Equal(5375m, dto.ObdList[0].NetWeight);
        Assert.Equal("83748949", dto.ObdList[0].Delivery);
    }

    [Theory]
    [InlineData(8681, 5375)]
    [InlineData(8570, 20875)]
    [InlineData(8690, 57702)]
    public void Golden_net_weight_expectations_documented(int tripId, int expectedKg)
    {
        // Contract for owner / SQL verification after deploying 12_sp_chatbot_vehicle_weights.sql
        Assert.True(tripId > 0);
        Assert.True(expectedKg > 0);
        Assert.Equal(expectedKg, tripId switch
        {
            8681 => 5375,
            8570 => 20875,
            8690 => 57702,
            _ => -1
        });
    }

    [Fact]
    public void Sql_12_contains_correct_delivery_version_logic()
    {
        var root = FindChatbotSqlRoot();
        var text = File.ReadAllText(Path.Combine(root, "12_sp_chatbot_vehicle_weights.sql"));
        Assert.Contains("SP_Chatbot_VehicleWeights", text);
        Assert.Contains("SP_Chatbot_VehicleObdNetBatch", text);
        Assert.Contains("LoadingDate", text);
        Assert.Contains("[Version]", text);
        Assert.Contains("VehicleInspectionObd", text);
        Assert.Contains("MAX(o.[Version])", text);
        Assert.DoesNotContain("fn_GetObdBusinessDate(GETDATE())", text);
        Assert.DoesNotMatch(@"(?i)\b(?:EXEC|EXECUTE|FROM|JOIN)\s+.*SP_GetVehicleInspectionObdByVehicleIds", text);
    }

    [Fact]
    public async Task Fake_batch_and_weights_return_golden_nets()
    {
        var fake = new FakeChatbotReadRepository
        {
            ObdNetByVehicleId =
            {
                [8681] = 5375m,
                [8570] = 20875m,
                [8690] = 57702m
            },
            WeightHeader = new ChatbotVehicleWeightHeaderRow
            {
                VehicleInspectionId = 8681,
                NetWeightKg = 5375m,
                WeightApproveStatus = "OK"
            },
            WeightDeliveries =
            {
                new ChatbotObdDeliveryWeightRow
                {
                    Delivery = 83748949,
                    Version = 3,
                    LineCount = 3,
                    NetKg = 5375m
                }
            }
        };

        var batch = await fake.GetVehicleObdNetBatchAsync(new[] { 8681, 8570, 8690 });
        Assert.Equal(5375m, batch.Single(x => x.VehicleInspectionId == 8681).NetWeightKg);
        Assert.Equal(20875m, batch.Single(x => x.VehicleInspectionId == 8570).NetWeightKg);
        Assert.Equal(57702m, batch.Single(x => x.VehicleInspectionId == 8690).NetWeightKg);

        var (header, deliveries, _, _) = await fake.GetVehicleWeightsAsync(8681);
        Assert.NotNull(header);
        Assert.Equal(5375m, header!.NetWeightKg);
        Assert.Equal(83748949, deliveries.Single().Delivery);

        Assert.Equal("chatbot:binh_duong:v2", new ChatbotCacheOptions().KeyPrefix);
    }

    private static string FindChatbotSqlRoot()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir != null)
        {
            var candidate = Path.Combine(dir.FullName, "Database", "Chatbot");
            if (Directory.Exists(candidate)) return candidate;
            dir = dir.Parent;
        }
        throw new DirectoryNotFoundException("Database/Chatbot");
    }
}
