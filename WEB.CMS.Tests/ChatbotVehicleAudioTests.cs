using System.Reflection;
using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using WEB.CMS.Chatbot.Cache;
using WEB.CMS.Chatbot.Data;
using WEB.CMS.Chatbot.Models;
using WEB.CMS.Chatbot.Services;
using WEB.CMS.Controllers.API.Chatbot;
using WEB.CMS.Tests.Fakes;

namespace WEB.CMS.Tests;

public class ChatbotVehicleAudioTests
{
    private static readonly JsonSerializerOptions JsonOpts = new()
    {
        WriteIndented = true,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase
    };

    private const string Scale8681 =
        "https://be.cargillbinhduong.vn/uploads/audio/2026/11/12/audio8263_50h75528_28.mp3";
    private const string Trough8681 =
        "https://be.cargillbinhduong.vn/uploads/audio/2026/11/12/audio8263_50h75528_28_mang.mp3";
    private const string Scale8690 =
        "https://be.cargillbinhduong.vn/uploads/audio/2026/12/13/audio8690_89c57182_1.mp3";
    private const string ScaleTicks =
        "https://be.cargillbinhduong.vn/uploads/audio/2026/11/20/audio8473_30g57371_2_223415781.mp3";

    [Theory]
    [InlineData(Scale8681, "scale", 8263)]
    [InlineData(Trough8681, "trough", 8263)]
    [InlineData(Scale8690, "scale", 8690)]
    [InlineData(ScaleTicks, "scale", 8473)]
    [InlineData("not-an-audio.mp3", "scale", null)]
    [InlineData(null, "scale", null)]
    public void Kind_and_source_id_parsing(string? url, string kind, int? sourceId)
    {
        Assert.Equal(kind, ChatbotAudioUrlHelper.ClassifyKind(url));
        Assert.Equal(sourceId, ChatbotAudioUrlHelper.ParseSourceInspectionId(url));
    }

    [Theory]
    [InlineData("50H-755.28", "50H75528")]
    [InlineData("50h75528", "50H75528")]
    [InlineData("89C-57182", "89C57182")]
    public void Plate_normalisation_matches_chatbot_helper(string raw, string expected)
    {
        Assert.Equal(expected, ChatbotPlateNormalizer.Normalize(raw));
    }

    [Fact]
    public void Routes_literal_audio_and_id_audio_do_not_clash()
    {
        var methods = typeof(ChatbotVehiclesController).GetMethods(BindingFlags.Instance | BindingFlags.Public);
        var getAudio = methods.Single(m => m.Name == nameof(ChatbotVehiclesController.GetAudio));
        var getById = methods.Single(m => m.Name == nameof(ChatbotVehiclesController.GetAudioById));

        var audioRoute = getAudio.GetCustomAttribute<HttpGetAttribute>()!;
        var idRoute = getById.GetCustomAttribute<HttpGetAttribute>()!;

        Assert.Equal("audio", audioRoute.Template);
        Assert.Equal("{id:int}/audio", idRoute.Template);
        Assert.DoesNotContain("{id", audioRoute.Template);
    }

    [Fact]
    public async Task Controller_validation_requires_plate_or_id()
    {
        var ctl = CreateController(new FakeChatbotReadRepository());
        var result = await ctl.GetAudio(plate: null);
        var bad = Assert.IsType<BadRequestObjectResult>(result.Result);
        var envelope = Assert.IsType<ChatbotApiEnvelope<object>>(bad.Value);
        Assert.Equal("VALIDATION_ERROR", envelope.Code);
    }

    [Fact]
    public async Task Controller_404_when_no_audio()
    {
        var ctl = CreateController(new FakeChatbotReadRepository());
        var result = await ctl.GetAudio(plate: "50H75528");
        var notFound = Assert.IsType<NotFoundObjectResult>(result.Result);
        var envelope = Assert.IsType<ChatbotApiEnvelope<object>>(notFound.Value);
        Assert.Equal("NOT_FOUND", envelope.Code);

        var byId = await ctl.GetAudioById(8681);
        Assert.IsType<NotFoundObjectResult>(byId.Result);
    }

    [Fact]
    public async Task Golden_50H75528_trip_8681_and_related_samples()
    {
        var fake = BuildGoldenFake();
        var svc = CreateAudioService(fake);

        var data = await svc.GetAsync("50H-755.28", null, null, 20, checkReachable: false);
        Assert.NotNull(data);
        Assert.Equal("50H75528", ChatbotPlateNormalizer.Normalize(data!.Plate));

        var trip = Assert.Single(data.Trips, t => t.VehicleInspectionId == 8681);
        Assert.Equal(Scale8681, trip.ScaleAudioUrl);
        Assert.Equal(Trough8681, trip.TroughAudioUrl);
        Assert.Equal(2, trip.TroughNo);
        Assert.Contains("TROUGH", trip.TroughNumberAudioUrl ?? "", StringComparison.OrdinalIgnoreCase);

        Assert.Contains(data.History, h =>
            h.Url == Scale8681 && h.Kind == "scale" && h.SourceInspectionId == 8263);
        Assert.Contains(data.History, h =>
            h.Url == Trough8681 && h.Kind == "trough" && h.SourceInspectionId == 8263);

        Assert.Equal(Scale8681, data.Latest.ScaleAudioUrl);
        Assert.Equal(Trough8681, data.Latest.TroughAudioUrl);
        Assert.Contains("audio", data.MessageVi!, StringComparison.OrdinalIgnoreCase);

        // Companion goldens for other plates / tick suffix
        var by8690 = await svc.GetAsync("89C57182", null, null, 20, false);
        Assert.NotNull(by8690);
        Assert.Contains(by8690!.Trips, t => t.VehicleInspectionId == 8690 && t.ScaleAudioUrl == Scale8690);
        Assert.Equal(8690, ChatbotAudioUrlHelper.ParseSourceInspectionId(Scale8690));

        Assert.Equal(8473, ChatbotAudioUrlHelper.ParseSourceInspectionId(ScaleTicks));
        Assert.Equal("scale", ChatbotAudioUrlHelper.ClassifyKind(ScaleTicks));

        var ctl = CreateController(fake);
        var ok = await ctl.GetAudio("50H75528");
        var okResult = Assert.IsType<OkObjectResult>(ok.Result);
        var env = Assert.IsType<ChatbotApiEnvelope<ChatbotVehicleAudioDto>>(okResult.Value);
        Assert.True(env.Success);
        Assert.Equal(8681, env.Data!.Trips.Single().VehicleInspectionId);

        var byId = await ctl.GetAudioById(8681);
        Assert.IsType<OkObjectResult>(byId.Result);
    }

    [Fact]
    public void Sql_15_creates_new_sp_only_and_grants_reader()
    {
        var root = FindChatbotSqlRoot();
        var text = File.ReadAllText(Path.Combine(root, "15_sp_chatbot_vehicle_audio.sql"));
        Assert.Contains("CREATE OR ALTER PROCEDURE dbo.SP_Chatbot_VehicleAudio", text);
        Assert.Contains("GRANT EXECUTE ON dbo.SP_Chatbot_VehicleAudio TO chatbot_reader", text);
        Assert.Contains("VehicleAudio", text);
        Assert.Contains("TROUGH_AUDIO", text);
        Assert.Contains("_mang", text);
        Assert.Contains("fn_Chatbot_NormalizePlate", text);
        Assert.DoesNotContain("SP_GetDetailVehicleAudioByPlateNumber", text);
        Assert.DoesNotContain("CREATE OR ALTER PROCEDURE dbo.SP_Get", text);
        Assert.DoesNotContain("ALTER TABLE", text, StringComparison.OrdinalIgnoreCase);
    }

    private static FakeChatbotReadRepository BuildGoldenFake()
    {
        return new FakeChatbotReadRepository
        {
            AudioTrips =
            {
                new ChatbotVehicleAudioTripRow
                {
                    VehicleInspectionId = 8681,
                    Plate = "50H75528",
                    RegisterDateOnline = new DateTime(2026, 11, 12, 10, 0, 0),
                    ScaleAudioUrl = Scale8681,
                    TroughAudioUrl = Trough8681,
                    TroughNo = 2,
                    TroughNumberAudioUrl = null
                },
                new ChatbotVehicleAudioTripRow
                {
                    VehicleInspectionId = 8690,
                    Plate = "89C57182",
                    RegisterDateOnline = new DateTime(2026, 12, 13, 9, 0, 0),
                    ScaleAudioUrl = Scale8690,
                    TroughAudioUrl = null,
                    TroughNo = 1
                }
            },
            AudioHistory =
            {
                new ChatbotVehicleAudioHistoryRow
                {
                    Id = 1,
                    Plate = "50H-755.28",
                    Url = Scale8681,
                    Kind = "scale",
                    SourceInspectionId = 8263,
                    CreatedAt = new DateTime(2026, 11, 12, 10, 5, 0)
                },
                new ChatbotVehicleAudioHistoryRow
                {
                    Id = 2,
                    Plate = "50H75528",
                    Url = Trough8681,
                    Kind = "trough",
                    SourceInspectionId = 8263,
                    CreatedAt = new DateTime(2026, 11, 12, 10, 6, 0)
                },
                new ChatbotVehicleAudioHistoryRow
                {
                    Id = 3,
                    Plate = "30G57371",
                    Url = ScaleTicks,
                    Kind = null,
                    SourceInspectionId = null,
                    CreatedAt = new DateTime(2026, 11, 20, 8, 0, 0)
                }
            },
            TroughAudioClips =
            {
                new ChatbotTroughAudioClipRow { TroughNo = 2, AudioUrl = "https://example.invalid/TROUGH_AUDIO_2.mp3" },
                new ChatbotTroughAudioClipRow { TroughNo = 1, AudioUrl = "https://example.invalid/TROUGH_AUDIO_1.mp3" }
            }
        };
    }

    private static ChatbotVehicleAudioService CreateAudioService(FakeChatbotReadRepository fake)
    {
        var opts = Options.Create(new ChatbotApiOptions());
        var cache = new ChatbotCacheHelper(new MemoryChatbotCache(), opts, new HttpContextAccessor());
        var reach = new ChatbotAudioReachabilityService(new MemoryChatbotCache(), opts);
        return new ChatbotVehicleAudioService(fake, cache, reach, opts);
    }

    private static ChatbotVehiclesController CreateController(FakeChatbotReadRepository fake)
    {
        var audio = CreateAudioService(fake);
        // Query/write unused for audio endpoints — pass null-safe stubs via unused paths only
        return new ChatbotVehiclesController(
            query: null!,
            audio: audio,
            write: null!,
            audit: null!,
            logger: NullLogger<ChatbotVehiclesController>.Instance);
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
