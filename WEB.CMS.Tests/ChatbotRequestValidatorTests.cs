using WEB.CMS.Chatbot.Models;
using WEB.CMS.Chatbot.Services;

namespace WEB.CMS.Tests;

public class ChatbotRequestValidatorTests
{
    [Fact]
    public void ValidateRegister_requires_plate_and_queue()
    {
        var errors = ChatbotRequestValidator.ValidateRegister(new ChatbotRegisterVehicleRequest());
        Assert.Contains(errors, e => e.Contains("biển số", StringComparison.OrdinalIgnoreCase) || e.Contains("PlateNumber"));
        Assert.Contains(errors, e => e.Contains("QueueNumber"));
    }

    [Fact]
    public void ValidateRegister_accepts_valid_body()
    {
        var errors = ChatbotRequestValidator.ValidateRegister(new ChatbotRegisterVehicleRequest
        {
            PlateNumber = "61C12345",
            QueueNumber = 1
        });
        Assert.Empty(errors);
    }

    [Fact]
    public void ValidateUpdateStatus_rejects_trough_types()
    {
        var errors = ChatbotRequestValidator.ValidateUpdateStatus(new ChatbotUpdateStatusRequest
        {
            Type = 4,
            Status = 1
        });
        Assert.Contains(errors, e => e.Contains("không được chatbot hỗ trợ", StringComparison.OrdinalIgnoreCase));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(7)]
    [InlineData(8)]
    [InlineData(9)]
    public void ValidateUpdateStatus_allows_core_flow_types(int type)
    {
        var errors = ChatbotRequestValidator.ValidateUpdateStatus(new ChatbotUpdateStatusRequest
        {
            Type = type,
            Status = 0
        });
        Assert.Empty(errors);
    }

    [Fact]
    public void ValidateNotes_requires_at_least_one_field()
    {
        var errors = ChatbotRequestValidator.ValidateNotes(new ChatbotUpdateNotesRequest());
        Assert.NotEmpty(errors);
    }

    [Fact]
    public void ValidateSearch_rejects_bad_stage_and_date_span()
    {
        var errors = ChatbotRequestValidator.ValidateSearch(new ChatbotVehicleSearchRequest
        {
            Stage = "not-a-stage",
            FromDate = DateTime.Today.AddDays(-40),
            ToDate = DateTime.Today,
            Page = 1,
            PageSize = 10
        });
        Assert.Contains(errors, e => e.Contains("Stage", StringComparison.OrdinalIgnoreCase));
        Assert.Contains(errors, e => e.Contains("31"));
    }

    [Fact]
    public void ValidateLookupType_whitelist()
    {
        Assert.Empty(ChatbotRequestValidator.ValidateLookupType("VEHICLE_STATUS"));
        Assert.NotEmpty(ChatbotRequestValidator.ValidateLookupType("HACK_DROP_TABLE"));
    }

    [Fact]
    public void ResolveFlowStage_prefers_later_stages()
    {
        var m = new Entities.ViewModels.Car.CartoFactoryModel
        {
            VehicleStatus = 0,
            LoadingStatus = 0,
            VehicleWeighingStatus = 0
        };
        Assert.Equal("weighed_out", ChatbotVehicleMapper.ResolveFlowStage(m));
    }

    [Fact]
    public void Paginate_clamps_page_size()
    {
        var items = Enumerable.Range(1, 150).ToList();
        var page = ChatbotVehicleMapper.Paginate(items, 1, 500, maxPageSize: 100);
        Assert.Equal(100, page.PageSize);
        Assert.Equal(100, page.Items.Count);
        Assert.Equal(150, page.TotalCount);
        Assert.Equal(2, page.TotalPages);
    }
}
