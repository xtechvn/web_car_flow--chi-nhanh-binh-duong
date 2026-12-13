using Entities.Models;
using Entities.ViewModels;
using Repositories.Repositories;

namespace Repositories.Tests;

public class InspectionFormulaTests
{
    [Theory]
    [InlineData(10000, 0, 10000, 10970)]      // G=0 → J=E, K=J×1.097
    [InlineData(10000, 2000, 8000, 8776)]     // G≠0 → J=E−G
    [InlineData(5000, 5000, 0, 0)]            // J=0 → K=0
    [InlineData(1000, 2000, 0, 0)]            // E<G → J clamp 0
    public void ApplyEgJkFormula_computes_J_and_K(decimal e, decimal g, decimal expectJ, decimal expectK)
    {
        var model = new Inspection { KlccWeight = e, TrailerWeight = g };
        InspectionRepository.ApplyEgJkFormula(model);
        Assert.Equal(expectJ, model.VehicleWeight);
        Assert.Equal(expectK, model.VehicleWeightMax);
    }

    [Fact]
    public void ApplyEgJkFormula_null_model_is_noop()
    {
        InspectionRepository.ApplyEgJkFormula(null!);
    }

    [Fact]
    public void ApplyEgJkFormula_falls_back_VehicleWeight_as_E()
    {
        var model = new Inspection { VehicleWeight = 12000m, TrailerWeight = 0m };
        InspectionRepository.ApplyEgJkFormula(model);
        Assert.Equal(12000m, model.KlccWeight);
        Assert.Equal(12000m, model.VehicleWeight);
        Assert.Equal(13164m, model.VehicleWeightMax); // 12000 * 1.097
    }

    [Fact]
    public void ResolveInspectionStatusCode_null_is_chua_co()
    {
        Assert.Equal(1, InspectionRepository.ResolveInspectionStatusCode(null));
    }

    [Fact]
    public void ResolveInspectionStatusCode_past_is_het_han()
    {
        Assert.Equal(4, InspectionRepository.ResolveInspectionStatusCode(DateTime.Today.AddDays(-1)));
    }

    [Fact]
    public void ResolveInspectionStatusCode_within_7_days_is_sap_het_han()
    {
        Assert.Equal(3, InspectionRepository.ResolveInspectionStatusCode(DateTime.Today.AddDays(7)));
        Assert.Equal(3, InspectionRepository.ResolveInspectionStatusCode(DateTime.Today));
    }

    [Fact]
    public void ResolveInspectionStatusCode_far_future_is_con_han()
    {
        Assert.Equal(2, InspectionRepository.ResolveInspectionStatusCode(DateTime.Today.AddDays(8)));
    }

    [Fact]
    public void BuildRealtimePayload_maps_plate_status_and_K()
    {
        var model = new Inspection
        {
            Id = 99,
            VehicleNumber = "30E-45333",
            KlccWeight = 10000m,
            TrailerWeight = 0m,
            ExpirationDate = DateTime.Today.AddDays(30)
        };
        InspectionRepository.ApplyEgJkFormula(model);
        var payload = InspectionRepository.BuildRealtimePayload(model);

        Assert.NotNull(payload);
        Assert.Equal(99, payload!.InspectionId);
        Assert.Equal("30E45333", payload.PlateKey);
        Assert.Equal(2, payload.TrangThai);
        Assert.Equal(10970m, payload.VehicleWeightMax);
    }

    [Fact]
    public void BuildRealtimePayload_null_returns_null()
    {
        Assert.Null(InspectionRepository.BuildRealtimePayload(null!));
    }

    [Fact]
    public void NormalizePlate_strips_non_alnum_keeps_slash()
    {
        Assert.Equal("51C12345", InspectionRepository.NormalizePlate("51C-12345"));
        Assert.Equal("51C/99", InspectionRepository.NormalizePlate("51c / 99"));
        Assert.Equal("", InspectionRepository.NormalizePlate("  "));
    }

    [Fact]
    public void WeightMaxFactor_is_1097()
    {
        Assert.Equal(1.097m, InspectionRepository.WeightMaxFactor);
    }
}
