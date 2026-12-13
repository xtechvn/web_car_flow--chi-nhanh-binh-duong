using Entities.Models;
using Entities.ViewModels;
using Entities.ViewModels.Car;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Repositories.IRepositories
{
    public interface IVehicleInspectionRepository
    {
        Task<List<CartoFactoryModel>> GetListCartoFactory(CartoFactorySearchModel searchModel);
        Task<CartoFactoryModel> GetDetailtVehicleInspection(int id);
        Task<int> UpdateCar(VehicleInspectionUpdateModel model);
        /// <summary>#19: Gán TT Đăng tài (LoadingOrder) lần đầu.</summary>
        Task<int?> AssignLoadingOrder(int id);
        Task<int> UpdateCheckerForklift(int id, string checkerName, string forkliftName);
        int SaveVehicleInspection(RegistrationRecord model);
        Task<string> GetAudioPathByVehicleNumber(string VehicleNumber);
        /// <summary>Reuse TTS theo biển: AudioPath (cân) + AudioPathMang (máng) từ bản ghi cũ mới nhất có link.</summary>
        Task<(string AudioPath, string AudioPathMang)> GetReuseAudioByVehicleNumber(string VehicleNumber);
        Task<List<CartoFactoryModel>> GetListVehicleInspectionSynthetic(DateTime? FromDate, DateTime? ToDate, int LoadType, string vehicleNumber = null);
        Task<TotalVehicleInspection> CountTotalVehicleInspectionSynthetic(DateTime? FromDate, DateTime? ToDate);
        Task<List<TotalWeightByHourModel>> GetTotalWeightByHour(DateTime? RegistrationTime);
        Task<List<TotalWeightByHourModel>> GetTotalWeightByWeightGroup(DateTime? RegistrationTime);
        Task<List<TotalWeightByHourModel>> GetTotalWeightByTroughType(DateTime? RegistrationTime);
        Task<List<CartoFactoryModel>> GetListRegisteredVehicle(CartoFactorySearchModel searchModel);

        Task<List<CartoFactoryModel>> GetListVehicleProcessingIsLoading(CartoFactorySearchModel searchModel);
        Task<List<CartoFactoryModel>> GetListVehicleWeighedInput(CartoFactorySearchModel searchModel);
        Task<List<CartoFactoryModel>> GetListVehicleCarCallList(CartoFactorySearchModel searchModel);
        Task<List<CartoFactoryModel>> GetListVehicleCallTheScale(CartoFactorySearchModel searchModel);
        Task<List<CartoFactoryModel>> GetListVehicleListVehicles(CartoFactorySearchModel searchModel);
        Task<List<TroughWeight>> GetListTroughWeightByVehicleInspectionId(int id);
        Task<int> InsertTroughWeight(TroughWeight model);
        Task<int> UpdateTroughWeight(TroughWeight model);
        Task<int> DeleteTroughWeightByVehicleAndType(int vehicleInspectionId, int troughType);
        Task<TroughWeight> GetDetailTroughWeightById(int id);
        Task<int> UpdateVehicleInspectionByVehicleNumber(string VehicleNumber);
        Task<int> UpdateVehicleLoadTaken(int Id, int VehicleLoadTaken);
        Task<int> UpdateDiffClassify(int id, int diffClassify);
        Task<int> UpdateNetWeightRepeatTruck(int id, decimal? netWeightRepeat, decimal? netWeightTruck, int? updatedBy);
        Task<string> ExportDeposit(CartoFactorySearchModel searchModel, string FilePath);
        Task<string> ExportSummaryReport(List<CartoFactoryModel> data, string FilePath);
        Task<string> ExportTimeProductDelivery(List<VehicleInspectionTimeProductDeliveryModel> data, string FilePath);
        Task<List<VehicleInspectionTimeProductDeliveryModel>> GetListVehicleInspectionTimeProductDelivery(DateTime? FromDate, DateTime? ToDate, int LoadType);
        Task<List<VehicleWeighInSkuModel>> GetWeighInSkuByVehicleIds(IEnumerable<int> vehicleIds);
        Task<VehicleWeighInSkuModel> InsertWeighInSku(int vehicleInspectionId, decimal weight, int? userId);
        Task<int> UpdateWeighInSku(long id, decimal weight, int? userId);
        Task<int> DeleteWeighInSku(long id);
        Task<int> ClearWeighInSkuByVehicleId(int vehicleInspectionId);
        Task<List<VehicleMultiWeightModel>> GetMultiWeightByVehicleIds(IEnumerable<int> vehicleIds);
        Task<VehicleMultiWeightModel> InsertMultiWeight(int vehicleInspectionId, byte weightKind, decimal weight, int? userId);
        Task<(int result, int vehicleId, byte kind, decimal parentSum)> UpdateMultiWeight(long id, decimal weight, int? userId);
        Task<(int result, int vehicleId, byte kind, decimal parentSum)> DeleteMultiWeight(long id);

    }
}
