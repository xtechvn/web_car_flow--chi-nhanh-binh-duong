using System;
using System.Collections.Generic;
using System.Text;

namespace Utilities.Contants
{
    public class StoreProcedureConstant
    {
        public static string GetClientByID = "SP_GetClientByID";
        public static string SP_GetListVehicleInspection = "SP_GetListVehicleInspection";
        public static string sp_UpdateVehicleInspection = "sp_UpdateVehicleInspection";

        public static string SP_GetListRolePermissionByUserAndRole = "SP_GetListRolePermissionByUserAndRole";
        public static string SP_GetManagerByUserId = "SP_GetManagerByUserId";
        public static string Sp_GetLeaderByUserId = "Sp_GetLeaderByUserId";
        public static string UpsertUserRole = "sp_UpsertUserRole";
        public static string DeleteUserRole = "sp_DeleteUserRole";
        public static string SP_GetAllUser_search = "SP_GetAllUser_search";
        public static string SP_GetListUserPermissionByUserId = "SP_GetListUserPermissionByUserId";
        public static string SP_GetListUserByUserId = "SP_GetListUserByUserId";
        public static string UpsertUser = "sp_UpsertUser";
        public static string SP_Report_TotalRevenueByDepartment = "SP_Report_TotalRevenueByDepartment";
        public static string SP_Report_TotalRevenueBySaler = "SP_Report_TotalRevenueBySaler";
        public static string SP_Report_TotalRevenueBySupplier = "SP_Report_TotalRevenueBySaler";
        public static string SP_Report_TotalRevenueByClient = "SP_Report_TotalRevenueByClient";
        public static string SP_Report_DetailRevenueByDepartment = "SP_Report_DetailRevenueByDepartment";
        public static string SP_Report_DetailRevenueBySaler = "SP_Report_DetailRevenueBySaler";
        public static string SP_Report_DetailRevenueBySupplier = "SP_Report_DetailRevenueBySupplier";
        public static string SP_Report_DetailRevenueByClient = "SP_Report_DetailRevenueByClient";
        public static string SP_Report_GetListOrder = "SP_Report_GetListOrder";
        public static string SP_Report_TotalDebtRevenueBySupplier = "SP_Report_TotalDebtRevenueBySupplier";
        public static string SP_Report_DetailDebtRevenueBySupplier = "SP_Report_DetailDebtRevenueBySupplier";
        public static string SP_Report_TotalRevenueOrderBySale = "SP_Report_TotalRevenueOrderBySale";
        public static string SP_Report_TotalRevenueOrderByClient = "SP_Report_TotalRevenueOrderByClient";
        public static string sp_InsertAllcode = "sp_InsertAllcode";
        public static string sp_UpdateAllCode = "sp_UpdateAllCode";
        public static string SP_GetDetailtVehicleInspection = "SP_GetDetailtVehicleInspection";
        public static string SP_GetListVehicleInspectionByVehicleNumber = "SP_GetListVehicleInspectionByVehicleNumber";
        public static string SP_GetDetailVehicleAudioByPlateNumber = "SP_GetDetailVehicleAudioByPlateNumber";
        public static string SP_GetListVehicleInspectionSynthetic = "SP_GetListVehicleInspectionSynthetic";
        public static string SP_CountTotalVehicleInspectionSynthetic = "SP_CountTotalVehicleInspectionSynthetic";
        public static string SP_GetTotalWeightByHour = "SP_GetTotalWeightByHour";
        public static string SP_GetTotalWeightByTroughType = "SP_GetTotalWeightByTroughType";
        public static string SP_GetTotalWeightByWeightGroup = "SP_GetTotalWeightByWeightGroup";
        public static string SP_GetListRegisteredVehicle = "SP_GetListRegisteredVehicle";
        public static string SP_GetListVehicleInspectionTimeProductDelivery = "SP_GetListVehicleInspectionTimeProductDelivery";

        public static string SP_AssignVehicleLoadingOrder = "SP_AssignVehicleLoadingOrder";
        public static string SP_GetListVehicleProcessingIsLoading = "SP_GetListVehicleProcessingIsLoading";
        public static string SP_GetListVehicleWeighedInput = "SP_GetListVehicleWeighedInput";
        public static string SP_GetListVehicleCarCallList = "SP_GetListVehicleCarCallList";
        public static string SP_GetListVehicleCallTheScale = "SP_GetListVehicleCallTheScale";
        public static string SP_GetListVehicleListVehicles = "SP_GetListVehicleListVehicles";
        public static string SP_GetListTroughWeightByVehicleInspectionId = "SP_GetListTroughWeightByVehicleInspectionId";

        public static string sp_InsertTroughWeight = "SP_GetListTroughWeightByVehicleInspectionId";
        public static string SP_InsertTroughWeight = "SP_InsertTroughWeight";
        public static string SP_UpdateTroughWeight = "SP_UpdateTroughWeight";
        public static string SP_DeleteTroughWeightByVehicleAndType = "SP_DeleteTroughWeightByVehicleAndType";
        public static string SP_GetDetailTroughWeightById = "SP_GetDetailTroughWeightById";

        public static string SP_GetListInspection = "SP_GetListInspection";
        public static string SP_InsertInspection = "SP_InsertInspection";
        public static string SP_UpdateInspection = "SP_UpdateInspection";
        public static string SP_GetDetailInspectionById = "SP_GetDetailInspectionById";

        public static string SP_UpdateVehicleInspectionByVehicleNumber = "SP_UpdateVehicleInspectionByVehicleNumber";
        public static string SP_UpdateVehicleLoadTaken = "SP_UpdateVehicleLoadTaken";

        public static string SP_GetListCartoFactory_EX = "SP_GetListCartoFactory_EX";

        public static string SP_GetObdBusinessDate = "SP_GetObdBusinessDate";
        public static string SP_InsertObdConfigFromExcel = "SP_InsertObdConfigFromExcel";
        public static string SP_InsertObdConfig = "SP_InsertObdConfig";
        public static string SP_UpdateObdConfig = "SP_UpdateObdConfig";
        public static string SP_GetListObdConfigVersion = "SP_GetListObdConfigVersion";
        public static string SP_GetListObdConfig = "SP_GetListObdConfig";
        public static string SP_GetObdConfigById = "SP_GetObdConfigById";
        public static string SP_GetListObdConfigLog = "SP_GetListObdConfigLog";
        public static string SP_SuggestObdConfigLatest = "SP_SuggestObdConfigLatest";
        public static string SP_GetVehicleInspectionObdByVehicleIds = "SP_GetVehicleInspectionObdByVehicleIds";
        public static string SP_InsertVehicleInspectionObd = "SP_InsertVehicleInspectionObd";
        public static string SP_DeleteVehicleInspectionObd = "SP_DeleteVehicleInspectionObd";

        public static string SP_GetVehicleWeighInSkuByVehicleIds = "SP_GetVehicleWeighInSkuByVehicleIds";
        public static string SP_InsertVehicleWeighInSku = "SP_InsertVehicleWeighInSku";
        public static string SP_UpdateVehicleWeighInSku = "SP_UpdateVehicleWeighInSku";
        public static string SP_DeleteVehicleWeighInSku = "SP_DeleteVehicleWeighInSku";
        public static string SP_ClearVehicleWeighInSkuByVehicleId = "SP_ClearVehicleWeighInSkuByVehicleId";
        public static string SP_GetVehicleMultiWeightByVehicleIds = "SP_GetVehicleMultiWeightByVehicleIds";
        public static string SP_InsertVehicleMultiWeight = "SP_InsertVehicleMultiWeight";
        public static string SP_UpdateVehicleMultiWeight = "SP_UpdateVehicleMultiWeight";
        public static string SP_DeleteVehicleMultiWeight = "SP_DeleteVehicleMultiWeight";
        public static string SP_UpdateVehicleDiffClassify = "SP_UpdateVehicleDiffClassify";
        public static string SP_UpdateVehicleNetWeightRepeatTruck = "SP_UpdateVehicleNetWeightRepeatTruck";

    }
}
