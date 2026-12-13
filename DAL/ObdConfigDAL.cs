using DAL.StoreProcedure;
using Entities.ViewModels.Car;
using Entities.ViewModels.ObdConfig;
using Microsoft.Data.SqlClient;
using System;
using System.Collections.Generic;
using System.Data;
using System.Linq;
using System.Threading.Tasks;
using Utilities;
using Utilities.Contants;

namespace DAL
{
    public class ObdConfigDAL
    {
        private static DbWorker _DbWorker;
        public ObdConfigDAL(string connection)
        {
            _DbWorker = new DbWorker(connection);
        }

        public async Task<DateTime?> GetBusinessDate()
        {
            try
            {
                var dt = _DbWorker.GetDataTable(StoreProcedureConstant.SP_GetObdBusinessDate);
                if (dt != null && dt.Rows.Count > 0 && dt.Rows[0]["BusinessDate"] != DBNull.Value)
                {
                    return Convert.ToDateTime(dt.Rows[0]["BusinessDate"]);
                }
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("GetBusinessDate - ObdConfigDAL: " + ex);
            }
            return null;
        }

        public async Task<ObdConfigSaveResult> InsertFromExcel(List<ObdConfigImportRow> rows, int userId, string fileName)
        {
            try
            {
                var table = new DataTable();
                table.Columns.Add("RowNumber", typeof(int));
                table.Columns.Add("Delivery", typeof(long));
                table.Columns.Add("NetWeight", typeof(decimal));
                table.Columns.Add("FileLoadingDate", typeof(DateTime));
                table.Columns.Add("ShipToParty", typeof(string));
                table.Columns.Add("ShipToPartyName", typeof(string));
                table.Columns.Add("Material", typeof(string));
                table.Columns.Add("ItemDescription", typeof(string));
                table.Columns.Add("DeliveryQuantity", typeof(decimal));
                table.Columns.Add("Batch", typeof(string));
                table.Columns.Add("TotalWeight", typeof(decimal));
                table.Columns.Add("PurchasingDocument", typeof(string));
                table.Columns.Add("FileCreatedBy", typeof(string));
                table.Columns.Add("ShippingPoint", typeof(string));
                table.Columns.Add("GoodsMovementSts", typeof(string));
                table.Columns.Add("ActualGoodsMovementDate", typeof(DateTime));
                foreach (var row in rows)
                {
                    table.Rows.Add(
                        row.RowNumber,
                        row.Delivery,
                        row.NetWeight,
                        ToDb(row.FileLoadingDate),
                        ToDb(row.ShipToParty),
                        ToDb(row.ShipToPartyName),
                        ToDb(row.Material),
                        ToDb(row.ItemDescription),
                        ToDb(row.DeliveryQuantity),
                        ToDb(row.Batch),
                        ToDb(row.TotalWeight),
                        ToDb(row.PurchasingDocument),
                        ToDb(row.FileCreatedBy),
                        ToDb(row.ShippingPoint),
                        ToDb(row.GoodsMovementSts),
                        ToDb(row.ActualGoodsMovementDate));
                }

                SqlParameter[] objParam = new SqlParameter[]
                {
                    new SqlParameter("@Rows", SqlDbType.Structured) { TypeName = "dbo.ObdConfigImportType", Value = table },
                    new SqlParameter("@UserId", userId),
                    new SqlParameter("@FileName", (object)fileName ?? DBNull.Value),
                };
                var dt = _DbWorker.GetDataTable(StoreProcedureConstant.SP_InsertObdConfigFromExcel, objParam);
                if (dt != null && dt.Rows.Count > 0)
                {
                    return dt.ToList<ObdConfigSaveResult>().First();
                }
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("InsertFromExcel - ObdConfigDAL: " + ex);
            }
            return null;
        }

        public async Task<ObdConfigSaveResult> Insert(long delivery, decimal netWeight, int userId)
        {
            try
            {
                SqlParameter[] objParam = new SqlParameter[]
                {
                    new SqlParameter("@Delivery", delivery),
                    new SqlParameter("@NetWeight", SqlDbType.Decimal) { Precision = 18, Scale = 3, Value = netWeight },
                    new SqlParameter("@UserId", userId),
                };
                var dt = _DbWorker.GetDataTable(StoreProcedureConstant.SP_InsertObdConfig, objParam);
                if (dt != null && dt.Rows.Count > 0)
                {
                    return dt.ToList<ObdConfigSaveResult>().First();
                }
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("Insert - ObdConfigDAL: " + ex);
            }
            return null;
        }

        public async Task<ObdConfigSaveResult> UpdateDelivery(long obdId, long delivery, int userId)
        {
            try
            {
                SqlParameter[] objParam = new SqlParameter[]
                {
                    new SqlParameter("@ObdId", obdId),
                    new SqlParameter("@Delivery", delivery),
                    new SqlParameter("@UserId", userId),
                };
                var dt = _DbWorker.GetDataTable(StoreProcedureConstant.SP_UpdateObdConfig, objParam);
                if (dt != null && dt.Rows.Count > 0)
                {
                    return dt.ToList<ObdConfigSaveResult>().First();
                }
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("UpdateDelivery - ObdConfigDAL: " + ex);
            }
            return null;
        }

        public async Task<List<ObdConfigVersionModel>> GetListVersion(DateTime loadingDate)
        {
            try
            {
                SqlParameter[] objParam = new SqlParameter[]
                {
                    new SqlParameter("@LoadingDate", SqlDbType.Date) { Value = loadingDate.Date },
                };
                var dt = _DbWorker.GetDataTable(StoreProcedureConstant.SP_GetListObdConfigVersion, objParam);
                if (dt != null && dt.Rows.Count > 0)
                {
                    return dt.ToList<ObdConfigVersionModel>();
                }
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("GetListVersion - ObdConfigDAL: " + ex);
            }
            return new List<ObdConfigVersionModel>();
        }

        public async Task<List<ObdConfigModel>> GetList(DateTime loadingDate, int version, string delivery, int pageIndex, int pageSize)
        {
            try
            {
                SqlParameter[] objParam = new SqlParameter[]
                {
                    new SqlParameter("@LoadingDate", SqlDbType.Date) { Value = loadingDate.Date },
                    new SqlParameter("@Version", version),
                    new SqlParameter("@Delivery", string.IsNullOrWhiteSpace(delivery) ? DBNull.Value : delivery.Trim()),
                    new SqlParameter("@PageIndex", pageIndex),
                    new SqlParameter("@PageSize", pageSize),
                };
                var dt = _DbWorker.GetDataTable(StoreProcedureConstant.SP_GetListObdConfig, objParam);
                if (dt != null && dt.Rows.Count > 0)
                {
                    return dt.ToList<ObdConfigModel>();
                }
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("GetList - ObdConfigDAL: " + ex);
            }
            return new List<ObdConfigModel>();
        }

        public ObdConfigModel GetById(long obdId)
        {
            try
            {
                SqlParameter[] objParam = new SqlParameter[]
                {
                    new SqlParameter("@ObdId", obdId),
                };
                var dt = _DbWorker.GetDataTable(StoreProcedureConstant.SP_GetObdConfigById, objParam);
                if (dt != null && dt.Rows.Count > 0)
                {
                    return dt.ToList<ObdConfigModel>().FirstOrDefault();
                }
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("GetById - ObdConfigDAL: " + ex);
            }
            return null;
        }

        public List<ObdConfigLogModel> GetListLog(long obdId)
        {
            try
            {
                SqlParameter[] objParam = new SqlParameter[]
                {
                    new SqlParameter("@ObdId", obdId),
                };
                var dt = _DbWorker.GetDataTable(StoreProcedureConstant.SP_GetListObdConfigLog, objParam);
                if (dt != null && dt.Rows.Count > 0)
                {
                    return dt.ToList<ObdConfigLogModel>();
                }
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("GetListLog - ObdConfigDAL: " + ex);
            }
            return new List<ObdConfigLogModel>();
        }

        public async Task<List<ObdSuggestItem>> SuggestLatest(string keyword, int top = 20, int? excludeVehicleInspectionId = null)
        {
            try
            {
                SqlParameter[] objParam = new SqlParameter[]
                {
                    new SqlParameter("@Keyword", string.IsNullOrWhiteSpace(keyword) ? DBNull.Value : keyword.Trim()),
                    new SqlParameter("@Top", top),
                    new SqlParameter("@ExcludeVehicleInspectionId", excludeVehicleInspectionId.HasValue && excludeVehicleInspectionId.Value > 0
                        ? excludeVehicleInspectionId.Value
                        : DBNull.Value),
                };
                var dt = _DbWorker.GetDataTable(StoreProcedureConstant.SP_SuggestObdConfigLatest, objParam);
                if (dt != null && dt.Rows.Count > 0)
                {
                    return dt.ToList<ObdSuggestItem>();
                }
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("SuggestLatest - ObdConfigDAL: " + ex);
            }
            return new List<ObdSuggestItem>();
        }

        public async Task<List<VehicleInspectionObdModel>> GetByVehicleIds(IEnumerable<int> vehicleIds)
        {
            try
            {
                var ids = vehicleIds?.Where(x => x > 0).Distinct().ToList();
                if (ids == null || ids.Count == 0) return new List<VehicleInspectionObdModel>();

                SqlParameter[] objParam = new SqlParameter[]
                {
                    new SqlParameter("@Ids", string.Join(",", ids)),
                };
                var dt = _DbWorker.GetDataTable(StoreProcedureConstant.SP_GetVehicleInspectionObdByVehicleIds, objParam);
                if (dt != null && dt.Rows.Count > 0)
                {
                    var list = dt.ToList<VehicleInspectionObdModel>() ?? new List<VehicleInspectionObdModel>();
                    // #16: luôn map ShipTo từ OBD (ToList đôi khi bỏ sót cột)
                    var hasName = dt.Columns.Contains("ShipToPartyName");
                    var hasCode = dt.Columns.Contains("ShipToParty");
                    for (var i = 0; i < list.Count && i < dt.Rows.Count; i++)
                    {
                        var row = dt.Rows[i];
                        if (hasName)
                            list[i].ShipToPartyName = row["ShipToPartyName"] == DBNull.Value
                                ? null : Convert.ToString(row["ShipToPartyName"]);
                        if (hasCode)
                            list[i].ShipToParty = row["ShipToParty"] == DBNull.Value
                                ? null : Convert.ToString(row["ShipToParty"]);
                    }
                    return list;
                }
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("GetByVehicleIds - ObdConfigDAL: " + ex);
            }
            return new List<VehicleInspectionObdModel>();
        }

        public async Task<VehicleInspectionObdSaveResult> AttachToVehicle(int vehicleInspectionId, long obdId, int userId)
        {
            try
            {
                SqlParameter[] objParam = new SqlParameter[]
                {
                    new SqlParameter("@VehicleInspectionId", vehicleInspectionId),
                    new SqlParameter("@ObdId", obdId),
                    new SqlParameter("@UserId", userId),
                };
                var dt = _DbWorker.GetDataTable(StoreProcedureConstant.SP_InsertVehicleInspectionObd, objParam);
                if (dt != null && dt.Rows.Count > 0)
                {
                    var row = dt.ToList<VehicleInspectionObdSaveResult>().First();
                    row.ObdId = obdId;
                    return row;
                }
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("AttachToVehicle - ObdConfigDAL: " + ex);
            }
            return null;
        }

        public async Task<VehicleInspectionObdSaveResult> DetachFromVehicle(int vehicleInspectionId, long obdId)
        {
            try
            {
                SqlParameter[] objParam = new SqlParameter[]
                {
                    new SqlParameter("@VehicleInspectionId", vehicleInspectionId),
                    new SqlParameter("@ObdId", obdId),
                };
                var dt = _DbWorker.GetDataTable(StoreProcedureConstant.SP_DeleteVehicleInspectionObd, objParam);
                if (dt != null && dt.Rows.Count > 0)
                {
                    var row = dt.ToList<VehicleInspectionObdSaveResult>().First();
                    row.ObdId = obdId;
                    return row;
                }
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("DetachFromVehicle - ObdConfigDAL: " + ex);
            }
            return null;
        }

        private static object ToDb(object value)
        {
            return value ?? DBNull.Value;
        }

        private static object ToDb(DateTime? value)
        {
            return value.HasValue ? (object)value.Value.Date : DBNull.Value;
        }

        private static object ToDb(decimal? value)
        {
            return value.HasValue ? (object)value.Value : DBNull.Value;
        }
    }
}
